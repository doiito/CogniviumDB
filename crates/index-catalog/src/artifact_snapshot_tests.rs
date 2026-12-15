use super::*;
use cognivium_common::SharedMemoryBudget;
use std::sync::{Condvar, Mutex};
use std::time::Duration;

#[derive(Default)]
struct Pause {
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}
impl Pause {
    fn hold(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.0 = true;
        self.changed.notify_all();
        let (guard, wait) = self
            .changed
            .wait_timeout_while(guard, Duration::from_secs(30), |s| !s.1)
            .unwrap();
        assert!(!wait.timed_out() || guard.1);
    }
    fn hit(&self) -> bool {
        let guard = self.state.lock().unwrap();
        self.changed
            .wait_timeout_while(guard, Duration::from_secs(30), |s| !s.0)
            .unwrap()
            .0
            .0
    }
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

pub(crate) fn bound(generation: u64, sequence: u64) -> GenerationRecord {
    let mut record = crate::frontier_tests::ready(
        "owned-binding",
        generation,
        sequence,
        ConsistencyCapability::Synchronous,
    );
    record.provider_config = vec![b'x'; 1024 * 1024];
    record.descriptor.config_digest = Digest::blake3(&record.provider_config);
    record.artifact = Some(GenerationArtifact {
        manifest_digest: Digest::blake3(&generation.to_be_bytes()),
        encryption: Some(Box::new(GenerationArtifactEncryption {
            format_version: 1,
            encrypted_manifest_digest: Digest::blake3(b"physical-generation"),
        })),
        watermark: record.watermark,
        total_bytes: 1,
        verification: IndexVerificationReport {
            checked_files: 1,
            ..Default::default()
        },
    });
    record
}

fn capture(catalog: &IndexCatalog, memory: &SharedMemoryBudget) -> IndexArtifactSnapshot {
    catalog
        .capture_artifact_snapshot(memory, Deadline::unbounded())
        .unwrap()
}

fn rebind(generation: u64) -> IndexGenerationArtifactRebinding {
    let record = bound(generation, 10);
    let artifact = record.artifact.unwrap();
    IndexGenerationArtifactRebinding {
        index_id: record.descriptor.id,
        generation: record.descriptor.generation,
        logical_manifest_digest: artifact.manifest_digest,
        expected_encryption: *artifact.encryption.unwrap(),
        replacement_encryption: GenerationArtifactEncryption {
            format_version: 2,
            encrypted_manifest_digest: Digest::blake3(b"replacement"),
        },
        commit_seq: CommitSeq(99),
    }
}

#[test]
fn logical_pins_reject_only_captured_destructive_changes_and_last_clone_releases() {
    let catalog = IndexCatalog::default();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let id = IndexId::parse("owned-binding").unwrap();
    catalog.publish_ready(bound(1, 10)).unwrap();
    catalog
        .activate(&id, Generation(1), None, CommitSeq(10))
        .unwrap();
    catalog.publish_ready(bound(2, 11)).unwrap();
    catalog
        .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(11))
        .unwrap();
    let snapshot = capture(&catalog, &memory);
    let clone = snapshot.clone();
    let deps = catalog.capture_artifact_snapshot_dependencies().unwrap();
    assert_eq!((deps.owners(), deps.bindings()), (1, 2));
    let before = serde_json::to_vec(&catalog.all_records().unwrap()).unwrap();
    let epoch = catalog.read().unwrap().maintenance_epoch;
    let request = Reclamation {
        index_id: id.clone(),
        generations: vec![Generation(1)],
        commit_seq: CommitSeq(15),
    };
    for error in [
        catalog.validate_reclamation(&request).unwrap_err(),
        catalog
            .reclaim(&id, &request.generations, request.commit_seq)
            .unwrap_err(),
        catalog.validate_artifact_rebinding(&rebind(1)).unwrap_err(),
        catalog.rebind_artifact(&rebind(1)).unwrap_err(),
    ] {
        assert_eq!(error.code, "INDEX_ARTIFACT_SNAPSHOT_BUSY");
        assert!(error.retryable);
    }
    assert_eq!(
        serde_json::to_vec(&catalog.all_records().unwrap()).unwrap(),
        before
    );
    assert_eq!(catalog.read().unwrap().maintenance_epoch, epoch);
    drop(snapshot);
    assert!(deps.same_authority(&catalog.capture_artifact_snapshot_dependencies().unwrap()));
    catalog.advance_replayable(CommitSeq(12)).unwrap();
    // New and unrelated generations are not fenced by the older lease.
    for generation in [3, 4] {
        catalog.publish_ready(bound(generation, 12)).unwrap();
        catalog
            .activate(
                &id,
                Generation(generation),
                Some(Generation(generation - 1)),
                CommitSeq(12),
            )
            .unwrap();
    }
    catalog.validate_artifact_rebinding(&rebind(3)).unwrap();
    catalog.rebind_artifact(&rebind(3)).unwrap();
    catalog
        .reclaim(&id, &[Generation(3)], CommitSeq(15))
        .unwrap();
    assert_eq!(
        clone.bindings()[0].record_watermark().delta_seq,
        CommitSeq(10)
    );
    assert_eq!(clone.bindings()[0].lifecycle(), LifecycleState::Retired);
    drop(clone);
    let after = catalog.capture_artifact_snapshot_dependencies().unwrap();
    assert_eq!((after.owners(), after.bindings()), (0, 0));
    assert!(!deps.same_authority(&after));
    catalog.rebind_artifact(&rebind(1)).unwrap();
    catalog.validate_reclamation(&request).unwrap();
    catalog
        .reclaim(&id, &request.generations, request.commit_seq)
        .unwrap();
    drop(catalog);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn exact_rebinding_replay_remains_noop_while_replacement_is_pinned() {
    let catalog = IndexCatalog::default();
    catalog.publish_ready(bound(1, 10)).unwrap();
    let request = rebind(1);
    catalog.rebind_artifact(&request).unwrap();
    let memory = SharedMemoryBudget::new(16 * 1024);
    let snapshot = capture(&catalog, &memory);
    let epoch = catalog.read().unwrap().maintenance_epoch;
    catalog.validate_artifact_rebinding(&request).unwrap();
    catalog.rebind_artifact(&request).unwrap();
    assert_eq!(catalog.read().unwrap().maintenance_epoch, epoch);
    assert_eq!(
        snapshot.bindings()[0].encryption(),
        Some(&request.replacement_encryption)
    );
}

#[test]
fn owned_inventory_includes_building_ready_failed_and_excludes_reclaimed() {
    let catalog = IndexCatalog::default();
    let id = IndexId::parse("owned-binding").unwrap();
    catalog.publish_ready(bound(1, 10)).unwrap();
    catalog
        .activate(&id, Generation(1), None, CommitSeq(10))
        .unwrap();
    catalog.publish_ready(bound(2, 11)).unwrap();
    catalog
        .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(11))
        .unwrap();
    catalog
        .reclaim(&id, &[Generation(1)], CommitSeq(12))
        .unwrap();
    catalog.publish_ready(bound(3, 10)).unwrap();
    catalog
        .mark_failed(&id, Generation(3), "original-failure")
        .unwrap();
    catalog.publish_ready(bound(4, 10)).unwrap();
    let mut building = bound(5, 10);
    building.state = LifecycleState::Building;
    catalog.register(building).unwrap();
    let mut no_artifact = bound(6, 10);
    no_artifact.artifact = None;
    catalog.publish_ready(no_artifact).unwrap();
    let memory = SharedMemoryBudget::new(128 * 1024);
    let snapshot = capture(&catalog, &memory);
    assert_eq!(
        snapshot
            .bindings()
            .iter()
            .map(|b| (b.generation(), b.lifecycle()))
            .collect::<Vec<_>>(),
        vec![
            (Generation(2), LifecycleState::Active),
            (Generation(3), LifecycleState::Failed),
            (Generation(4), LifecycleState::Ready),
            (Generation(5), LifecycleState::Building),
        ]
    );
    for binding in snapshot.bindings() {
        let original = catalog.get(&id, binding.generation()).unwrap().unwrap();
        assert_eq!(
            binding.descriptor_digest(),
            &cognivium_index_api::descriptor_digest(&original.descriptor).unwrap()
        );
        assert_eq!(
            binding.verification(),
            &original.artifact.as_ref().unwrap().verification
        );
        assert_eq!(binding.config_digest(), &original.descriptor.config_digest);
    }
    assert!(!format!("{snapshot:?} {:?}", snapshot.bindings()).contains("owned-binding"));
}

#[test]
fn empty_capture_does_not_bind_parent_or_change_dependency_authority() {
    let catalog = IndexCatalog::default();
    let before = catalog.capture_artifact_snapshot_dependencies().unwrap();
    let empty_memory = SharedMemoryBudget::new(4096);
    let empty = capture(&catalog, &empty_memory);
    assert!(empty.bindings().is_empty());
    assert!(catalog.read().unwrap().artifact_snapshots.is_none());
    assert!(before.same_authority(&catalog.capture_artifact_snapshot_dependencies().unwrap()));
    catalog.publish_ready(bound(1, 10)).unwrap();
    let parent = SharedMemoryBudget::new(16 * 1024);
    let nonempty = capture(&catalog, &parent);
    empty.require_owner(&catalog).unwrap();
    nonempty.require_owner(&catalog).unwrap();
    drop(empty);
    assert_eq!(empty_memory.usage().used, 0);
    let foreign = IndexCatalog::default();
    assert_eq!(
        nonempty.require_owner(&foreign).unwrap_err().code,
        "INDEX_ARTIFACT_SNAPSHOT_OWNER"
    );
    assert!(!before.same_authority(&foreign.capture_artifact_snapshot_dependencies().unwrap()));
    assert_eq!(
        catalog
            .capture_artifact_snapshot(&empty_memory, Deadline::unbounded())
            .unwrap_err()
            .code,
        "INDEX_ARTIFACT_SNAPSHOT_PARENT"
    );
    assert_eq!(empty_memory.usage().used, 0);
}

#[test]
fn original_parent_exact_admission_and_one_byte_short_refund_without_new_registry() {
    let catalog = IndexCatalog::default();
    catalog.publish_ready(bound(1, 10)).unwrap();
    let memory = SharedMemoryBudget::new(16 * 1024);
    let snapshot = capture(&catalog, &memory);
    let peak = memory.usage().peak;
    assert!(peak < 16 * 1024);
    drop(snapshot);
    assert!(memory.usage().used > 0); // Catalog owns the fixed coordinator.
    drop(catalog);
    assert_eq!(memory.usage().used, 0);
    for (capacity, succeeds) in [(peak - 1, false), (peak, true)] {
        let catalog = IndexCatalog::default();
        catalog.publish_ready(bound(1, 10)).unwrap();
        let memory = SharedMemoryBudget::new(capacity);
        let result = catalog.capture_artifact_snapshot(&memory, Deadline::unbounded());
        assert_eq!(result.is_ok(), succeeds);
        if !succeeds {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert!(catalog.read().unwrap().artifact_snapshots.is_none());
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn slot_growth_admits_old_new_overlap_and_failed_capture_preserves_existing_lease() {
    let catalog = IndexCatalog::default();
    catalog.publish_ready(bound(1, 10)).unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let first = capture(&catalog, &memory);
    let second = capture(&catalog, &memory);
    let peak = memory.usage().peak;
    assert!(peak > memory.usage().used); // replacement held its predecessor.
    drop((first, second, catalog));
    assert_eq!(memory.usage().used, 0);
    for (capacity, succeeds) in [(peak - 1, false), (peak, true)] {
        let catalog = IndexCatalog::default();
        catalog.publish_ready(bound(1, 10)).unwrap();
        let memory = SharedMemoryBudget::new(capacity);
        let first = capture(&catalog, &memory);
        let before = catalog.capture_artifact_snapshot_dependencies().unwrap();
        let used = memory.usage().used;
        let result = catalog.capture_artifact_snapshot(&memory, Deadline::unbounded());
        assert_eq!(result.is_ok(), succeeds);
        if !succeeds {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(memory.usage().used, used);
            assert!(
                before.same_authority(&catalog.capture_artifact_snapshot_dependencies().unwrap())
            );
            first.require_owner(&catalog).unwrap();
            assert!(catalog.rebind_artifact(&rebind(1)).unwrap_err().retryable);
        }
    }
}

#[test]
fn last_drop_does_not_wait_for_catalog_lock_and_orphaned_owner_refunds_everything() {
    let catalog = IndexCatalog::default();
    catalog.publish_ready(bound(1, 10)).unwrap();
    let memory = SharedMemoryBudget::new(16 * 1024);
    let snapshot = capture(&catalog, &memory);
    let guard = catalog.write().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(snapshot);
        tx.send(()).unwrap();
    });
    let released = rx.recv_timeout(Duration::from_secs(5));
    drop(guard);
    worker.join().unwrap();
    assert!(released.is_ok());
    let orphan = capture(&catalog, &memory);
    let clone = orphan.clone();
    drop(catalog);
    drop(orphan);
    assert!(memory.usage().used > 0);
    drop(clone);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_busy_and_corrupt_catalog_captures_leave_no_new_charge() {
    let catalog = IndexCatalog::default();
    catalog.publish_ready(bound(1, 10)).unwrap();
    let memory = SharedMemoryBudget::new(16 * 1024);
    assert_eq!(
        catalog
            .capture_artifact_snapshot(&memory, Deadline::after(Duration::ZERO))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    let guard = catalog.write().unwrap();
    assert!(
        catalog
            .capture_artifact_snapshot(&memory, Deadline::unbounded())
            .unwrap_err()
            .retryable
    );
    drop(guard);
    let mut guard = catalog.write().unwrap();
    guard
        .entries
        .values_mut()
        .next()
        .unwrap()
        .descriptor
        .generation = Generation(99);
    drop(guard);
    assert_eq!(
        catalog
            .capture_artifact_snapshot(&memory, Deadline::unbounded())
            .unwrap_err()
            .code,
        "INDEX_ARTIFACT_SNAPSHOT_CORRUPT"
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn owned_artifact_processing_pause_does_not_block_catalog_watermark_writes() {
    let catalog = Arc::new(IndexCatalog::default());
    catalog.publish_ready(bound(1, 10)).unwrap();
    let pause = Arc::new(Pause::default());
    let worker = {
        let catalog = catalog.clone();
        let pause = pause.clone();
        std::thread::spawn(move || {
            let mut count = 0;
            let memory = SharedMemoryBudget::new(16 * 1024);
            let snapshot = catalog
                .capture_artifact_snapshot(&memory, Deadline::after(Duration::from_secs(30)))?;
            snapshot.require_owner(&catalog)?;
            for binding in snapshot.bindings() {
                assert_eq!(binding.record_watermark().delta_seq, CommitSeq(10));
                assert_eq!(binding.artifact_watermark().delta_seq, CommitSeq(10));
                count += 1;
                pause.hold();
            }
            Ok::<_, StableError>(count)
        })
    };
    let hit = pause.hit();
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = {
        let catalog = catalog.clone();
        std::thread::spawn(move || {
            let result = catalog.advance_replayable(CommitSeq(11));
            let _ = tx.send(result.clone());
            result
        })
    };
    let early = rx.recv_timeout(Duration::from_secs(5));
    pause.release();
    let processed = worker.join().unwrap();
    let written = writer.join().unwrap();
    assert!(hit);
    assert_eq!(processed.unwrap(), 1);
    written.unwrap();
    assert_eq!(
        catalog
            .get(&IndexId::parse("owned-binding").unwrap(), Generation(1))
            .unwrap()
            .unwrap()
            .watermark
            .delta_seq,
        CommitSeq(11)
    );
    assert!(
        early.is_ok(),
        "catalog write must complete while owned binding processing is paused"
    );
}
