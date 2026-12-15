use super::*;
use crate::{
    ArtifactLoadMemory,
    tests::{artifact_key, files, seed},
};
use cognivium_common::{Deadline, SharedMemoryBudget};
use cognivium_index_api::ArtifactStore;
use cognivium_resource_governor::{DeviceIoGovernor, DeviceIoOperationLimits};
use cognivium_testkit::fault::FaultAction;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

#[cfg(unix)]
mod process;

struct Fixture {
    root: tempfile::TempDir,
    store: LocalArtifactStore,
    parent: SharedMemoryBudget,
    governor: DeviceIoGovernor,
    manifest: crate::ArtifactManifest,
}

impl Fixture {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_resources(
            root.path(),
            governor.clone(),
            ArtifactLoadMemory::new(parent.clone()),
        )
        .unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        Self {
            root,
            store,
            parent,
            governor,
            manifest,
        }
    }
    fn budget(&self, candidates: usize) -> ResourceBudget {
        ResourceBudget::new(
            candidates,
            crate::MAX_MANIFEST_BYTES as u64 + 1,
            Deadline::after(Duration::from_secs(10)),
        )
    }
    fn dirty_move(&self) {
        self.store
            .reclamation_faults()
            .arm(crate::ReclamationFaultPoint::Renamed, 1, FaultAction::Error)
            .unwrap();
        let mut budget = self.budget(1);
        assert_eq!(
            self.store
                .claim_reclamation(
                    &artifact_key(1),
                    &self.manifest.manifest_digest,
                    &mut budget
                )
                .unwrap()
                .quarantine("durable reclaimed")
                .unwrap_err()
                .code,
            "ARTIFACT_IO"
        );
        assert!(!self.store.contains(&artifact_key(1)).unwrap());
        assert_eq!(
            fs::read_dir(self.root.path().join("quarantine"))
                .unwrap()
                .count(),
            1
        );
        self.quiet();
    }
    fn quiet(&self) {
        assert_eq!(self.parent.usage().used, 0);
        let snapshot = self.governor.snapshot().unwrap();
        assert_eq!(snapshot.inflight_operations, 0);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert!(snapshot.classes.values().all(|class| class.queued == 0));
    }
    fn moved_files(&self) -> std::collections::BTreeMap<String, Vec<u8>> {
        let directory = fs::read_dir(self.root.path().join("quarantine"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        fs::read_dir(directory)
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name().into_string().unwrap(),
                    fs::read(entry.path()).unwrap(),
                )
            })
            .collect()
    }
}

#[test]
fn recovery_binds_and_moves_source_without_self_lock_then_reports_absence_without_bytes() {
    let fixture = Fixture::new();
    let directory = fixture.store.generation_path(&artifact_key(1)).unwrap();
    let expected: u64 = fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum();
    let mut budget = fixture.budget(2);
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    assert_eq!(fixture.parent.usage().used, session.reserved_memory_bytes());
    assert_eq!(
        session
            .reconcile(
                &artifact_key(1),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap(),
        ArtifactReclamationOutcome::Quarantined(crate::ArtifactQuarantineReceipt {
            moved_bytes: expected
        })
    );
    let after = fixture.governor.snapshot().unwrap();
    assert_eq!(
        session
            .reconcile(&artifact_key(1), &fixture.manifest.manifest_digest, "retry")
            .unwrap(),
        ArtifactReclamationOutcome::AbsentAfterBarrier
    );
    let next = fixture.governor.snapshot().unwrap();
    assert_eq!(
        next.classes
            .values()
            .map(|class| class.completed_bytes_total)
            .sum::<u64>(),
        after
            .classes
            .values()
            .map(|class| class.completed_bytes_total)
            .sum::<u64>()
    );
    drop(session);
    assert_eq!(budget.remaining_candidates(), 0);
    let actual = fixture.moved_files();
    for (name, bytes) in files() {
        assert_eq!(actual[&name], bytes);
    }
    fixture.quiet();
}

#[test]
fn moved_unsynced_source_requires_a_successful_barrier_and_never_recounts_bytes() {
    let fixture = Fixture::new();
    fixture.dirty_move();
    let original = fixture.moved_files();
    let mut budget = ResourceBudget::new(1, 0, Deadline::after(Duration::from_secs(10)));
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    assert_eq!(
        session
            .reconcile(
                &artifact_key(1),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap(),
        ArtifactReclamationOutcome::AbsentAfterBarrier
    );
    drop(session);
    assert_eq!(budget.remaining_io_bytes(), 0);
    assert_eq!(fixture.moved_files(), original);
    fixture.quiet();
}

#[test]
fn barrier_error_and_unwind_at_all_four_sync_points_release_protection_and_retry() {
    let mut scenes = 0;
    for point in [
        crate::ReclamationFaultPoint::BeforeGenerationsSync,
        crate::ReclamationFaultPoint::GenerationsSynced,
        crate::ReclamationFaultPoint::BeforeQuarantineSync,
        crate::ReclamationFaultPoint::QuarantineSynced,
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let fixture = Fixture::new();
            fixture.dirty_move();
            let original = fixture.moved_files();
            let faults = fixture.store.reclamation_faults();
            faults.arm(point, 1, action).unwrap();
            let mut budget = fixture.budget(1);
            let result = catch_unwind(AssertUnwindSafe(|| {
                // No owner or success classification may escape a failed barrier.
                drop(fixture.store.begin_reclamation_recovery(&mut budget)?);
                Ok::<_, cognivium_common::StableError>(())
            }));
            assert!(faults.was_triggered());
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                FaultAction::Exit => unreachable!(),
            }
            assert_eq!(budget.remaining_candidates(), 1);
            fixture.quiet();
            let peer = LocalArtifactStore::open(fixture.root.path()).unwrap();
            let mut retry = fixture.budget(1);
            let mut session = peer.begin_reclamation_recovery(&mut retry).unwrap();
            assert_eq!(
                session
                    .reconcile(
                        &artifact_key(1),
                        &fixture.manifest.manifest_digest,
                        "durable reclaimed"
                    )
                    .unwrap(),
                ArtifactReclamationOutcome::AbsentAfterBarrier
            );
            drop(session);
            assert_eq!(fixture.moved_files(), original);
            fixture.quiet();
            scenes += 1;
        }
    }
    assert_eq!(scenes, 8);
}

#[test]
fn original_parent_deadline_candidate_and_readonly_refuse_before_filesystem_work() {
    let fixture = Fixture::new();
    let before = fixture.governor.snapshot().unwrap().classes;
    let held = fixture
        .parent
        .reserve(fixture.parent.usage().limit - 1)
        .unwrap();
    assert_eq!(
        fixture
            .store
            .begin_reclamation_recovery(&mut fixture.budget(1))
            .unwrap_err()
            .code,
        "ARTIFACT_MEMORY"
    );
    drop(held);
    for mut budget in [
        ResourceBudget::new(0, 1, Deadline::unbounded()),
        ResourceBudget::new(1, 1, Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            fixture
                .store
                .begin_reclamation_recovery(&mut budget)
                .is_err()
        );
    }
    let observer_parent = SharedMemoryBudget::new(4096);
    let readonly = fixture
        .governor
        .observe_scoped_read_operation(
            &observer_parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 64,
                maximum_metadata_operations: 64,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        readonly
            .run(|| {
                drop(
                    fixture
                        .store
                        .begin_reclamation_recovery(&mut fixture.budget(1))?,
                );
                Ok(())
            })
            .unwrap_err()
            .code,
        "IO_OPERATION_READ_ONLY"
    );
    assert_eq!(readonly.seal().unwrap().metadata_operations, 0);
    drop(readonly);
    assert_eq!(fixture.governor.snapshot().unwrap().classes, before);
    let reader = LocalArtifactStore::open_existing_read_only_with_resources(
        fixture.root.path(),
        fixture.governor.clone(),
        ArtifactLoadMemory::new(fixture.parent.clone()),
    )
    .unwrap();
    let reader_before = fixture.governor.snapshot().unwrap().classes;
    assert_eq!(
        reader
            .begin_reclamation_recovery(&mut fixture.budget(1))
            .unwrap_err()
            .code,
        "ARTIFACT_READ_ONLY"
    );
    assert_eq!(fixture.governor.snapshot().unwrap().classes, reader_before);
    fixture.quiet();
}

#[test]
fn cumulative_candidate_and_manifest_allowances_do_not_refill_between_members() {
    let fixture = Fixture::new();
    let second = fixture.store.publish(seed(2), files()).unwrap();
    let manifest_len = fs::metadata(
        fixture
            .store
            .generation_path(&artifact_key(1))
            .unwrap()
            .join("MANIFEST.json"),
    )
    .unwrap()
    .len();
    let mut budget = ResourceBudget::new(
        2,
        manifest_len + 1,
        Deadline::after(Duration::from_secs(10)),
    );
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    assert!(matches!(
        session
            .reconcile(
                &artifact_key(1),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap(),
        ArtifactReclamationOutcome::Quarantined(_)
    ));
    let before = fixture.governor.snapshot().unwrap().classes;
    assert_eq!(
        session
            .reconcile(
                &artifact_key(2),
                &second.manifest_digest,
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    let after = fixture.governor.snapshot().unwrap().classes;
    assert_eq!(
        after
            .values()
            .map(|class| class.completed_bytes_total)
            .sum::<u64>(),
        before
            .values()
            .map(|class| class.completed_bytes_total)
            .sum::<u64>()
    );
    assert_eq!(
        session
            .reconcile(&artifact_key(2), &second.manifest_digest, "retry")
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(fixture.governor.snapshot().unwrap().classes, after);
    drop(session);
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(budget.remaining_io_bytes(), 0);
    assert!(fixture.store.contains(&artifact_key(2)).unwrap());
    fixture.quiet();
}

#[test]
fn escaped_recovery_preserves_original_observer_for_manifest_reads_and_sync() {
    let fixture = Fixture::new();
    let observer_parent = SharedMemoryBudget::new(4096);
    let scope = fixture
        .governor
        .observe_scoped_operation(
            &observer_parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: crate::MAX_MANIFEST_BYTES as u64,
                maximum_metadata_operations: 256,
            },
            Deadline::after(Duration::from_secs(10)),
        )
        .unwrap();
    let mut budget = fixture.budget(1);
    let mut session = scope
        .run(|| fixture.store.begin_reclamation_recovery(&mut budget))
        .unwrap();
    let outcome = std::thread::scope(|threads| {
        threads
            .spawn(|| {
                session.reconcile(
                    &artifact_key(1),
                    &fixture.manifest.manifest_digest,
                    "durable reclaimed",
                )
            })
            .join()
            .unwrap()
    })
    .unwrap();
    assert!(matches!(
        outcome,
        ArtifactReclamationOutcome::Quarantined(_)
    ));
    drop(session);
    let receipt = scope.seal().unwrap();
    assert!(receipt.metadata_operations > 20);
    assert!(receipt.completed_data_bytes > 0);
    drop(scope);
    assert_eq!(observer_parent.usage().used, 0);
    fixture.quiet();
}

#[test]
fn sealed_escaped_scope_refuses_even_absence_and_releases_its_original_fees() {
    let fixture = Fixture::new();
    let observer_parent = SharedMemoryBudget::new(4096);
    let scope = fixture
        .governor
        .observe_scoped_operation(
            &observer_parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 64,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let mut budget = fixture.budget(1);
    let mut session = scope
        .run(|| fixture.store.begin_reclamation_recovery(&mut budget))
        .unwrap();
    scope.seal().unwrap();
    drop(scope);
    assert!(observer_parent.usage().used > 0);
    assert_eq!(
        session
            .reconcile(
                &artifact_key(99),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    drop(session);
    assert_eq!(budget.remaining_candidates(), 1);
    assert_eq!(observer_parent.usage().used, 0);
    fixture.quiet();
}

#[test]
fn namespace_contention_and_opposite_try_lock_order_cannot_move_or_deadlock() {
    let fixture = Fixture::new();
    let peer = LocalArtifactStore::open(fixture.root.path()).unwrap();
    let mut claim_budget = fixture.budget(1);
    let claim = peer
        .claim_reclamation(
            &artifact_key(1),
            &fixture.manifest.manifest_digest,
            &mut claim_budget,
        )
        .unwrap();
    let mut budget = fixture.budget(2);
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    let error = peer
        .begin_reclamation_recovery(&mut fixture.budget(1))
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_NAMESPACE_BUSY");
    assert!(error.retryable);
    assert_eq!(
        session
            .reconcile(
                &artifact_key(1),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert_eq!(
        claim.quarantine("peer").unwrap_err().code,
        "ARTIFACT_NAMESPACE_BUSY"
    );
    assert!(fixture.store.contains(&artifact_key(1)).unwrap());
    assert!(matches!(
        session
            .reconcile(&artifact_key(1), &fixture.manifest.manifest_digest, "retry")
            .unwrap(),
        ArtifactReclamationOutcome::Quarantined(_)
    ));
    drop(session);
    fixture.quiet();
}

#[test]
fn wrong_manifest_and_independent_reader_preserve_original_source_and_release_partial_claim() {
    let fixture = Fixture::new();
    let peer = LocalArtifactStore::open(fixture.root.path()).unwrap();
    let mut budget = fixture.budget(3);
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    assert_eq!(
        session
            .reconcile(
                &artifact_key(1),
                &Digest::blake3(b"wrong"),
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "ARTIFACT_CORRUPT"
    );
    let range = peer
        .open_range(&artifact_key(1), &fixture.manifest.manifest_digest)
        .unwrap();
    let source = range.files["postings.bin"].source.clone();
    drop(range);
    assert_eq!(
        session
            .reconcile(
                &artifact_key(1),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "ARTIFACT_GENERATION_BUSY"
    );
    assert!(fixture.store.contains(&artifact_key(1)).unwrap());
    drop(source);
    assert!(matches!(
        session
            .reconcile(&artifact_key(1), &fixture.manifest.manifest_digest, "retry")
            .unwrap(),
        ArtifactReclamationOutcome::Quarantined(_)
    ));
    drop(session);
    fixture.quiet();
}

#[cfg(unix)]
#[test]
fn replacement_and_symlinked_parents_cannot_produce_successful_absence() {
    let fixture = Fixture::new();
    let mut budget = fixture.budget(1);
    let mut session = fixture
        .store
        .begin_reclamation_recovery(&mut budget)
        .unwrap();
    fs::rename(
        fixture.root.path().join("quarantine"),
        fixture.root.path().join("original-quarantine"),
    )
    .unwrap();
    fs::create_dir(fixture.root.path().join("quarantine")).unwrap();
    assert_eq!(
        session
            .reconcile(
                &artifact_key(99),
                &fixture.manifest.manifest_digest,
                "durable reclaimed"
            )
            .unwrap_err()
            .code,
        "ARTIFACT_NAMESPACE_CHANGED"
    );
    drop(session);
    fs::rename(
        fixture.root.path().join("generations"),
        fixture.root.path().join("original-generations"),
    )
    .unwrap();
    std::os::unix::fs::symlink(
        fixture.root.path().join("original-generations"),
        fixture.root.path().join("generations"),
    )
    .unwrap();
    assert!(
        fixture
            .store
            .begin_reclamation_recovery(&mut fixture.budget(1))
            .is_err()
    );
    fixture.quiet();
}
