use super::super::retention_catalog_tests::{commit, ready_with_artifact};
use super::*;
use cognivium_common::SharedMemoryBudget;
use cognivium_resource_governor::DeviceIoOperationLimits;

#[cfg(feature = "fault-injection")]
mod fault_fixture;
#[cfg(all(unix, feature = "fault-injection"))]
mod process;
#[cfg(feature = "fault-injection")]
mod quarantine_faults;
#[cfg(feature = "fault-injection")]
mod recovery_barrier;

pub(in crate::engine) fn bound_failed_db(path: &Path) -> Database {
    let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    for generation in 1..=3 {
        commit(
            &db,
            &format!("ready-{generation}"),
            IntegrationOperation::PublishRetentionGeneration {
                generation: ready_with_artifact(&db, generation, 1, 1),
            },
        );
        commit(
            &db,
            &format!("failed-{generation}"),
            IntegrationOperation::FailRetentionGeneration {
                generation,
                failure_code: "OPEN_IO".into(),
            },
        );
    }
    db
}

fn failed_key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).unwrap(),
        generation: Generation(generation),
    }
}

fn discard_operation(db: &Database) -> IntegrationOperation {
    let state = db.state.read().unwrap();
    IntegrationOperation::DiscardFailedRetentionGenerations {
        discard: state
            .catalog
            .retention_catalog
            .prepare_failed_discard(
                &[Generation(1), Generation(2)],
                CommitSeq(state.commit_seq + 1),
            )
            .unwrap(),
    }
}

fn generic_write(
    db: &Database,
    key: &str,
    operation: IntegrationOperation,
) -> Result<ManagedWriteResponse> {
    let _guard = db.lock_commit()?;
    db.commit_integration_with_request_digest(
        "system",
        key,
        Digest::blake3(&serde_json::to_vec(&operation).unwrap()).value,
        operation,
        "reclaim.test",
        "reclaimed.test",
        "reclaim.test",
        2,
    )
}

fn snapshot(db: &Database) -> serde_json::Value {
    let state = db.state.read().unwrap();
    let receipts: BTreeMap<_, _> = state.resource.integration_idempotency.iter().collect();
    serde_json::to_value((
        state.commit_seq,
        state.catalog.retention_catalog.records().unwrap(),
        state.catalog.index_catalog.all_records().unwrap(),
        &state.delivery.audits,
        &state.delivery.outbox,
        receipts.into_iter().collect::<Vec<_>>(),
    ))
    .unwrap()
}

fn digest(db: &Database, generation: u64) -> Digest {
    db.state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(generation))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap()
        .manifest_digest
}

#[test]
fn second_bound_busy_rejects_real_generic_write_and_releases_first_claim() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = bound_failed_db(directory.path());
    let second_digest = digest(&db, 2);
    let independent = LocalArtifactStore::open_with_governor(
        directory.path().join("index-artifacts"),
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
    .unwrap();
    let range = independent
        .open_range(&failed_key(2), &second_digest)
        .unwrap();
    let source = range.files["fixture.bin"].source.clone();
    drop(range);
    drop(independent);
    let before = snapshot(&db);
    let disk = super::super::retention_catalog_tests::reclamation::disk_files(directory.path());
    let memory = db.artifact_store.load_memory_snapshot().memory.used;
    let error = generic_write(&db, "second-busy", discard_operation(&db)).unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { code, .. } if code == "ARTIFACT_GENERATION_BUSY")
    );
    assert_eq!(snapshot(&db), before);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 7);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(7));
    assert_eq!(
        super::super::retention_catalog_tests::reclamation::disk_files(directory.path()),
        disk
    );
    assert_eq!(db.artifact_store.load_memory_snapshot().memory.used, memory);
    // A shared open of the first member proves the partial exclusive was dropped.
    drop(
        db.artifact_store
            .open_range(&failed_key(1), &digest(&db, 1))
            .unwrap(),
    );
    drop(source);
    assert_eq!(
        generic_write(&db, "second-busy", discard_operation(&db))
            .unwrap()
            .commit_seq,
        8
    );
    assert!(!db.artifact_store.contains(&failed_key(1)).unwrap());
    assert!(!db.artifact_store.contains(&failed_key(2)).unwrap());
    assert!(db.artifact_store.contains(&failed_key(3)).unwrap());
}

#[test]
fn later_manifest_corruption_is_zero_commit_and_releases_earlier_claim() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = bound_failed_db(directory.path());
    let manifest_path = directory
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(failed_key(2).index_id.as_str().as_bytes()).value,
            2
        ))
        .join("MANIFEST.json");
    let original = fs::read(&manifest_path).unwrap();
    fs::write(&manifest_path, b"invalid manifest").unwrap();
    let before = snapshot(&db);
    let disk = super::super::retention_catalog_tests::reclamation::disk_files(directory.path());
    let error = generic_write(&db, "manifest-retry", discard_operation(&db)).unwrap_err();
    assert!(
        matches!(&error, Error::Conflict(message) if message.contains("ARTIFACT_CORRUPT")),
        "{error:?}"
    );
    assert_eq!(snapshot(&db), before);
    assert_eq!(
        super::super::retention_catalog_tests::reclamation::disk_files(directory.path()),
        disk
    );
    drop(
        db.artifact_store
            .open_range(&failed_key(1), &digest(&db, 1))
            .unwrap(),
    );
    fs::write(&manifest_path, original).unwrap();
    assert_eq!(
        generic_write(&db, "manifest-retry", discard_operation(&db))
            .unwrap()
            .commit_seq,
        8
    );
}

#[test]
fn zero_candidate_io_deadline_and_original_parent_memory_refuse_before_fs() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = bound_failed_db(directory.path());
    let operation = discard_operation(&db);
    let _guard = db.lock_commit().unwrap();
    let before = snapshot(&db);
    let disk = super::super::retention_catalog_tests::reclamation::disk_files(directory.path());
    for (candidates, io, deadline) in [
        (1, 1024 * 1024, Deadline::unbounded()),
        (2, 0, Deadline::unbounded()),
        (2, 1024 * 1024, Deadline::after(Duration::ZERO)),
    ] {
        let prior = db.resource_governor.device_io().snapshot().unwrap();
        assert!(
            ReclamationBatch::prepare(
                &db,
                &operation,
                8,
                &mut ResourceBudget::new(candidates, io, deadline)
            )
            .is_err()
        );
        let next = db.resource_governor.device_io().snapshot().unwrap();
        assert_eq!(next.classes, prior.classes);
        assert_eq!(snapshot(&db), before);
        assert_eq!(
            super::super::retention_catalog_tests::reclamation::disk_files(directory.path()),
            disk
        );
    }
    let memory = db.artifact_store.load_memory_budget();
    let used = memory.usage().used;
    let held = memory.reserve(memory.usage().limit - used - 1).unwrap();
    let prior = db.resource_governor.device_io().snapshot().unwrap();
    let error = ReclamationBatch::prepare(
        &db,
        &operation,
        8,
        &mut ResourceBudget::new(2, 1024 * 1024, Deadline::unbounded()),
    )
    .unwrap_err();
    assert!(matches!(error, Error::Backpressure { code, .. } if code == "ARTIFACT_MEMORY"));
    assert_eq!(
        db.resource_governor.device_io().snapshot().unwrap().classes,
        prior.classes
    );
    drop(held);
    assert_eq!(memory.usage().used, used);
}

#[test]
fn readonly_scope_cannot_commit_and_sealed_claims_become_pending_not_success() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = bound_failed_db(directory.path());
    let parent = SharedMemoryBudget::new(4096);
    let limits = DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1024 * 1024,
        maximum_metadata_operations: 128,
    };
    let readonly = db
        .resource_governor
        .device_io()
        .observe_scoped_read_operation(&parent, limits, Deadline::unbounded())
        .unwrap();
    let before = snapshot(&db);
    let error = readonly
        .run(|| {
            generic_write(&db, "readonly", discard_operation(&db))
                .map_err(|error| StableError::new("ROOT", error.to_string()))
        })
        .unwrap_err();
    assert!(error.message.contains("IO_OPERATION_READ_ONLY"));
    assert_eq!(readonly.seal().unwrap().metadata_operations, 0);
    assert_eq!(snapshot(&db), before);
    drop(readonly);
    let scope = db
        .resource_governor
        .device_io()
        .observe_scoped_operation(&parent, limits, Deadline::unbounded())
        .unwrap();
    let operation = discard_operation(&db);
    let batch = scope
        .run(|| {
            ReclamationBatch::prepare_default(&db, &operation, 8)
                .map(|value| value.unwrap())
                .map_err(|error| StableError::new("ROOT", error.to_string()))
        })
        .unwrap();
    assert_eq!(batch.claims.len(), 2);
    scope.seal().unwrap();
    drop(scope);
    assert!(parent.usage().used > 0);
    // This is the common completion unit, not proof of a durable logical commit.
    let report = batch.finish(&db, true);
    assert_eq!(report.quarantined, 0);
    assert_eq!(report.quarantined_bytes, 0);
    assert_eq!(report.physical_pending, 2);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(snapshot(&db), before);
    drop(
        db.artifact_store
            .open_range(&failed_key(1), &digest(&db, 1))
            .unwrap(),
    );
    drop(
        db.artifact_store
            .open_range(&failed_key(2), &digest(&db, 2))
            .unwrap(),
    );
}

pub(in crate::engine) fn persistent_retired_indexes(path: &Path) -> Database {
    persistent_retired_indexes_config(test_config::bounded_database_fixture(path))
}

fn persistent_retired_indexes_config(config: DatabaseConfig) -> Database {
    let db = Database::open(config).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    for generation in 2..=4 {
        db.build_index_generation(
            "system",
            &format!("build-{generation}"),
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({"k1": 1.5}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            &format!("active-{generation}"),
            &IndexActivationRequest {
                generation,
                expected_active_generation: (generation > 2).then_some(generation - 1),
            },
        )
        .unwrap();
    }
    db
}

#[cfg(feature = "fault-injection")]
#[test]
fn post_wal_storage_fence_defers_fresh_index_claims_without_double_counting() {
    use cognivium_storage_local::{FaultAction, FaultPoint};
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(directory.path());
    config.storage.freeze_rows = 1;
    let db = persistent_retired_indexes_config(config.clone());
    let head = db.metrics().unwrap().commit_seq;
    let before = db.metrics().unwrap();
    let fault = db.publication_faults();
    fault
        .arm(FaultPoint::BeforeReplace, 1, FaultAction::Error)
        .unwrap();
    let policy = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 16,
        quarantine_grace_seconds: 3600,
    };
    let response = db
        .reclaim_index_generations("system", "claim-fulltext", "publication-pending", &policy)
        .unwrap();
    assert!(fault.was_triggered());
    assert_eq!(response.transaction.commit_seq, head + 1);
    assert!(!response.transaction.idempotent_replay);
    assert_eq!(response.reclaimed_generations, [2, 3]);
    assert!(!db.is_ready());
    assert_eq!(response.quarantined_bytes, 0);
    assert_eq!(response.physical_pending, 2);
    let after = db.metrics().unwrap();
    assert_eq!(
        after.index_artifact_quarantines_total,
        before.index_artifact_quarantines_total
    );
    assert_eq!(
        after.index_artifact_physical_pending_total,
        before.index_artifact_physical_pending_total + 2
    );
    for generation in [2, 3] {
        let key = ArtifactKey {
            index_id: IndexId::parse("claim-fulltext").unwrap(),
            generation: Generation(generation),
        };
        assert!(db.artifact_store.contains(&key).unwrap());
        let record = db
            .state
            .read()
            .unwrap()
            .catalog
            .index_catalog
            .get(&key.index_id, key.generation)
            .unwrap()
            .unwrap();
        drop(
            db.artifact_store
                .open_range(&key, &record.artifact.unwrap().manifest_digest)
                .unwrap(),
        );
    }
    assert!(
        db.reclaim_index_generations("system", "claim-fulltext", "publication-pending", &policy)
            .is_err()
    );
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert!(reopened.is_ready());
    assert_eq!(reopened.metrics().unwrap().commit_seq, head + 1);
    let replay = reopened
        .reclaim_index_generations("system", "claim-fulltext", "publication-pending", &policy)
        .unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.commit_seq, head + 1);
}

#[test]
fn real_index_two_member_reclaim_is_canonical_atomic_and_keeps_exact_receipt() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = persistent_retired_indexes(directory.path());
    let id = IndexId::parse("claim-fulltext").unwrap();
    let record = db
        .state
        .read()
        .unwrap()
        .catalog
        .index_catalog
        .get(&id, Generation(3))
        .unwrap()
        .unwrap();
    let bound = record.artifact.unwrap().manifest_digest;
    let second = ArtifactKey {
        index_id: id.clone(),
        generation: Generation(3),
    };
    let independent = LocalArtifactStore::open_with_governor(
        directory.path().join("index-artifacts"),
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
    .unwrap();
    let snapshot_range = independent.open_range(&second, &bound).unwrap();
    let source = snapshot_range.files.values().next().unwrap().source.clone();
    drop(snapshot_range);
    drop(independent);
    let policy = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 16,
        quarantine_grace_seconds: 3600,
    };
    let before = snapshot(&db);
    let disk = super::super::retention_catalog_tests::reclamation::disk_files(directory.path());
    let error = db
        .reclaim_index_generations("system", id.as_str(), "index-retry", &policy)
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { code, .. } if code == "ARTIFACT_GENERATION_BUSY")
    );
    assert_eq!(snapshot(&db), before);
    assert_eq!(
        super::super::retention_catalog_tests::reclamation::disk_files(directory.path()),
        disk
    );
    drop(source);
    let expected_bytes: u64 = [2, 3]
        .into_iter()
        .map(|generation| {
            let directory = directory
                .path()
                .join("index-artifacts/generations")
                .join(format!(
                    "i-{}-g-{generation:020}",
                    Digest::blake3(id.as_str().as_bytes()).value
                ));
            fs::read_dir(directory)
                .unwrap()
                .map(|entry| entry.unwrap().metadata().unwrap().len())
                .sum::<u64>()
        })
        .sum();
    let prior = db.metrics().unwrap().index_artifact_quarantines_total;
    let response = db
        .reclaim_index_generations("system", id.as_str(), "index-retry", &policy)
        .unwrap();
    assert_eq!(response.reclaimed_generations, [2, 3]);
    assert_eq!(response.physical_pending, 0);
    assert_eq!(response.quarantined_bytes, expected_bytes);
    assert_eq!(
        db.metrics().unwrap().index_artifact_quarantines_total,
        prior + 2
    );
    let replay = db
        .reclaim_index_generations("system", id.as_str(), "index-retry", &policy)
        .unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(
        replay.transaction.commit_seq,
        response.transaction.commit_seq
    );
    assert_eq!(replay.quarantined_bytes, 0);
    assert_eq!(
        db.metrics().unwrap().index_artifact_quarantines_total,
        prior + 2
    );
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_eq!(
        reopened.metrics().unwrap().commit_seq,
        response.transaction.commit_seq
    );
    assert!(!reopened.artifact_store.contains(&second).unwrap());
}

#[test]
fn generic_index_malformed_payload_is_rejected_before_wal() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = persistent_retired_indexes(directory.path());
    let before = snapshot(&db);
    let disk = super::super::retention_catalog_tests::reclamation::disk_files(directory.path());
    let head = db.metrics().unwrap().commit_seq;
    for (generations, commit) in [
        (vec![Generation(3), Generation(2)], head + 1),
        (vec![Generation(2), Generation(2)], head + 1),
        (vec![Generation(2), Generation(4)], head + 1),
        (vec![Generation(2)], head),
    ] {
        let operation = IntegrationOperation::ReclaimIndexGenerations {
            reclamation: IndexReclamation {
                index_id: IndexId::parse("claim-fulltext").unwrap(),
                generations,
                commit_seq: CommitSeq(commit),
            },
        };
        assert!(generic_write(&db, "invalid-index", operation).is_err());
        assert_eq!(snapshot(&db), before);
        assert_eq!(db.wal.lock().unwrap().snapshot().head, head);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
        assert_eq!(
            super::super::retention_catalog_tests::reclamation::disk_files(directory.path()),
            disk
        );
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn wal_uncertainty_and_unwind_release_all_claims_without_quarantine() {
    use cognivium_wal::{FaultAction, FaultPoint};
    use fault_fixture::{assert_recovered_artifacts, inventory};
    let mut scenes = 0;
    for point in [FaultPoint::FrameWritten, FaultPoint::DataSynced] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let db = bound_failed_db(directory.path());
            let first_digest = digest(&db, 1);
            let bindings = [first_digest.clone(), digest(&db, 2), digest(&db, 3)];
            let original = inventory(directory.path(), failed_key(1).index_id.as_str()).0;
            let faults = db.wal_faults().unwrap();
            faults.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                generic_write(&db, "uncertain-discard", discard_operation(&db))
            }));
            assert!(faults.was_triggered());
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                FaultAction::Exit => unreachable!(),
            }
            assert!(db.artifact_store.contains(&failed_key(1)).unwrap());
            assert!(db.artifact_store.contains(&failed_key(2)).unwrap());
            drop(
                db.artifact_store
                    .open_range(&failed_key(1), &first_digest)
                    .unwrap(),
            );
            assert_eq!(db.artifact_store.load_memory_snapshot().memory.used, 0);
            let (files, moved) = inventory(directory.path(), failed_key(1).index_id.as_str());
            assert_eq!(files, original);
            assert!(moved.is_empty());
            drop(db);
            // Both fault points leave a complete frame. Writable recovery must
            // replay it and finish physical debt, without losing artifact data.
            let reopened =
                Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
            assert_eq!(reopened.metrics().unwrap().commit_seq, 8);
            assert_eq!(reopened.wal.lock().unwrap().snapshot().head, 8);
            assert_eq!(reopened.storage.head().unwrap(), CommitSeq(8));
            for generation in 1..=3 {
                assert_eq!(
                    reopened
                        .state
                        .read()
                        .unwrap()
                        .catalog
                        .retention_catalog
                        .get(Generation(generation))
                        .unwrap()
                        .unwrap()
                        .state,
                    if generation < 3 {
                        RetentionLifecycleState::Reclaimed
                    } else {
                        RetentionLifecycleState::Failed
                    }
                );
            }
            assert_recovered_artifacts(&reopened, directory.path(), &original, &bindings, true);
            scenes += 1;
        }
    }
    assert_eq!(scenes, 4);
}
