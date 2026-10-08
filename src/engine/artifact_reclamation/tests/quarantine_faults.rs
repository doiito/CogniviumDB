//! Real generic and public Index writes; syscall hooks do not simulate power loss.
use super::{fault_fixture::*, *};
use crate::engine::retention_catalog_tests::reclamation::disk_files;
use cognivium_testkit::fault::FaultAction;
use std::panic::{AssertUnwindSafe, catch_unwind};

#[test]
fn generic_real_transition_error_and_unwind_matrix_preserves_durable_content() {
    let mut scenes = 0;
    for point in POINTS {
        for occurrence in 1..=2 {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let directory = tempfile::tempdir().unwrap();
                let config = test_config::bounded_database_fixture(directory.path());
                let db = bound_failed_db(directory.path());
                let before = snapshot(&db);
                let original_disk = disk_files(directory.path());
                let original = inventory(directory.path(), failed_key(1).index_id.as_str()).0;
                let faults = db.artifact_store.reclamation_faults();
                faults.arm(point, occurrence, action).unwrap();
                let result = catch_unwind(AssertUnwindSafe(|| write_with_report(&db)));
                assert!(faults.was_triggered(), "{point:?}/{occurrence}/{action:?}");
                let committed = point != Point::ClaimBound;
                assert_failed_terminal(&db, committed);
                let (files, moved) = inventory(directory.path(), failed_key(1).index_id.as_str());
                assert_eq!(files, original);
                match action {
                    FaultAction::Error if !committed => {
                        assert!(result.unwrap().is_err());
                        assert_eq!(snapshot(&db), before);
                        assert_eq!(disk_files(directory.path()), original_disk);
                        assert!(moved.is_empty());
                    }
                    FaultAction::Error => {
                        let (transaction, report) = result.unwrap().unwrap();
                        assert_eq!(transaction.commit_seq, 8);
                        assert_eq!(report.quarantined, 1);
                        assert_eq!(report.physical_pending, 1);
                        assert_eq!(
                            report.quarantined_bytes,
                            bytes_for(&original, 3 - occurrence as u64)
                        );
                        let expected = if point == Point::BeforeRename {
                            BTreeSet::from([3 - occurrence as u64])
                        } else {
                            BTreeSet::from([1, 2])
                        };
                        assert_eq!(moved, expected);
                        let metrics = db.metrics().unwrap();
                        assert_eq!(metrics.index_artifact_quarantines_total, 1);
                        assert_eq!(metrics.index_artifact_physical_pending_total, 1);
                        assert_eq!(metrics.commit_seq, 8);
                    }
                    FaultAction::Panic => {
                        assert!(result.is_err());
                        assert_eq!(moved, moved_before_stop(point, occurrence as u64));
                        if !committed {
                            assert_eq!(snapshot(&db), before);
                            assert_eq!(disk_files(directory.path()), original_disk);
                        }
                    }
                    FaultAction::Exit => unreachable!(),
                }
                quiet(&db);
                // A second store verifies kernel locks, not just Arc counters.
                let independent =
                    LocalArtifactStore::open(directory.path().join("index-artifacts")).unwrap();
                for generation in 1..=3 {
                    if !moved.contains(&generation) {
                        let opened = independent
                            .open(&failed_key(generation), &digest(&db, generation))
                            .unwrap();
                        assert_eq!(
                            opened.files["fixture.bin"],
                            format!("generation-{generation}").as_bytes()
                        );
                        drop(opened);
                    }
                }
                drop(independent);
                drop(db);
                let reopened = Database::open(config).unwrap();
                assert_failed_terminal(&reopened, committed);
                assert_eq!(
                    inventory(directory.path(), failed_key(1).index_id.as_str()).0,
                    original
                );
                if !committed {
                    let (response, report) = write_with_report(&reopened).unwrap();
                    assert_eq!(response.commit_seq, 8);
                    assert_eq!(report.quarantined, 2);
                    assert_eq!(report.physical_pending, 0);
                }
                scenes += 1;
            }
        }
    }
    assert_eq!(scenes, 28);
}

#[test]
fn public_index_real_transition_error_matrix_reports_only_known_receipts() {
    let mut scenes = 0;
    for point in POINTS {
        for occurrence in 1..=2 {
            let directory = tempfile::tempdir().unwrap();
            let db = persistent_retired_indexes(directory.path());
            let before = snapshot(&db);
            let metrics = db.metrics().unwrap();
            let original = inventory(directory.path(), "claim-fulltext").0;
            let faults = db.artifact_store.reclamation_faults();
            faults.arm(point, occurrence, FaultAction::Error).unwrap();
            let result = db.reclaim_index_generations(
                "system",
                "claim-fulltext",
                REQUEST_KEY,
                &index_policy(),
            );
            assert!(faults.was_triggered(), "{point:?}/{occurrence}");
            if point == Point::ClaimBound {
                assert!(result.is_err());
                assert_eq!(snapshot(&db), before);
                assert_eq!(db.wal.lock().unwrap().snapshot().head, metrics.commit_seq);
                let response = db
                    .reclaim_index_generations(
                        "system",
                        "claim-fulltext",
                        REQUEST_KEY,
                        &index_policy(),
                    )
                    .unwrap();
                assert_eq!(response.reclaimed_generations, [2, 3]);
                assert_eq!(response.physical_pending, 0);
            } else {
                let response = result.unwrap();
                assert_eq!(response.reclaimed_generations, [2, 3]);
                assert_eq!(response.transaction.commit_seq, metrics.commit_seq + 1);
                assert_eq!(response.physical_pending, 1);
                assert_eq!(
                    response.quarantined_bytes,
                    bytes_for(&original, 5 - occurrence as u64)
                );
                assert_eq!(response.quarantine_purged, 0);
                let after = db.metrics().unwrap();
                assert_eq!(
                    after.index_artifact_quarantines_total,
                    metrics.index_artifact_quarantines_total + 1
                );
                assert_eq!(
                    after.index_artifact_physical_pending_total,
                    metrics.index_artifact_physical_pending_total + 1
                );
                // Observe before replay/startup can retry historical debt.
                let (_, moved) = inventory(directory.path(), "claim-fulltext");
                let expected = if point == Point::BeforeRename {
                    BTreeSet::from([5 - occurrence as u64])
                } else {
                    BTreeSet::from([2, 3])
                };
                assert_eq!(moved, expected);
            }
            assert_eq!(inventory(directory.path(), "claim-fulltext").0, original);
            let state = db.state.read().unwrap();
            let id = IndexId::parse("claim-fulltext").unwrap();
            let active = state
                .catalog
                .index_catalog
                .get(&id, Generation(4))
                .unwrap()
                .unwrap();
            assert_eq!(active.state, LifecycleState::Active);
            let active_digest = active.artifact.unwrap().manifest_digest;
            drop(state);
            drop(
                db.artifact_store
                    .open_range(
                        &ArtifactKey {
                            index_id: id,
                            generation: Generation(4),
                        },
                        &active_digest,
                    )
                    .unwrap(),
            );
            let head = db.metrics().unwrap().commit_seq;
            drop(db);
            let reopened =
                Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
            let replay = reopened
                .reclaim_index_generations("system", "claim-fulltext", REQUEST_KEY, &index_policy())
                .unwrap();
            assert!(replay.transaction.idempotent_replay);
            assert_eq!(replay.transaction.commit_seq, head);
            assert_eq!(replay.quarantined_bytes, 0);
            assert_eq!(inventory(directory.path(), "claim-fulltext").0, original);
            scenes += 1;
        }
    }
    assert_eq!(scenes, 14);
}
