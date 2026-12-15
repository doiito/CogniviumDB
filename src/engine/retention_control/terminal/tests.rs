use super::*;
use crate::engine::{retention_control::tests::fixture as physical, test_config};
use cognivium_index_api::{ArtifactKey, ArtifactStore};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_retention_control_api::{RetentionFailRequest, RetentionTerminalResponse};
use cognivium_types::IndexId;
use std::{sync::Arc, time::Duration};

mod faults;
#[cfg(all(unix, feature = "fault-injection"))]
mod process;

fn revision(db: &Database) -> u64 {
    db.state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .summary()
        .unwrap()
        .revision
}
fn reclaim_request(db: &Database) -> RetentionReclaimRequest {
    RetentionReclaimRequest {
        generations: vec![1],
        expected_catalog_revision: revision(db),
        minimum_retired_commits: 1,
        limits: Default::default(),
    }
}
fn discard_request(db: &Database) -> RetentionDiscardFailedRequest {
    RetentionDiscardFailedRequest {
        generations: vec![1, 2],
        expected_catalog_revision: revision(db),
        limits: Default::default(),
    }
}
fn fail(db: &Database, generation: u64) {
    db.fail_retention_generation(
        "system",
        generation,
        &format!("terminal-fail-{generation}"),
        &RetentionFailRequest {
            failure_code: "TERMINAL_TEST".into(),
            deadline_ms: 30_000,
        },
        &physical::manage(),
        Deadline::unbounded(),
    )
    .unwrap();
}
fn fixture(discard: bool) -> (tempfile::TempDir, Arc<Database>) {
    let (root, db) = physical::ready(if discard { 1 } else { 2 }, true);
    if discard {
        fail(&db, 1);
        physical::register(&db, 2);
        fail(&db, 2);
    } else {
        physical::activate(&db, 1, None);
        physical::activate(&db, 2, Some(1));
        physical::register(&db, 3); // One actual commit of retirement grace.
    }
    (root, db)
}
fn key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse("retention").unwrap(),
        generation: Generation(generation),
    }
}
fn apply(db: &Database, discard: bool, key: &str) -> Result<RetentionTerminalReceipt> {
    if discard {
        db.discard_failed_retention_generations(
            "system",
            key,
            &discard_request(db),
            &physical::manage(),
            Deadline::unbounded(),
        )
    } else {
        db.reclaim_retention_generations(
            "system",
            key,
            &reclaim_request(db),
            &physical::manage(),
            Deadline::unbounded(),
        )
    }
}

#[test]
fn public_terminal_batches_preserve_origin_active_runtime_and_original_owned_receipt() {
    for discard in [false, true] {
        let (_root, db) = fixture(discard);
        let reclaim = reclaim_request(&db);
        let failed = discard_request(&db);
        let before = db.metrics().unwrap().commit_seq;
        let receipt = apply(&db, discard, "terminal-owned").unwrap();
        assert_eq!(receipt.view().commit_seq, before + 1);
        assert_eq!(receipt.view().state, RetentionLifecycleState::Reclaimed);
        assert_eq!(
            receipt.view().generations,
            if discard { vec![1, 2] } else { vec![1] }
        );
        assert!(!receipt.view().idempotent_replay);
        let progress = receipt.progress().unwrap();
        assert_eq!(progress.quarantined, 1);
        assert!(progress.quarantined_bytes > 0);
        assert_eq!(progress.physical_pending, 0);
        assert!(!db.artifact_store.contains(&key(1)).unwrap());
        assert!(receipt.io().metadata_operations > 0);
        let original = receipt.view().clone();
        assert!(db.retention_read_memory.usage().used > 0);
        drop(receipt);
        assert_eq!(db.retention_read_memory.usage().used, 0);
        let record = db
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap();
        assert_eq!(
            record.failure_code.as_deref(),
            discard.then_some("TERMINAL_TEST")
        );
        assert!(record.artifact.is_some());
        if !discard {
            let active = db.retention_runtime.active_provider().unwrap().unwrap();
            assert_eq!(active.descriptor().generation, Generation(2));
            assert_eq!(active.watermark().delta_seq, CommitSeq(before + 1));
        }
        // Later Catalog revision and a held expensive permit do not invalidate
        // the original exact request or cause fresh physical work on replay.
        physical::register(&db, if discard { 3 } else { 4 });
        let _permit = db.retention_runtime.try_admit_operation().unwrap();
        let replay = if discard {
            db.discard_failed_retention_generations(
                "system",
                "terminal-owned",
                &failed,
                &physical::manage(),
                Deadline::unbounded(),
            )
        } else {
            db.reclaim_retention_generations(
                "system",
                "terminal-owned",
                &reclaim,
                &physical::manage(),
                Deadline::unbounded(),
            )
        }
        .unwrap();
        let mut expected = original;
        expected.idempotent_replay = true;
        assert_eq!(replay.view(), &expected);
        assert_eq!(replay.progress(), None);
        assert!(replay.io().completed_write_bytes == 0);
        assert_eq!(
            serde_json::from_slice::<RetentionTerminalResponse>(
                &serde_json::to_vec(&replay).unwrap()
            )
            .unwrap(),
            expected
        );
        drop(replay);
        assert_eq!(db.retention_read_memory.usage().used, 0);
    }
}

#[test]
fn public_terminal_cas_grace_state_and_identity_fail_before_any_durable_or_namespace_change() {
    let (root, db) = fixture(false);
    let original = reclaim_request(&db);
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    for mode in 0..9 {
        let mut request = original.clone();
        let mut tenant = "system";
        match mode {
            0 => request.expected_catalog_revision -= 1,
            1 => request.minimum_retired_commits = u64::MAX,
            2 => request.generations = vec![1, 2], // Active member: no partial batch.
            3 => request.generations = vec![1, 999],
            4 => request.generations.clear(),
            5 => tenant = "tenant-a",
            6 => request.limits.maximum_candidates = 1,
            7 => request.limits.maximum_logical_io_bytes = 1,
            _ => request.limits.maximum_device_io_bytes = 1,
        }
        assert!(
            db.reclaim_retention_generations(
                tenant,
                "reject-terminal",
                &request,
                &physical::manage(),
                Deadline::unbounded()
            )
            .is_err(),
            "mode {mode}"
        );
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(db.wal.lock().unwrap().snapshot().head, head);
        assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
        assert_eq!(physical::namespace_bytes(root.path()), files);
        assert_eq!(db.retention_read_memory.usage().used, 0);
    }
    assert!(
        db.reclaim_retention_generations(
            "system",
            "reject-terminal",
            &original,
            &physical::manage(),
            Deadline::after(Duration::ZERO)
        )
        .is_err()
    );
    let _permit = db.retention_runtime.try_admit_operation().unwrap();
    assert!(matches!(
        db.reclaim_retention_generations(
            "system",
            "reject-terminal",
            &original,
            &physical::manage(),
            Deadline::unbounded()
        ),
        Err(Error::Backpressure { .. })
    ));
    drop(_permit);
    let receipt = db
        .reclaim_retention_generations(
            "system",
            "reject-terminal",
            &original,
            &physical::manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(receipt.view().commit_seq, head + 1);
    let other = RetentionManageScope::new("different-subject", 7, [8; 32]).unwrap();
    assert!(matches!(
        db.reclaim_retention_generations(
            "system",
            "reject-terminal",
            &original,
            &other,
            Deadline::unbounded()
        ),
        Err(Error::Conflict(_))
    ));
}

#[test]
fn independent_store_read_pin_blocks_whole_batch_and_same_key_retries_after_release() {
    for discard in [false, true] {
        let (root, db) = fixture(discard);
        let binding = db
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(1))
            .unwrap()
            .unwrap()
            .artifact
            .unwrap();
        let independent = LocalArtifactStore::open_with_governor(
            root.path().join("index-artifacts"),
            cognivium_resource_governor::DeviceIoGovernor::new(Default::default()).unwrap(),
        )
        .unwrap();
        let range = independent
            .open_range(&key(1), &binding.manifest_digest)
            .unwrap();
        let source = range.files.values().next().unwrap().source.clone();
        drop((range, independent));
        let files = physical::namespace_bytes(root.path());
        let head = db.metrics().unwrap().commit_seq;
        assert!(
            matches!(apply(&db, discard, "pinned-terminal"), Err(Error::Backpressure {code,..}) if code == "ARTIFACT_GENERATION_BUSY")
        );
        assert_eq!(db.metrics().unwrap().commit_seq, head);
        assert_eq!(physical::namespace_bytes(root.path()), files);
        drop(source);
        assert_eq!(
            apply(&db, discard, "pinned-terminal")
                .unwrap()
                .view()
                .commit_seq,
            head + 1
        );
    }
}

#[test]
fn original_terminal_receipts_survive_checkpoint_restart_and_backup_restore() {
    for discard in [false, true] {
        let (root, db) = fixture(discard);
        let reclaim = reclaim_request(&db);
        let failed = discard_request(&db);
        let mut original = apply(&db, discard, "terminal-durable")
            .unwrap()
            .view()
            .clone();
        original.idempotent_replay = true;
        physical::register(&db, if discard { 3 } else { 4 });
        let backups = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let backup = backups.path().join("terminal-backup");
        db.backup(&backup).unwrap();
        db.checkpoint().unwrap();
        drop(db);
        for path in [root.path(), backup.as_path()] {
            let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
            let receipt = if discard {
                db.discard_failed_retention_generations(
                    "system",
                    "terminal-durable",
                    &failed,
                    &physical::manage(),
                    Deadline::unbounded(),
                )
            } else {
                db.reclaim_retention_generations(
                    "system",
                    "terminal-durable",
                    &reclaim,
                    &physical::manage(),
                    Deadline::unbounded(),
                )
            }
            .unwrap();
            assert_eq!(receipt.view(), &original);
            assert_eq!(receipt.progress(), None);
            assert!(!db.artifact_store.contains(&key(1)).unwrap());
        }
    }
}

#[test]
fn bounded_authority_record_point_checks_payload_sequence_snapshot_and_original_bytes() {
    use crate::engine::authority::AuthorityRepository;
    let (_root, db) = fixture(true);
    let receipt = apply(&db, true, "point-terminal").unwrap();
    let head = receipt.view().commit_seq;
    let snapshot = db.storage.capture_authority(head, head).unwrap();
    let mut calls = 0;
    let mut bytes = Vec::new();
    snapshot
        .visit_durable_record_bytes(
            CommitSeq(head),
            replay::MAX_REPLAY_BYTES,
            Deadline::unbounded(),
            &mut |payload| {
                calls += 1;
                bytes = payload.to_vec();
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(calls, 1);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["audit"]["subject"], "inspection-admin");
    assert_eq!(
        value["operation"]["discard"]["generations"],
        serde_json::json!([1, 2])
    );
    for (seq, cap, deadline) in [
        (0, 32, Deadline::unbounded()),
        (head + 1, 32, Deadline::unbounded()),
        (head, 1, Deadline::unbounded()),
        (head, 0, Deadline::unbounded()),
        (head, 32, Deadline::after(Duration::ZERO)),
    ] {
        let mut called = false;
        assert!(
            snapshot
                .visit_durable_record_bytes(CommitSeq(seq), cap, deadline, &mut |_| {
                    called = true;
                    Ok(())
                })
                .is_err()
        );
        assert!(!called);
    }
    let historical = db.storage.capture_authority(head, head - 1).unwrap();
    assert!(
        historical
            .visit_durable_record_bytes(
                CommitSeq(head - 1),
                replay::MAX_REPLAY_BYTES,
                Deadline::unbounded(),
                &mut |_| panic!("historical point must reject before callback")
            )
            .is_err()
    );
}

#[test]
fn terminal_parent_metadata_commit_gate_and_readonly_admission_leave_no_mutation() {
    let (root, db) = fixture(true);
    let request = discard_request(&db);
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    let paid = db
        .retention_read_memory
        .reserve(db.retention_read_memory.usage().limit)
        .unwrap();
    assert!(
        db.discard_failed_retention_generations(
            "system",
            "admit-terminal",
            &request,
            &physical::manage(),
            Deadline::unbounded()
        )
        .is_err()
    );
    drop(paid);
    let guard = db.try_lock_commit().unwrap();
    assert!(
        matches!(db.discard_failed_retention_generations("system", "admit-terminal", &request, &physical::manage(), Deadline::unbounded()), Err(Error::Backpressure {ref code,..}) if code == "RETENTION_WRITE_BUSY")
    );
    drop(guard);
    let mut bounded = request.clone();
    bounded.limits.maximum_metadata_operations = 1;
    assert!(
        db.discard_failed_retention_generations(
            "system",
            "admit-terminal",
            &bounded,
            &physical::manage(),
            Deadline::unbounded()
        )
        .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(db.storage.head().unwrap(), CommitSeq(head));
    assert_eq!(physical::namespace_bytes(root.path()), files);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    drop(db);
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::engine::DatabaseAccessMode::ReadOnlyReplica;
    let readonly = Database::open(config).unwrap();
    let opened_files = physical::namespace_bytes(root.path());
    assert!(
        matches!(readonly.discard_failed_retention_generations("system", "admit-terminal", &request, &physical::manage(), Deadline::unbounded()), Err(Error::CodedConflict {ref code,..}) if code == "READ_ONLY_REPLICA")
    );
    assert_eq!(physical::namespace_bytes(root.path()), opened_files);
    drop(readonly);
    let writable = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    assert_eq!(
        writable
            .discard_failed_retention_generations(
                "system",
                "admit-terminal",
                &request,
                &physical::manage(),
                Deadline::unbounded()
            )
            .unwrap()
            .view()
            .commit_seq,
        head + 1
    );
}

#[test]
fn last_member_pin_releases_earlier_claims_and_prevents_any_partial_retired_batch() {
    let (root, db) = physical::ready(3, true);
    for generation in 1..=3 {
        physical::activate(&db, generation, (generation > 1).then_some(generation - 1));
    }
    physical::register(&db, 4);
    let mut request = reclaim_request(&db);
    request.generations = vec![1, 2];
    let second = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(2))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap();
    let range = db
        .artifact_store
        .open_range(&key(2), &second.manifest_digest)
        .unwrap();
    let pin = range.files.values().next().unwrap().source.clone();
    drop(range);
    let head = db.metrics().unwrap().commit_seq;
    let files = physical::namespace_bytes(root.path());
    assert!(
        matches!(db.reclaim_retention_generations("system", "last-pin", &request, &physical::manage(), Deadline::unbounded()), Err(Error::Backpressure {ref code,..}) if code == "ARTIFACT_GENERATION_BUSY")
    );
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(physical::namespace_bytes(root.path()), files);
    let first = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .get(Generation(1))
        .unwrap()
        .unwrap()
        .artifact
        .unwrap();
    drop(
        db.artifact_store
            .open_range(&key(1), &first.manifest_digest)
            .unwrap(),
    );
    drop(pin);
    let receipt = db
        .reclaim_retention_generations(
            "system",
            "last-pin",
            &request,
            &physical::manage(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(receipt.view().generations, vec![1, 2]);
    assert_eq!(receipt.progress().unwrap().quarantined, 2);
    assert_eq!(receipt.progress().unwrap().physical_pending, 0);
}
