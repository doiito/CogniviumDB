//! Actual durable Catalog/backup inventory coverage, not paged runtime or lease acceptance.
use super::*;

fn discard(db: &Database, key: &str, generations: &[Generation]) -> Result<ManagedWriteResponse> {
    let _guard = db.lock_commit()?;
    let request_digest =
        Digest::blake3(&serde_json::to_vec(&("failed-discard-test-v1", generations)).unwrap())
            .value;
    if let Some(replay) = db.integration_replay_for_request("system", key, &request_digest)? {
        return Ok(replay);
    }
    let state = db.state.read().unwrap();
    let commit = CommitSeq(crate::engine::persistence::next_sequence(&state)?);
    let prepared = state
        .catalog
        .retention_catalog
        .prepare_failed_discard(generations, commit)
        .map_err(integration_corruption)?;
    drop(state);
    db.commit_integration_with_request_digest(
        "system",
        key,
        request_digest,
        IntegrationOperation::DiscardFailedRetentionGenerations { discard: prepared },
        "retention.failed.discard",
        "retention.failed.discarded",
        "retention-failed-discard",
        generations.len() as u64,
    )
}

fn key(generation: u64) -> ArtifactKey {
    ArtifactKey {
        index_id: IndexId::parse(retention_runtime::RETENTION_ARTIFACT_INDEX_ID).unwrap(),
        generation: Generation(generation),
    }
}

fn mixed_db(path: &std::path::Path) -> Database {
    let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
    db.ingest("tenant-a", "base", super::super::tests::input())
        .unwrap();
    commit(
        &db,
        "build-unbound",
        IntegrationOperation::RegisterRetentionGeneration {
            generation: building(1, 1),
        },
    );
    commit(
        &db,
        "fail-unbound",
        IntegrationOperation::FailRetentionGeneration {
            generation: 1,
            failure_code: "BUILD_IO".into(),
        },
    );
    commit(
        &db,
        "publish-bound",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 2, 1, 1),
        },
    );
    commit(
        &db,
        "fail-bound",
        IntegrationOperation::FailRetentionGeneration {
            generation: 2,
            failure_code: "OPEN_IO".into(),
        },
    );
    commit(
        &db,
        "publish-live",
        IntegrationOperation::PublishRetentionGeneration {
            generation: ready_with_artifact(&db, 3, 1, 1),
        },
    );
    db
}

fn assert_tombstones_and_replay(db: &Database, original: &ManagedWriteResponse) {
    let state = db.state.read().unwrap();
    assert_eq!(state.commit_seq, 7);
    let catalog = &state.catalog.retention_catalog;
    for (generation, code, bound) in [(1, "BUILD_IO", false), (2, "OPEN_IO", true)] {
        let record = catalog.get(Generation(generation)).unwrap().unwrap();
        assert_eq!(record.state, RetentionLifecycleState::Reclaimed);
        assert_eq!(record.reclaimed_at, Some(CommitSeq(7)));
        assert_eq!(record.failure_code.as_deref(), Some(code));
        assert_eq!(record.artifact.is_some(), bound);
        assert!(record.activated_at.is_none() && record.retired_at.is_none());
    }
    let summary = catalog.summary().unwrap();
    assert_eq!(summary.revision, 6);
    assert_eq!(summary.total, 3);
    assert_eq!(summary.counts.reclaimed, 2);
    assert_eq!(summary.counts.failed, 0);
    assert_eq!(summary.counts.ready, 1);
    assert_eq!(
        summary.referenced_artifact_bytes,
        catalog
            .get(Generation(3))
            .unwrap()
            .unwrap()
            .artifact
            .unwrap()
            .total_bytes
    );
    drop(state);
    let replay = discard(db, "discard-mixed", &[Generation(1), Generation(2)]).unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.id, original.id);
    assert_eq!(replay.version, original.version);
    assert_eq!(replay.commit_seq, original.commit_seq);
    assert_eq!(replay.trace_id, original.trace_id);
    assert_eq!(db.metrics().unwrap().commit_seq, 7);
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 7);
}

#[test]
fn failed_discard_checkpoint_tail_restart_and_backup_keep_exact_origin_and_reference_inventory() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backups = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let before_backup = backups.path().join("before-discard");
    let after_backup = backups.path().join("after-discard");
    let checkpoint_backup = backups.path().join("checkpoint-discard");
    let db = mixed_db(directory.path());
    let original_records = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    let manifest = db.backup(&before_backup).unwrap();
    assert_eq!(manifest.commit_seq, 6);
    db.checkpoint().unwrap();
    let response = discard(&db, "discard-mixed", &[Generation(1), Generation(2)]).unwrap();
    assert_eq!(response.commit_seq, 7);
    assert_eq!(response.id, "retention-failed-discard");
    assert_eq!(response.version, 2);
    assert_tombstones_and_replay(&db, &response);
    // Logical discard cannot claim physical deletion: the original artifact still exists.
    assert!(db.artifact_store.contains(&key(2)).unwrap());
    let records = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    for (mut expected, actual) in original_records.into_iter().zip(&records) {
        if expected.descriptor.generation.0 <= 2 {
            expected.state = RetentionLifecycleState::Reclaimed;
            expected.reclaimed_at = Some(CommitSeq(7));
        }
        assert_eq!(&expected, actual);
    }
    assert_eq!(db.backup(&after_backup).unwrap().commit_seq, 7);
    drop(db);
    let reopened = Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_tombstones_and_replay(&reopened, &response);
    reopened.checkpoint().unwrap();
    assert_eq!(reopened.backup(&checkpoint_backup).unwrap().commit_seq, 7);
    drop(reopened);
    let checkpointed =
        Database::open(test_config::bounded_database_fixture(directory.path())).unwrap();
    assert_tombstones_and_replay(&checkpointed, &response);
    drop(checkpointed);
    let before = Database::open(test_config::bounded_database_fixture(&before_backup)).unwrap();
    assert_eq!(
        before
            .state
            .read()
            .unwrap()
            .catalog
            .retention_catalog
            .get(Generation(2))
            .unwrap()
            .unwrap()
            .state,
        RetentionLifecycleState::Failed
    );
    assert!(before.artifact_store.contains(&key(2)).unwrap());
    assert!(before.artifact_store.contains(&key(3)).unwrap());
    drop(before);
    for backup in [&after_backup, &checkpoint_backup] {
        let restored = Database::open(test_config::bounded_database_fixture(backup)).unwrap();
        assert_tombstones_and_replay(&restored, &response);
        assert!(!restored.artifact_store.contains(&key(2)).unwrap());
        assert!(restored.artifact_store.contains(&key(3)).unwrap());
    }
}

#[test]
fn invalid_batches_and_request_drift_are_rejected_before_wal_without_partial_catalog_changes() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let db = mixed_db(directory.path());
    let records = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .records()
        .unwrap();
    let summary = db
        .state
        .read()
        .unwrap()
        .catalog
        .retention_catalog
        .summary()
        .unwrap();
    for generations in [
        vec![],
        vec![Generation(1), Generation(3)],
        vec![Generation(1), Generation(4)],
        vec![Generation(2), Generation(1)],
    ] {
        assert!(discard(&db, "reject-discard", &generations).is_err());
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .records()
                .unwrap(),
            records
        );
        assert_eq!(
            db.state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .summary()
                .unwrap(),
            summary
        );
        assert_eq!(db.metrics().unwrap().commit_seq, 6);
        assert_eq!(db.wal.lock().unwrap().snapshot().head, 6);
    }
    discard(&db, "discard-mixed", &[Generation(1), Generation(2)]).unwrap();
    assert!(discard(&db, "discard-mixed", &[Generation(1)]).is_err());
    assert_eq!(db.metrics().unwrap().commit_seq, 7);
}

#[test]
fn wire_and_replay_reject_commit_or_order_drift_without_normalizing_payload() {
    let discard = RetentionFailedDiscard {
        generations: vec![Generation(1), Generation(2)],
        commit_seq: CommitSeq(13),
    };
    let operation = IntegrationOperation::DiscardFailedRetentionGenerations {
        discard: discard.clone(),
    };
    let wire = serde_json::to_string(&operation).unwrap();
    assert_eq!(
        wire,
        r#"{"type":"discard_failed_retention_generations","discard":{"generations":[1,2],"commit_seq":13}}"#
    );
    assert!(serde_json::from_str::<IntegrationOperation>(r#"{"type":"discard_failed_retention_generations","discard":{"generations":[1],"commit_seq":13,"path":"x"}}"#).is_err());
    let catalog = cognivium_retention_catalog::RetentionCatalog::default();
    catalog.register(building(1, 10)).unwrap();
    catalog.mark_failed(Generation(1), "BUILD_IO").unwrap();
    catalog.publish_ready(ready(2, 10, 10)).unwrap();
    catalog.mark_failed(Generation(2), "OPEN_IO").unwrap();
    let records = catalog.records().unwrap();
    let summary = catalog.summary().unwrap();
    assert!(retention_catalog::discard_failed(&catalog, &discard, 12).is_err());
    let mut reversed = discard.clone();
    reversed.generations.reverse();
    assert!(retention_catalog::discard_failed(&catalog, &reversed, 13).is_err());
    assert_eq!(catalog.records().unwrap(), records);
    assert_eq!(catalog.summary().unwrap(), summary);
    assert_eq!(
        retention_catalog::discard_failed(&catalog, &discard, 13).unwrap(),
        ("retention-failed-discard".into(), 2)
    );
}
