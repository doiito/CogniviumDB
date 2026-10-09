use super::*;

#[test]
fn public_receipts_survive_checkpoint_tail_restart_and_backup() {
    let (root, db) = fixture(0);
    let config = test_config::bounded_database_fixture(root.path());
    let backups = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let backup = backups.path().join("public-control");
    let original = register(&db, "restart-register").unwrap().view().clone();
    db.checkpoint().unwrap();
    let failed = mark_failed(&db, "restart-fail", 1).unwrap().view().clone();
    db.backup(&backup).unwrap();
    drop(db);
    for path in [root.path(), backup.as_path()] {
        let db = Database::open(test_config::bounded_database_fixture(path)).unwrap();
        let mut expected = original.clone();
        expected.idempotent_replay = true;
        assert_eq!(register(&db, "restart-register").unwrap().view(), &expected);
        let mut expected = failed.clone();
        expected.idempotent_replay = true;
        assert_eq!(
            mark_failed(&db, "restart-fail", 1).unwrap().view(),
            &expected
        );
        assert_eq!(db.wal.lock().unwrap().snapshot().head, 3);
        db.verify().unwrap();
    }
    let db = Database::open(config.clone()).unwrap();
    db.checkpoint().unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    assert!(
        register(&db, "restart-register")
            .unwrap()
            .view()
            .idempotent_replay
    );
    assert!(
        mark_failed(&db, "restart-fail", 1)
            .unwrap()
            .view()
            .idempotent_replay
    );
    assert_eq!(db.wal.lock().unwrap().snapshot().head, 3);
}

#[test]
fn public_register_respects_catalog_quota_without_consuming_key() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.retention_catalog_limits.maximum_building_generations = 1;
    let db = Database::open(config).unwrap();
    db.ingest("tenant-a", "seed", crate::engine::tests::input())
        .unwrap();
    drop(register(&db, "first").unwrap());
    let before = durable(&db);
    let files = disk(root.path());
    let error = register(&db, "quota-retry").unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "RETENTION_CATALOG_LIMIT_EXCEEDED"),
        "{error:?}"
    );
    assert_eq!(durable(&db), before);
    assert_eq!(disk(root.path()), files);
    assert_eq!(memory(&db).usage().used, 0);
    drop(mark_failed(&db, "release-building", 1).unwrap());
    assert_eq!(register(&db, "quota-retry").unwrap().view().generation, 2);
}

#[test]
fn failure_missing_zero_terminal_and_parameter_drift_do_not_write() {
    let (root, db) = fixture(0);
    assert!(matches!(
        mark_failed(&db, "missing", 1),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        mark_failed(&db, "zero", 0),
        Err(Error::InvalidInput(_))
    ));
    drop(register(&db, "register").unwrap());
    drop(mark_failed(&db, "fail", 1).unwrap());
    let before = durable(&db);
    let files = disk(root.path());
    assert!(
        matches!(mark_failed(&db, "again", 1), Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_LIFECYCLE_CONFLICT")
    );
    let mut request = fail_request();
    request.failure_code = "OTHER_CODE".into();
    assert!(matches!(
        db.fail_retention_generation(
            "system",
            1,
            "fail",
            &request,
            &manage(),
            Deadline::unbounded()
        ),
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        mark_failed(&db, "fail", 2),
        Err(Error::Conflict(_))
    ));
    assert_eq!(durable(&db), before);
    assert_eq!(disk(root.path()), files);
}

#[test]
fn explicit_failure_accepts_real_catalog_ready_artifact_but_does_not_delete_it() {
    let (root, db) = fixture(0);
    // This existing generic fixture proves Ready Catalog handling, not paged
    // build/Ready acceptance; that orchestration has its own pending unit.
    let record = retention_catalog_tests::ready_with_artifact(&db, 1, 1, 1);
    retention_catalog_tests::commit(
        &db,
        "ready",
        IntegrationOperation::PublishRetentionGeneration { generation: record },
    );
    let artifacts = disk(&root.path().join("index-artifacts"));
    assert_eq!(
        mark_failed(&db, "fail-ready", 1).unwrap().view().state,
        RetentionLifecycleState::Failed
    );
    assert_eq!(disk(&root.path().join("index-artifacts")), artifacts);
}

#[cfg(feature = "fault-injection")]
#[test]
fn actual_wal_partial_header_failure_fences_both_public_operations_and_recovers() {
    for fail_operation in [false, true] {
        let (root, db) = fixture(0);
        if fail_operation {
            drop(register(&db, "register").unwrap());
        }
        let head = if fail_operation { 2 } else { 1 };
        db.wal_faults()
            .unwrap()
            .arm(
                cognivium_wal::FaultPoint::HeaderPartial,
                1,
                cognivium_wal::FaultAction::Error,
            )
            .unwrap();
        let attempt = if fail_operation {
            mark_failed(&db, "fault-retry", 1)
        } else {
            register(&db, "fault-retry")
        };
        assert!(attempt.is_err());
        assert!(db.wal_faults().unwrap().was_triggered());
        assert!(!db.is_ready());
        assert_eq!(db.state.read().unwrap().commit_seq, head);
        assert_eq!(memory(&db).usage().used, 0);
        assert!(register(&db, "fenced").is_err());
        drop(db);
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(db.state.read().unwrap().commit_seq, head);
        let receipt = if fail_operation {
            mark_failed(&db, "fault-retry", 1).unwrap()
        } else {
            register(&db, "fault-retry").unwrap()
        };
        assert_eq!(receipt.view().commit_seq, head + 1);
        assert!(!receipt.view().idempotent_replay);
        db.verify().unwrap();
    }
}

#[test]
fn read_only_replica_rejects_public_writes_even_for_existing_receipt() {
    let (root, db) = fixture(0);
    drop(register(&db, "original").unwrap());
    drop(db);
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(config).unwrap();
    let before = durable(&db);
    let files = disk(root.path());
    for attempt in [
        register(&db, "original"),
        register(&db, "new"),
        mark_failed(&db, "fail", 1),
    ] {
        assert!(
            matches!(attempt, Err(Error::CodedConflict { ref code, .. }) if code == "READ_ONLY_REPLICA")
        );
    }
    assert_eq!(durable(&db), before);
    assert_eq!(disk(root.path()), files);
    assert_eq!(memory(&db).usage().used, 0);
}

#[cfg(feature = "fault-injection")]
#[test]
fn complete_wal_frame_with_failed_response_recovers_original_receipt_not_new_generation() {
    for fail_operation in [false, true] {
        let (root, db) = fixture(0);
        if fail_operation {
            drop(register(&db, "registered").unwrap());
        }
        let old_head = if fail_operation { 2 } else { 1 };
        db.wal_faults()
            .unwrap()
            .arm(
                cognivium_wal::FaultPoint::Installed,
                1,
                cognivium_wal::FaultAction::Error,
            )
            .unwrap();
        let result = if fail_operation {
            mark_failed(&db, "uncertain", 1)
        } else {
            register(&db, "uncertain")
        };
        assert!(result.is_err());
        assert!(db.wal_faults().unwrap().was_triggered());
        assert!(!db.is_ready());
        assert_eq!(db.state.read().unwrap().commit_seq, old_head);
        assert_eq!(memory(&db).usage().used, 0);
        drop(db);
        let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
        assert_eq!(db.state.read().unwrap().commit_seq, old_head + 1);
        let before = durable(&db);
        let receipt = if fail_operation {
            mark_failed(&db, "uncertain", 1).unwrap()
        } else {
            register(&db, "uncertain").unwrap()
        };
        assert!(receipt.view().idempotent_replay);
        assert_eq!(receipt.view().generation, 1);
        assert_eq!(receipt.view().commit_seq, old_head + 1);
        assert_eq!(durable(&db), before);
        db.verify().unwrap();
    }
}
