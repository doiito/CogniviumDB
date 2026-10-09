use super::*;

#[test]
fn final_fail_revalidation_rejects_ready_and_leaves_artifact_unbound() {
    let (_root, db) = fixture(true);
    let manage = scope();
    let mut session = pending(&db, &manage, "failed-race");
    session.prepare().unwrap();
    session.publish().unwrap();
    fail(&db);
    let before = durable(&db);
    assert!(
        matches!(session.commit_ready(), Err(Error::CodedConflict { ref code, .. }) if code == "RETENTION_LIFECYCLE_CONFLICT")
    );
    assert_eq!(durable(&db), before);
    assert_eq!(record(&db).state, RetentionLifecycleState::Failed);
    assert!(record(&db).artifact.is_none());
    assert!(db.artifact_store.contains(&key()).unwrap());
}

#[test]
fn busy_commit_can_retry_verified_candidate_without_rescan_or_replenishing_budget() {
    let (_root, db) = fixture(true);
    let manage = scope();
    let mut session = pending(&db, &manage, "busy-ready");
    session.prepare().unwrap();
    session.publish().unwrap();
    let work = session.work.snapshot().unwrap();
    let io = db.artifact_store.range_read_snapshot();
    let guard = db.lock_commit().unwrap();
    assert!(
        matches!(session.commit_ready(), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_WRITE_BUSY")
    );
    assert_eq!(session.work.snapshot().unwrap(), work);
    assert_eq!(db.artifact_store.range_read_snapshot(), io);
    drop(guard);
    assert_eq!(session.commit_ready().unwrap().view().commit_seq, 3);
    assert_eq!(session.work.snapshot().unwrap(), work);
}

#[test]
fn invalid_expired_missing_terminal_and_expensive_busy_do_not_consume_key_or_create_artifact() {
    let (root, db) = fixture(true);
    let before = durable(&db);
    let files = retention_catalog_tests::reclamation::disk_files(root.path());
    let mut invalid = request();
    invalid.maximum_candidates = 0;
    let attempt = db
        .build_retention_generation("other", 0, "", &invalid, &scope(), Deadline::unbounded())
        .unwrap_err();
    assert!(matches!(attempt.error(), Error::Forbidden));
    for (generation, command, deadline) in [
        (0, request(), Deadline::unbounded()),
        (2, request(), Deadline::unbounded()),
        (1, invalid, Deadline::unbounded()),
        (1, request(), Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            db.build_retention_generation(
                "system",
                generation,
                "available",
                &command,
                &scope(),
                deadline
            )
            .is_err()
        );
    }
    let permit = db.retention_runtime.try_admit_operation().unwrap();
    let busy = build(&db, "available").unwrap_err();
    assert!(
        matches!(busy.error(), Error::Backpressure { code, .. } if code == "RETENTION_OPERATION_BUSY")
    );
    drop(permit);
    assert_eq!(durable(&db), before);
    assert_eq!(
        retention_catalog_tests::reclamation::disk_files(root.path()),
        files
    );
    assert_eq!(control_memory(&db).usage().used, 0);
    drop(build(&db, "available").unwrap());
    assert!(matches!(
        build(&db, "new-on-ready").unwrap_err().error(),
        Error::CodedConflict { .. }
    ));
}

#[test]
fn source_work_and_actual_device_limits_fail_before_ready_without_automatic_failed_state() {
    let (_root, db) = fixture(true);
    for mode in 0..3 {
        let mut command = request();
        match mode {
            0 => command.maximum_candidates = 1,
            1 => command.maximum_device_io_bytes = 1,
            _ => command.maximum_operation_memory_bytes = 1,
        }
        let before = durable(&db);
        let failure = db
            .build_retention_generation(
                "system",
                1,
                "bounded",
                &command,
                &scope(),
                Deadline::unbounded(),
            )
            .unwrap_err();
        assert_eq!(record(&db).state, RetentionLifecycleState::Building);
        assert_eq!(durable(&db), before);
        assert!(failure.progress().io.is_some());
        assert!(!db.artifact_store.contains(&key()).unwrap());
        assert_eq!(control_memory(&db).usage().used, 1024);
        drop(failure);
        assert_eq!(control_memory(&db).usage().used, 0);
    }
    drop(build(&db, "bounded").unwrap());
}

#[test]
fn all_limit_and_principal_drift_reject_exact_ready_key_without_io() {
    let (_root, db) = fixture(true);
    drop(build(&db, "drift").unwrap());
    let before = durable(&db);
    let io = db.artifact_store.range_read_snapshot();
    for field in 0..10 {
        let mut command = request();
        match field {
            0 => command.deadline_ms -= 1,
            1 => command.maximum_workspace_bytes -= 1,
            2 => command.maximum_external_scratch_bytes -= 1,
            3 => command.maximum_combined_device_bytes -= 1,
            4 => command.maximum_operation_memory_bytes -= 1,
            5 => command.maximum_candidates -= 1,
            6 => command.maximum_logical_io_bytes -= 1,
            7 => command.maximum_device_io_bytes -= 1,
            8 => command.maximum_metadata_operations -= 1,
            _ => (),
        }
        let manage = if field == 9 {
            RetentionManageScope::new("other-admin", 7, [5; 32]).unwrap()
        } else {
            scope()
        };
        let error = db
            .build_retention_generation(
                "system",
                1,
                "drift",
                &command,
                &manage,
                Deadline::unbounded(),
            )
            .unwrap_err();
        assert!(
            matches!(error.error(), Error::Conflict(_)),
            "{field}: {error:?}"
        );
    }
    assert_eq!(durable(&db), before);
    assert_eq!(db.artifact_store.range_read_snapshot(), io);
}

#[test]
fn successful_and_failed_output_owners_keep_fees_after_database_drop() {
    for failed in [false, true] {
        let (_root, db) = fixture(true);
        let memory = control_memory(&db);
        let result = if failed {
            let mut command = request();
            command.maximum_candidates = 1;
            db.build_retention_generation(
                "system",
                1,
                "owner",
                &command,
                &scope(),
                Deadline::unbounded(),
            )
        } else {
            build(&db, "owner")
        };
        assert_eq!(result.is_err(), failed);
        assert_eq!(memory.usage().used, 1024);
        drop(db);
        assert_eq!(memory.usage().used, 1024);
        drop(result);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn recovery_move_survives_later_build_budget_failure_in_owned_error() {
    let (_root, db) = fixture(true);
    let manage = scope();
    {
        let mut session = pending(&db, &manage, "recover-failure");
        session.prepare().unwrap();
        session.publish().unwrap();
    }
    let mut session = pending(&db, &manage, "recover-failure");
    session.prepare().unwrap();
    session.recover_interrupted().unwrap();
    let moved = session.progress().recovered_publication_bytes;
    assert!(moved > 0);
    session
        .work
        .with_budget(|budget| budget.consume_candidates(budget.remaining_candidates()))
        .unwrap();
    let error = session.publish().unwrap_err();
    let failure = session.failure(error);
    drop(session);
    assert_eq!(failure.progress().recovered_publication_bytes, moved);
    assert_eq!(failure.progress().remaining_candidates, Some(0));
    assert_eq!(record(&db).state, RetentionLifecycleState::Building);
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(control_memory(&db).usage().used, 1024);
    drop(failure);
    assert_eq!(control_memory(&db).usage().used, 0);
    drop(build(&db, "recover-failure").unwrap());
}

#[test]
fn different_seed_final_directory_is_never_adopted_overwritten_or_quarantined() {
    let (root, db) = fixture(true);
    let manage = scope();
    let mut session = pending(&db, &manage, "foreign");
    session.prepare().unwrap();
    let mut foreign = session.seed.clone();
    foreign.config_digest = cognivium_common::Digest::blake3(b"foreign-config");
    db.artifact_store
        .publish(
            foreign,
            BTreeMap::from([("foreign.bin".into(), b"preserve".to_vec())]),
        )
        .unwrap();
    let files =
        retention_catalog_tests::reclamation::disk_files(&root.path().join("index-artifacts"));
    assert!(session.publish().is_err());
    assert_eq!(session.progress().recovered_publication_bytes, 0);
    assert_eq!(
        retention_catalog_tests::reclamation::disk_files(&root.path().join("index-artifacts")),
        files
    );
    assert_eq!(record(&db).state, RetentionLifecycleState::Building);
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
}

#[test]
fn read_only_rejects_even_existing_ready_receipt_before_source_or_device_io() {
    let (root, db) = fixture(true);
    drop(build(&db, "read-only").unwrap());
    drop(db);
    let mut config = test_config::bounded_database_fixture(root.path());
    config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let db = Database::open(config).unwrap();
    let before = durable(&db);
    let error = build(&db, "read-only").unwrap_err();
    assert!(
        matches!(error.error(), Error::CodedConflict { code, .. } if code == "READ_ONLY_REPLICA")
    );
    assert_eq!(error.progress(), RetentionBuildProgress::default());
    assert_eq!(durable(&db), before);
}

#[test]
fn server_caps_and_original_control_parent_reject_before_capturing_source() {
    let (_root, db) = fixture(true);
    let before = durable(&db);
    for field in 0..9 {
        let mut command = request();
        match field {
            0 => command.maximum_workspace_bytes = u64::MAX,
            1 => command.maximum_external_scratch_bytes = u64::MAX,
            2 => command.maximum_combined_device_bytes = u64::MAX,
            3 => command.maximum_operation_memory_bytes = u64::MAX,
            4 => command.maximum_candidates = u64::MAX,
            5 => command.maximum_logical_io_bytes = u64::MAX,
            6 => command.maximum_device_io_bytes = u64::MAX,
            7 => command.maximum_metadata_operations = u64::MAX,
            _ => command.deadline_ms = db.config.retention_runtime.open_timeout_millis + 1,
        }
        let error = db
            .build_retention_generation(
                "system",
                1,
                "caps",
                &command,
                &scope(),
                Deadline::unbounded(),
            )
            .unwrap_err();
        assert!(matches!(error.error(), Error::InvalidInput(_)));
        assert_eq!(error.progress(), RetentionBuildProgress::default());
    }
    let memory = control_memory(&db);
    let held = memory.reserve(memory.usage().limit).unwrap();
    let error = build(&db, "caps").unwrap_err();
    assert!(matches!(error.error(), Error::Backpressure { .. }));
    assert_eq!(error.progress(), RetentionBuildProgress::default());
    drop(held);
    assert_eq!(durable(&db), before);
    assert!(!db.artifact_store.contains(&key()).unwrap());
}
