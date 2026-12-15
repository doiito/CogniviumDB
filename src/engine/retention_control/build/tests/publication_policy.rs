use super::*;
use cognivium_retention_runtime::RetentionPublicationPolicy;

#[test]
fn batched_historical_target_survives_business_commit_and_checkpoint() {
    super::lifecycle::historical_target(Some(4));
}

#[test]
fn batched_original_work_data_metadata_and_memory_caps_leave_key_available_without_ready() {
    let (_root, db) = fixture_with_sync(true, Some(4));
    for mode in 0..4 {
        let mut command = request();
        match mode {
            0 => command.maximum_candidates = 1,
            1 => command.maximum_device_io_bytes = 1,
            2 => command.maximum_metadata_operations = 1,
            _ => command.maximum_operation_memory_bytes = 1,
        }
        let before = durable(&db);
        let failure = db
            .build_retention_generation(
                "system",
                1,
                "batched-bounded",
                &command,
                &scope(),
                Deadline::unbounded(),
            )
            .unwrap_err();
        let io = failure.progress().io.unwrap();
        assert!(io.admitted_data_bytes <= command.maximum_device_io_bytes);
        assert!(io.metadata_operations <= command.maximum_metadata_operations);
        assert_eq!(durable(&db), before);
        assert_eq!(record(&db).state, RetentionLifecycleState::Building);
        assert!(!db.artifact_store.contains(&key()).unwrap());
        assert_eq!(control_memory(&db).usage().used, 1024);
        drop(failure);
        assert_eq!(control_memory(&db).usage().used, 0);
    }
    let receipt = build(&db, "batched-bounded").unwrap();
    assert_eq!(receipt.view().commit_seq, 3);
    assert!(!receipt.view().idempotent_replay);
    assert!(open_base(&db, &record(&db)).verification.full_artifact);
}

#[test]
fn batched_ready_is_verified_and_same_key_replays_after_reopen_with_immediate_policy() {
    for participants in [1, 4, 8] {
        let (root, db) = fixture_with_sync(true, Some(participants));
        let manage = scope();
        let mut session = pending(&db, &manage, "batched-ready");
        session.prepare().unwrap();
        let prepared = session.prepared.as_ref().unwrap();
        assert_eq!(
            prepared.policy(),
            RetentionPublicationPolicy::Batched { participants }
        );
        assert!(prepared.additional_memory_bytes() > 0);
        assert_eq!(db.metrics().unwrap().commit_seq, 2);
        session.publish().unwrap();
        assert_eq!(db.metrics().unwrap().commit_seq, 2);
        assert_eq!(record(&db).state, RetentionLifecycleState::Building);
        let receipt = session.commit_ready().unwrap();
        assert_eq!(receipt.view().commit_seq, 3);
        let ready = record(&db);
        assert!(open_base(&db, &ready).verification.full_artifact);
        drop(receipt);
        drop(session);
        assert_eq!(control_memory(&db).usage().used, 0);
        drop(db);
        let db = Database::open(sync_config(root.path(), None)).unwrap();
        let replay = build(&db, "batched-ready").unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().commit_seq, 3);
        assert_eq!(record(&db), ready);
        db.verify().unwrap();
    }
}

#[test]
fn batched_publication_without_ready_is_recovered_under_the_same_original_key() {
    let (root, db) = fixture_with_sync(true, Some(4));
    let building = record(&db);
    let manage = scope();
    let mut session = pending(&db, &manage, "batched-interrupted");
    session.prepare().unwrap();
    session.publish().unwrap();
    assert!(db.artifact_store.contains(&key()).unwrap());
    assert_eq!(record(&db), building);
    drop(session);
    drop(db);
    let db = Database::open(sync_config(root.path(), Some(4))).unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    let receipt = build(&db, "batched-interrupted").unwrap();
    assert!(receipt.progress().recovered_publication_bytes > 0);
    assert_eq!(receipt.view().commit_seq, 3);
    assert!(open_base(&db, &record(&db)).verification.full_artifact);
    db.verify().unwrap();
}

#[test]
fn batched_policy_keeps_the_original_request_limit_and_invalid_config_is_rejected() {
    let (_root, db) = fixture_with_sync(true, Some(4));
    let manage = scope();
    let mut session = pending(&db, &manage, "quoted");
    session.prepare().unwrap();
    let prepared = session.prepared.as_ref().unwrap();
    let peak = prepared.plan().maximum_operation_memory_bytes;
    assert!(peak > prepared.additional_memory_bytes() as u64);
    drop(session);
    let mut limited = request();
    limited.maximum_operation_memory_bytes = peak - 1;
    assert!(
        db.build_retention_generation(
            "system",
            1,
            "capped",
            &limited,
            &manage,
            Deadline::unbounded()
        )
        .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 2);
    assert_eq!(record(&db).state, RetentionLifecycleState::Building);
    assert!(!db.artifact_store.contains(&key()).unwrap());
    for participants in [0, 9, usize::MAX] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        assert!(Database::open(sync_config(root.path(), Some(participants))).is_err());
    }
}
