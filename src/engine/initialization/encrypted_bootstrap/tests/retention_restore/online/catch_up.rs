use super::*;
use cognivium_retention_control_api::{
    RetentionBuildRequest, RetentionCatchUpRequest, RetentionLifecycleState,
    RetentionRegisterRequest,
};

#[test]
fn identical_encrypted_history_shared_original_account_rejects_a_foreign_refresh_runtime() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let copied = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    copy_closed_root(f.root.path(), copied.path());
    assert_eq!(
        file_fingerprints(f.root.path()),
        file_fingerprints(copied.path())
    );
    let first_catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let second_catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let shared_metadata = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut other_config = f.config.clone();
    other_config.data_dir = copied.path().to_owned();
    let consolidation = MemoryConsolidationMemory::new_replay(second_catalog.clone());
    let other = EncryptedBootstrap::open_nonempty_replayed(
        &other_config,
        f.resources.clone(),
        replay_resources(&other_config, &second_catalog, &consolidation),
    )
    .unwrap();
    let first = handoff(replay(&f, &first_catalog).unwrap(), &shared_metadata).unwrap();
    let second = handoff(other, &shared_metadata).unwrap();
    let first_owner = first.active_retention_owner_for_test().unwrap();
    let second_owner = second.active_retention_owner_for_test().unwrap();
    assert!(!Arc::ptr_eq(&first_owner, &second_owner));
    assert!(
        first_owner
            .factory_registry()
            .memory()
            .shares_account(second_owner.factory_registry().memory())
    );
    let first_old = first_owner.active_provider_at(CommitSeq(3)).unwrap();
    let second_old = second_owner.active_provider_at(CommitSeq(3)).unwrap();
    let response = cognivium_retention_control_api::MAX_RETENTION_CATCH_UP_RESPONSE_BYTES;
    let mut caught = first
        .catch_up_retention_generation(
            &request(7),
            Deadline::unbounded(),
            shared_metadata.reserve(response).unwrap(),
        )
        .unwrap();
    let foreign = second
        .catch_up_retention_generation(
            &request(7),
            Deadline::unbounded(),
            shared_metadata.reserve(response).unwrap(),
        )
        .unwrap();
    caught.replace_origin_for_test(&foreign, 4);
    assert!(
        caught.refresh_active().is_err(),
        "same history and original account cannot substitute a different live Runtime"
    );
    assert!(Arc::ptr_eq(
        &first_old,
        &first_owner.active_provider_at(CommitSeq(3)).unwrap()
    ));
    assert!(Arc::ptr_eq(
        &second_old,
        &second_owner.active_provider_at(CommitSeq(3)).unwrap()
    ));
    assert_eq!(first.heads().unwrap(), (3, 3, 3));
    assert_eq!(second.heads().unwrap(), (3, 3, 3));
}

fn scope() -> RetentionManageScope {
    RetentionManageScope::new("actual-encrypted-catch-up-admin", 1, [61; 32]).unwrap()
}
fn request(generation: u64) -> RetentionCatchUpRequest {
    RetentionCatchUpRequest {
        generation,
        limits: Default::default(),
    }
}

#[test]
fn actual_foreign_equal_capacity_account_storage_store_runtime_registry_and_catalog_are_rejected() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let first = seed(true, 0);
    let second = seed(true, 0);
    let (db, _, _) = public(&first);
    let (other, _, _) = public(&second);
    let original = db.active_retention_runtime_for_test();
    let foreign = other
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    let left = db.active_retention_accounts_for_test().1;
    let right = other.active_retention_accounts_for_test().1;
    assert_eq!(left.usage().limit, right.usage().limit);
    assert!(!left.shares_account(&right));
    for field in 0..6 {
        let mut caught = db
            .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
            .unwrap();
        caught.replace_origin_for_test(&foreign, field);
        assert!(caught.advance().is_err(), "origin field {field}");
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), 3);
        assert!(Arc::ptr_eq(
            &original,
            &db.active_retention_runtime_for_test()
        ));
    }
    drop(foreign);
    let valid = db
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    drop(valid.refresh_active().unwrap());
    db.ingest(
        "tenant",
        "after-refused-foreign-origin",
        crate::engine::tests::input(),
    )
    .unwrap();
    db.ready().unwrap();
    assert_eq!(db.commit_seq().unwrap(), 4);
}

#[test]
fn actual_active_refresh_preserves_original_runtime_old_reader_and_public_write_reopen() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let (db, config, resources) = public(&f);
    let runtime = db.active_retention_runtime_for_test();
    let old = runtime.active_provider_at(CommitSeq(3)).unwrap();
    let due = db.active_retention_due_for_test("tenant", 6000).unwrap();
    let caught = db
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    let before = caught.response().unwrap();
    let receipt = caught.refresh_active().unwrap();
    assert_eq!(receipt.view().observed_head, before.observed_head);
    assert_eq!(receipt.view().examined_commits, before.examined_commits);
    assert_eq!(receipt.view().logical_io_bytes, before.logical_io_bytes);
    assert!(receipt.view().device_read_bytes >= before.device_read_bytes);
    assert_eq!(receipt.view().device_write_bytes, 0);
    assert_eq!(db.commit_seq().unwrap(), 3, "refresh writes no WAL");
    assert!(Arc::ptr_eq(
        &runtime,
        &db.active_retention_runtime_for_test()
    ));
    let refreshed = runtime.active_provider_at(CommitSeq(3)).unwrap();
    assert!(!Arc::ptr_eq(&old, &refreshed));
    assert_eq!(old.watermark().delta_seq, CommitSeq(3));
    assert_eq!(
        db.active_retention_due_for_test("tenant", 6000).unwrap(),
        due
    );
    db.ingest(
        "tenant",
        "after-actual-active-refresh",
        crate::engine::tests::input(),
    )
    .unwrap();
    assert_eq!(refreshed.watermark().delta_seq, CommitSeq(4));
    assert_eq!(
        old.watermark().delta_seq,
        CommitSeq(3),
        "held reader retains its old projection"
    );
    db.ready().unwrap();
    assert_eq!(db.metrics().unwrap().transaction_memory.used, 0);
    drop((receipt, old, refreshed, runtime, db));
    let reopened = EncryptedDatabase::open(config, resources).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 4);
    assert_eq!(reopened.active_retention_generation_for_test(), Some(7));
    assert_eq!(
        reopened
            .active_retention_due_for_test("tenant", 6000)
            .unwrap(),
        due
    );
    assert!(
        reopened
            .ingest(
                "tenant",
                "after-actual-active-refresh",
                crate::engine::tests::input()
            )
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn actual_some_active_opens_retired_ready_and_active_without_changing_catalog_or_keys() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed_for_state(true, 0, None, Some(RetentionLifecycleState::Retired));
    let (db, config, resources) = public(&f);
    let runtime = db.active_retention_runtime_for_test();
    let retired = db
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    assert_eq!(
        retired.response().unwrap().state,
        RetentionLifecycleState::Retired
    );
    assert!(retired.refresh_active().is_err());
    let active = db
        .catch_up_retention_generation("system", &request(8), &scope(), Deadline::unbounded())
        .unwrap();
    assert_eq!(
        active.response().unwrap().state,
        RetentionLifecycleState::Active
    );
    drop(active.refresh_active().unwrap());
    let registered = db
        .register_retention_generation(
            "system",
            "ready-next-register",
            &serde_json::from_str::<RetentionRegisterRequest>(
                r#"{"provider":"retention.paged","options":{"version":1},"deadline_ms":30000}"#,
            )
            .unwrap(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(registered.view().generation, 9);
    drop(
        db.build_retention_generation(
            "system",
            9,
            "ready-next-build",
            &RetentionBuildRequest {
                deadline_ms: 30_000,
                ..Default::default()
            },
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap(),
    );
    let head = db.commit_seq().unwrap();
    let ready = db
        .catch_up_retention_generation("system", &request(9), &scope(), Deadline::unbounded())
        .unwrap();
    let response = ready.response().unwrap();
    assert_eq!(response.state, RetentionLifecycleState::Ready);
    assert!(ready.refresh_active().is_err());
    assert_eq!(db.commit_seq().unwrap(), head);
    assert_eq!(db.active_retention_generation_for_test(), Some(8));
    assert!(Arc::ptr_eq(
        &runtime,
        &db.active_retention_runtime_for_test()
    ));
    db.ready().unwrap();
    drop((registered, runtime, db));
    let reopened = EncryptedDatabase::open(config, resources).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.active_retention_generation_for_test(), Some(8));
    assert_eq!(reopened.commit_seq().unwrap(), head);
}

#[test]
fn actual_active_offlock_authority_reentry_and_racing_suffix_refuse_install_and_preserve_writes() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(true, 0);
    let (db, config, resources) = public(&f);
    let original = db.active_retention_runtime_for_test();
    let caught = db
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    db.ingest(
        "tenant",
        "before-refresh-suffix",
        crate::engine::tests::input(),
    )
    .unwrap();
    let reentrant = db.clone();
    let called = Arc::new(AtomicBool::new(false));
    let seen = called.clone();
    let result = crate::engine::authority::with_evidence_read_hook(
        Box::new(move || {
            assert_eq!(reentrant.active_retention_window_for_test(), (true, true));
            reentrant.ready().unwrap();
            std::thread::spawn(move || {
                reentrant
                    .ingest(
                        "tenant",
                        "during-refresh-suffix",
                        crate::engine::tests::input(),
                    )
                    .unwrap();
            })
            .join()
            .unwrap();
            seen.store(true, Ordering::SeqCst);
        }),
        || caught.refresh_active(),
    );
    assert!(called.load(Ordering::SeqCst));
    assert!(
        result.is_err(),
        "a later published head cannot install an older observed prefix"
    );
    assert!(Arc::ptr_eq(
        &original,
        &db.active_retention_runtime_for_test()
    ));
    assert_eq!(db.commit_seq().unwrap(), 5);
    db.ready().unwrap();
    let retried = db
        .catch_up_retention_generation("system", &request(7), &scope(), Deadline::unbounded())
        .unwrap();
    assert_eq!(retried.refresh_active().unwrap().view().observed_head, 5);
    db.ingest(
        "tenant",
        "after-refused-refresh",
        crate::engine::tests::input(),
    )
    .unwrap();
    drop((original, db));
    let reopened = EncryptedDatabase::open(config, resources).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 6);
}

fn copy_closed_root(source: &std::path::Path, target: &std::path::Path) {
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        let next = target.join(entry.file_name());
        let kind = entry.file_type().unwrap();
        if kind.is_dir() {
            std::fs::create_dir(&next).unwrap();
            copy_closed_root(&entry.path(), &next);
        } else {
            assert!(kind.is_file(), "closed fixture contains no symbolic links");
            std::fs::copy(entry.path(), next).unwrap();
        }
    }
}

#[test]
fn identical_ready_history_shared_account_rejects_foreign_temporary_registry_before_any_advance() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    let f = seed(false, 0);
    let copied = captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    copy_closed_root(f.root.path(), copied.path());
    assert_eq!(
        file_fingerprints(f.root.path()),
        file_fingerprints(copied.path())
    );
    let left_catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let right_catalog = SharedMemoryBudget::new(512 * 1024 * 1024);
    let shared = SharedMemoryBudget::new(512 * 1024 * 1024);
    let mut config = f.config.clone();
    config.data_dir = copied.path().to_owned();
    let consolidation = MemoryConsolidationMemory::new_replay(right_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        f.resources.clone(),
        replay_resources(&config, &right_catalog, &consolidation),
    )
    .unwrap();
    let left = handoff(replay(&f, &left_catalog).unwrap(), &shared).unwrap();
    let right = handoff(replayed, &shared).unwrap();
    assert!(left.retention_status_for_test().unwrap().is_none());
    assert!(right.retention_status_for_test().unwrap().is_none());
    let response = cognivium_retention_control_api::MAX_RETENTION_CATCH_UP_RESPONSE_BYTES;
    let mut caught = left
        .catch_up_retention_generation(
            &request(7),
            Deadline::unbounded(),
            shared.reserve(response).unwrap(),
        )
        .unwrap();
    let foreign = right
        .catch_up_retention_generation(
            &request(7),
            Deadline::unbounded(),
            shared.reserve(response).unwrap(),
        )
        .unwrap();
    caught.replace_origin_for_test(&foreign, 4);
    assert!(
        caught.advance().is_err(),
        "same parent and Ready history cannot substitute the originally opened temporary registry"
    );
    assert_eq!(
        foreign.advance().unwrap().response().unwrap().observed_head,
        2
    );
    assert_eq!(left.heads().unwrap(), (2, 2, 2));
    assert_eq!(right.heads().unwrap(), (2, 2, 2));
    assert!(left.retention_status_for_test().unwrap().is_none());
    assert!(right.retention_status_for_test().unwrap().is_none());
}
