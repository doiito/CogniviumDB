//! Illegal durable phases and a real target race after namespace preflight.
use super::*;

#[test]
fn published_intent_and_quarantined_illegal_name_combinations_refuse_authenticated_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for case in 0..7 {
        let root = Root::new();
        let config = config();
        let resources = StorageResources::isolated(&config).unwrap();
        let provider = Arc::new(PausedProvider::new());
        let storage = seed(root.path(), &config, &resources, &provider);
        let original = storage.capture_encrypted_backup_snapshot().unwrap();
        let record = catalog(&storage).remove(0);
        let source = root.path().join("base").join(&record.name);
        let target = quarantine(root.path(), &record);
        if case == 2 || case == 3 {
            storage
                .publication_hooks
                .controller
                .arm(
                    StorageFaultPoint::EncryptedReclaimIntentPublished,
                    1,
                    FaultAction::Error,
                )
                .unwrap();
            assert_eq!(
                storage.reclaim_storage().unwrap_err().code,
                "INJECTED_IO_ERROR"
            );
            assert!(storage.publication_hooks.controller.was_triggered());
            assert!(!storage.is_write_healthy());
        } else if case >= 4 {
            assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
        }
        match case {
            0 => fs::rename(&source, &target).unwrap(),
            1 | 2 => {
                fs::copy(&source, &target).unwrap();
            }
            3 => {
                fs::copy(
                    &source,
                    root.path().join("base").join(format!(
                        ".retired-{:020}-{}",
                        record.retired_generation + 1,
                        record.name
                    )),
                )
                .unwrap();
            }
            4 => fs::rename(&target, &source).unwrap(),
            5 => {
                fs::copy(&target, &source).unwrap();
            }
            6 => fs::rename(
                &target,
                root.path().join("base").join(format!(
                    ".retired-{:020}-{}",
                    record.retired_generation + 1,
                    record.name
                )),
            )
            .unwrap(),
            _ => unreachable!(),
        }
        if case != 2 && case != 3 {
            reject_live(&storage, root.path(), &provider);
        }
        verify_mvcc(&storage);
        verify_original_backup(original.authenticate().unwrap());
        drop(storage);
        let code = if [0, 1, 3, 6].contains(&case) {
            "STORAGE_METRICS_UNTRUSTED"
        } else {
            "STORAGE_CORRUPT"
        };
        reject_reopen(root.path(), &config, &resources, &provider, code);
        assert_eq!(resources.metadata_memory().usage().used, 0);
        eprintln!(
            "reclaim-namespace-conflict case={case} durable_phase=true readonly_writable_refused=true namespace_unchanged=true original_backup=true refund=true"
        );
    }
}

#[test]
fn actual_target_created_after_intent_is_never_overwritten_and_conflict_can_be_resolved() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = config();
    let resources = StorageResources::isolated(&config).unwrap();
    let provider = Arc::new(PausedProvider::new());
    let storage = seed(root.path(), &config, &resources, &provider);
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    let initial = generation(&storage);
    let record = catalog(&storage).remove(0);
    let source = root.path().join("base").join(&record.name);
    let target = quarantine(root.path(), &record);
    let source_bytes = fs::read(&source).unwrap();
    let target_bytes = vec![0x5a; source_bytes.len()];
    assert_ne!(source_bytes, target_bytes);
    let calls = provider.calls.load(Ordering::SeqCst);
    std::thread::scope(|scope| {
        let pause = storage
            .publication_hooks
            .controller
            .arm_releasable_pause(StorageFaultPoint::EncryptedReclaimIntentPublished, 1)
            .unwrap();
        let worker = scope.spawn(|| storage.reclaim_storage());
        assert!(pause.wait_until_entered(Duration::from_secs(30)).unwrap());
        assert!(storage.publication_hooks.controller.was_triggered());
        assert!(!target.exists());
        fs::write(&target, &target_bytes).unwrap();
        let before = namespace(root.path());
        pause.release();
        assert_eq!(worker.join().unwrap().unwrap_err().code, "IO_ERROR");
        assert_eq!(namespace(root.path()), before);
    });
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(fs::read(&source).unwrap(), source_bytes);
    assert_eq!(fs::read(&target).unwrap(), target_bytes);
    assert!(!storage.is_write_healthy());
    assert!(storage.publication_status().recovery_required);
    verify_mvcc(&storage);
    drop(storage);
    reject_reopen(
        root.path(),
        &config,
        &resources,
        &provider,
        "STORAGE_CORRUPT",
    );
    let evidence = root.path().join("preserved-conflict");
    fs::rename(&target, &evidence).unwrap();
    readonly(root.path(), &config, &resources, &provider, 4, initial + 1);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    assert!(
        catalog(&storage)
            .iter()
            .all(|r| r.phase == RetirementPhase::MoveIntent)
    );
    let calls = provider.calls.load(Ordering::SeqCst);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
    assert_eq!(provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(generation(&storage), initial + 2);
    verify_mvcc(&storage);
    verify_original_backup(original.authenticate().unwrap());
    assert_eq!(fs::read(&evidence).unwrap(), target_bytes);
    drop(storage);
    assert_eq!(resources.metadata_memory().usage().used, 0);
    eprintln!(
        "reclaim-namespace-race entered=true source_and_target_unchanged=true no_replace=true fenced=true conflict_reopen_refused=true preserved_resolution=true resumed_intent=4 refund=true"
    );
}
