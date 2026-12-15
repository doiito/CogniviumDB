//! Real public reopen and freeze retain paid debt without a parallel pool.
use super::*;

fn original_runs(path: &Path) -> Vec<std::ffi::OsString> {
    super::guards::names(path)
        .into_iter()
        .filter(|name| name.to_str().is_some_and(|name| name.starts_with("RUN-")))
        .collect()
}

#[test]
fn paid_catalog_survives_readonly_writable_reopen_and_refunds_its_original_account() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..LocalStorageConfig::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let baseline = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage =
        super::origins::open_shared(root.path(), &config, resources.clone(), provider.clone());
    let old_names = super::guards::names(root.path());
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
    drop(storage);
    assert_eq!(account.usage().used, baseline);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        resources.clone(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 4);
    assert!(
        old_names
            .iter()
            .all(|name| root.path().join("base").join(name).is_file())
    );
    drop(readonly);
    assert_eq!(account.usage().used, baseline);
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        resources,
        provider,
        trusted_root(),
    )
    .unwrap();
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    assert_eq!(writable.maintenance_snapshot().unwrap().retired_pending, 4);
    assert!(
        old_names
            .iter()
            .all(|name| root.path().join("base").join(name).is_file())
    );
    publish(&writable, 5);
    assert!(writable.flush_delta().unwrap());
    let catalog = {
        let runtime = writable.lock_encrypted_runtime().unwrap();
        assert_eq!(runtime.manifest.format_version, 8);
        assert_eq!(runtime.manifest.retired.len(), 4);
        assert!(runtime.manifest.retired.is_paid_on(&account));
        runtime.manifest.retired.clone()
    };
    assert_eq!(writable.head().unwrap(), CommitSeq(5));
    drop(writable);
    assert!(account.usage().used > baseline);
    drop(catalog);
    assert_eq!(account.usage().used, baseline);
}

#[test]
fn fresh_zero_grace_recovery_obeys_original_file_and_byte_purge_caps() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for (max_purge_files, max_purge_bytes, removed) in
        [(2, 32 * 1024 * 1024 * 1024, 2), (256, 1, 0)]
    {
        let root = Root::new();
        let config = LocalStorageConfig {
            freeze_rows: 1,
            max_purge_files,
            max_purge_bytes,
            ..LocalStorageConfig::default()
        };
        let provider = Arc::new(PausedProvider::new());
        let storage = super::origins::open_shared(
            root.path(),
            &config,
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
        );
        let names = original_runs(root.path());
        assert_eq!(names.len(), 4);
        assert_eq!(storage.compact_delta().unwrap(), 1);
        drop(storage);
        for completed in 1..=2 {
            let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
                root.path(),
                config.clone(),
                StorageResources::isolated(&config).unwrap(),
                provider.clone(),
                trusted_root(),
            )
            .unwrap();
            writable
                .finish_encrypted_writable_replay_verified(CommitSeq(4))
                .unwrap();
            assert_eq!(
                names
                    .iter()
                    .filter(|name| root.path().join("base").join(name).is_file())
                    .count(),
                4 - completed * removed
            );
            // The physical deletion is durable; Control receipt confirmation is
            // still work for the not-yet-implemented public reclaim protocol.
            assert_eq!(writable.maintenance_snapshot().unwrap().retired_pending, 4);
            assert_eq!(writable.head().unwrap(), CommitSeq(4));
            assert!(writable.is_write_healthy());
        }
    }
}

#[test]
fn fresh_recovery_refuses_tampered_retired_ciphertext_and_keeps_original_active_data() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    let names = original_runs(root.path());
    assert_eq!(storage.compact_delta().unwrap(), 1);
    drop(storage);
    let damaged_path = root.path().join("base").join(&names[0]);
    let mut damaged = fs::read(&damaged_path).unwrap();
    let position = damaged.len() / 2;
    damaged[position] ^= 1;
    fs::write(&damaged_path, &damaged).unwrap();
    let error = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap_err();
    assert_eq!(error.code, "STORAGE_CORRUPT");
    assert_eq!(fs::read(&damaged_path).unwrap(), damaged);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let id = batch(4).mutations.remove(0).resource_id;
    assert_eq!(
        readonly.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
        Some(vec![4; 8])
    );
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 4);
}

#[test]
fn fresh_retired_unlink_error_and_unwind_keep_authenticated_head_and_resume_without_key_work() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for panic in [false, true] {
        let root = Root::new();
        let config = LocalStorageConfig {
            freeze_rows: 1,
            ..LocalStorageConfig::default()
        };
        let provider = Arc::new(PausedProvider::new());
        let storage = super::origins::open_shared(
            root.path(),
            &config,
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
        );
        let names = original_runs(root.path());
        assert_eq!(storage.compact_delta().unwrap(), 1);
        drop(storage);
        let device = governor();
        let account = memory();
        let (cache, codecs) = reader_context(&config);
        let readers = SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        };
        let (mut owner, opened) = EncryptedManifestFiles::reopen_with_view(
            root.path(),
            &config,
            readers,
            &device,
            &account,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        let calls = provider.calls.load(Ordering::SeqCst);
        let reached = std::cell::Cell::new(false);
        let result = catch_unwind(AssertUnwindSafe(|| {
            owner.reclaim_with_hook(&opened.manifest, &|removed| {
                assert_eq!(removed, 1);
                reached.set(true);
                if panic {
                    panic!("after the first authenticated retired unlink");
                }
                Err(StableError::new(
                    "RETIRED_UNLINK_TEST",
                    "after the first authenticated retired unlink",
                ))
            })
        }));
        assert!(reached.get());
        assert!(if panic {
            result.is_err()
        } else {
            result.unwrap().is_err()
        });
        assert!(owner.recovery_status().recovery_required);
        assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
        assert_eq!(
            names
                .iter()
                .filter(|name| root.path().join("base").join(name).is_file())
                .count(),
            3
        );
        assert_eq!(
            opened.manifest.logical.durable_delta_watermark,
            CommitSeq(4)
        );
        drop(owner);
        drop(opened);
        let (mut owner, opened) = EncryptedManifestFiles::reopen_with_view(
            root.path(),
            &config,
            readers,
            &device,
            &account,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        let calls = provider.calls.load(Ordering::SeqCst);
        assert_eq!(
            owner
                .reclaim_orphans(&opened.manifest)
                .unwrap()
                .removed_files,
            3
        );
        assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
        assert!(
            names
                .iter()
                .all(|name| !root.path().join("base").join(name).exists())
        );
        assert_eq!(
            opened.manifest.logical.durable_delta_watermark,
            CommitSeq(4)
        );
        drop(owner);
        drop(opened);
        assert_eq!(account.usage().used, 0);
    }
}

#[test]
fn repeated_rotation_after_zero_grace_reopen_never_reuses_a_pending_retirement_file_id() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    write_root(root.path());
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let provider = Arc::new(RotationProvider::new());
    let storage = LocalStorage::initialize_empty_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        trusted_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(0))
        .unwrap();
    for value in 1..=4 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    drop(storage);
    for epoch in 0..3 {
        let policy = if epoch % 2 == 0 {
            rotating_root()
        } else {
            crate::encrypted_manifest::root::TrustedEncryptedRoot {
                database_id: DATABASE_ID,
                security_domain: SECURITY_DOMAIN,
                active_key_id: KEY_ID,
                historical_key_ids: &[ROTATED_KEY_ID],
            }
        };
        let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
            root.path(),
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
            provider.clone(),
            policy,
        )
        .unwrap();
        storage
            .finish_encrypted_writable_replay_verified(CommitSeq(4))
            .unwrap();
        let original = storage.snapshot(CommitSeq(1)).unwrap();
        for remaining in (0..4).rev() {
            let result = storage.reencrypt_next_storage_file();
            assert!(
                result.is_ok(),
                "epoch={epoch} remaining={remaining} outcome={result:?}"
            );
            let progress = result.unwrap();
            assert!(progress.file_reencrypted);
            assert_eq!(progress.remaining_historical_files, remaining);
        }
        let id = batch(1).mutations.remove(0).resource_id;
        assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
        drop(original);
        assert!(
            storage
                .encrypted_key_dependency_snapshot()
                .unwrap()
                .retirement_ready()
        );
        let runtime = storage.lock_encrypted_runtime().unwrap();
        assert_eq!(runtime.manifest.retired.len(), 4 * (epoch + 1));
        eprintln!(
            "rotation-complete epoch={epoch} retired={}",
            runtime.manifest.retired.len()
        );
        assert!(runtime.manifest.physical.iter().all(|active| {
            runtime
                .manifest
                .retired
                .iter()
                .all(|retired| active.file_id != retired.physical.file_id)
        }));
        assert_eq!(storage.head().unwrap(), CommitSeq(4));
    }
}
