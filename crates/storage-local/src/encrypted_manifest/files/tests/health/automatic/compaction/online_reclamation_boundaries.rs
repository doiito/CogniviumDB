//! Original active FD identity, directory byte peaks and bounded purge debt.
use super::*;

#[test]
fn replaced_active_ciphertext_same_length_refuses_before_control_despite_original_fd() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let retained = storage.snapshot(CommitSeq(4)).unwrap();
    let source = root.path().join("base").join(
        &storage.read_state().unwrap().file_view.manifest.runs[0]
            .file
            .name,
    );
    let original = root
        .path()
        .join("base/RUN-00000000000000000100-9999.cvdelta.enc");
    let original_bytes = fs::read(&source).unwrap();
    let mut replacement = original_bytes.clone();
    let last = replacement.last_mut().unwrap();
    *last ^= 1;
    fs::rename(&source, &original).unwrap();
    fs::write(&source, &replacement).unwrap();
    assert_eq!(
        fs::metadata(&source).unwrap().len(),
        original_bytes.len() as u64
    );
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(retained.get(&id).unwrap(), Some(vec![4; 8]));
    let names = super::guards::names(root.path());
    let calls = provider.calls.load(Ordering::SeqCst);
    storage
        .publication_hooks
        .controller
        .arm(
            StorageFaultPoint::EncryptedReclaimSlotFileSynced,
            1,
            FaultAction::Error,
        )
        .unwrap();
    let error = storage.reclaim_storage().unwrap_err();
    eprintln!(
        "reclaim-replaced-active code={} output_reached={} provider_calls={} same_length=true original_fd_read=true",
        error.code,
        storage.publication_hooks.controller.was_triggered(),
        provider.calls.load(Ordering::SeqCst) - calls,
    );
    assert_eq!(error.code, "STORAGE_CORRUPT");
    assert!(!storage.is_write_healthy());
    assert!(!storage.publication_hooks.controller.was_triggered());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(super::guards::names(root.path()), names);
    assert_eq!(fs::read(&original).unwrap(), original_bytes);
    assert_eq!(fs::read(&source).unwrap(), replacement);
    assert_eq!(retained.get(&id).unwrap(), Some(vec![4; 8]));
}

#[test]
fn full_directory_byte_cap_refuses_before_control_output_and_remains_retryable() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        columnar: cognivium_storage_columnar::ColumnarLimits {
            max_segment_bytes: 1024 * 1024,
            max_cached_row_group_bytes: 1024 * 1024,
            max_row_group_bytes: 1024 * 1024,
            ..Default::default()
        },
        max_base_segment_bytes: 1024 * 1024,
        base_segment_target_bytes: 256 * 1024,
        max_manifest_bytes: 64 * 1024,
        max_storage_directory_bytes: 2 * 1024 * 1024,
        max_purge_bytes: 2 * 1024 * 1024,
        ..Default::default()
    };
    config.validate().unwrap();
    let provider = Arc::new(PausedProvider::new());
    let mut storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let used = fs::read_dir(root.path().join("base"))
        .unwrap()
        .map(|entry| entry.unwrap().metadata().unwrap().len())
        .sum::<u64>();
    let filler = root
        .path()
        .join("base/RUN-00000000000000000100-9999.cvdelta.enc");
    fs::File::create(&filler)
        .unwrap()
        .set_len(
            config
                .max_storage_directory_bytes
                .checked_sub(used)
                .unwrap(),
        )
        .unwrap();
    let names = super::guards::names(root.path());
    let calls = provider.calls.load(Ordering::SeqCst);
    storage
        .publication_hooks
        .controller
        .arm(
            StorageFaultPoint::EncryptedReclaimSlotFileSynced,
            1,
            FaultAction::Error,
        )
        .unwrap();
    let error = storage.reclaim_storage().unwrap_err();
    eprintln!(
        "reclaim-full-byte-cap code={} output_reached={} provider_calls={} cap={}",
        error.code,
        storage.publication_hooks.controller.was_triggered(),
        provider.calls.load(Ordering::SeqCst) - calls,
        config.max_storage_directory_bytes,
    );
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable && storage.is_write_healthy());
    assert!(!storage.publication_hooks.controller.was_triggered());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(super::guards::names(root.path()), names);
    Arc::get_mut(&mut storage)
        .unwrap()
        .publication_hooks
        .controller = Default::default();
    fs::remove_file(&filler).unwrap();
    assert_eq!(storage.reclaim_storage().unwrap().retired_pending, 0);
    assert!(storage.is_write_healthy());
}

#[test]
fn undersized_purge_byte_cap_never_deletes_and_reopen_preserves_authenticated_debt() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        max_purge_bytes: 1,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let first = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            first.quarantined_files,
            first.purged_files,
            first.retired_pending
        ),
        (4, 0, 4)
    );
    assert_eq!(first.purged_bytes, 0);
    let generation = storage.read_state().unwrap().file_view.manifest.generation;
    let names = super::guards::names(root.path());
    let calls = provider.calls.load(Ordering::SeqCst);
    let retry = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            retry.quarantined_files,
            retry.purged_files,
            retry.retired_pending
        ),
        (0, 0, 4)
    );
    assert_eq!(retry.purged_bytes, 0);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(
        storage.read_state().unwrap().file_view.manifest.generation,
        generation
    );
    assert_eq!(super::guards::names(root.path()), names);
    assert!(storage.is_write_healthy());
    drop(storage);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 4);
    assert_eq!(super::guards::names(root.path()), names);
    drop(readonly);
    let writable = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    writable
        .finish_encrypted_writable_replay_verified(CommitSeq(4))
        .unwrap();
    let report = writable.reclaim_storage().unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (0, 0, 4)
    );
    assert_eq!(report.purged_bytes, 0);
    assert_eq!(super::guards::names(root.path()), names);
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(
        writable.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
        Some(vec![4; 8])
    );
    assert!(writable.is_write_healthy());
}
