use super::*;

#[test]
fn retained_snapshot_keeps_original_view_metadata_charge_until_its_last_owner_drop() {
    let root = FailureRoot::new();
    let (storage, memory) = live(root.path(), Arc::new(TestProvider::new()));
    put(&storage, 1, b"retained-metadata");
    storage.flush_delta().unwrap();
    let view_fee = storage
        .read_state()
        .unwrap()
        .file_view
        .metadata_owner
        .as_ref()
        .unwrap()
        .bytes();
    let baseline = memory.usage().used;
    let cap = storage.capture_encrypted_backup_snapshot().unwrap();
    let cap_fee = memory.usage().used - baseline;
    put(&storage, 2, b"advanced-metadata");
    storage.flush_delta().unwrap();
    let both = memory.usage().used;
    drop(cap);
    assert_eq!(
        both - memory.usage().used,
        cap_fee + view_fee + crate::encrypted_manifest::files::resident_control::charge_bytes()
    );
}

#[test]
fn captured_base_and_control_keep_historical_keys_until_copy_restore_and_last_cap_drop() {
    let root = FailureRoot::new();
    let output = FailureRoot::new();
    write_root(root.path());
    let config = LocalStorageConfig::default();
    let provider = Arc::new(RotationProvider::new());
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let (mut owner, empty) = EncryptedManifestFiles::initialize(
        root.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    publish_single_encrypted_base(
        &mut owner,
        &empty,
        &ResourceId::parse("storage-snapshot-row").unwrap(),
        b"old-base-key",
    );
    drop(owner);
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    let cap = storage.capture_encrypted_backup_snapshot().unwrap();
    let progress = storage.reencrypt_next_storage_file().unwrap();
    assert_eq!(progress.remaining_historical_files, 0);
    assert!(!progress.retirement_ready);
    let report = storage.encrypted_key_dependency_snapshot().unwrap();
    assert_eq!(report.historical_files, 0);
    assert!(!report.control_uses_historical_key);
    assert!(report.historical_version_owners >= 2);
    assert!(!report.retirement_ready());
    let snapshot = cap.authenticate().unwrap();
    assert!(
        matches!(snapshot.files().nth(2).unwrap().name(),crate::EncryptedStorageBackupName::Immutable(name) if name.starts_with("BASE-"))
    );
    copy(&snapshot, root.path(), output.path()).unwrap();
    let restored = LocalStorage::open_existing_encrypted_writable_with_resources(
        output.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
        rotating_root(),
    )
    .unwrap();
    restored
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert_eq!(
        restored
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&ResourceId::parse("storage-snapshot-row").unwrap())
            .unwrap(),
        Some(b"old-base-key".to_vec())
    );
    drop(restored);
    drop(snapshot);
    assert!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    drop(storage);
    provider.deny_old.store(true, Ordering::SeqCst);
    let current = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        retired_root(),
    )
    .unwrap();
    current
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    assert_eq!(
        current
            .snapshot(CommitSeq(1))
            .unwrap()
            .get(&ResourceId::parse("storage-snapshot-row").unwrap())
            .unwrap(),
        Some(b"old-base-key".to_vec())
    );
}

#[test]
fn owned_cursor_keeps_old_physical_key_owner_after_snapshot_drop_and_reencryption() {
    use cognivium_common::{ResourceBudget, SharedResourceBudget};
    let root = FailureRoot::new();
    let provider = Arc::new(RotationProvider::new());
    let (old, _) = live(root.path(), provider.clone());
    put(&old, 1, b"cursor-old-key");
    old.flush_delta().unwrap();
    drop(old);
    let config = LocalStorageConfig::default();
    let resources = StorageResources::isolated(&config).unwrap();
    let memory = resources.metadata_memory().clone();
    let storage = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config,
        resources,
        provider,
        rotating_root(),
    )
    .unwrap();
    storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let request = cognivium_storage_api::GovernedIdRangeRequest {
        lower_inclusive: ResourceId::parse("s").unwrap(),
        upper_exclusive: ResourceId::parse("t").unwrap(),
        after: None,
        max_rows: 1,
        max_scanned_ids: 1,
        max_materialized_bytes: 4096,
        max_row_payload_bytes: None,
        work: SharedResourceBudget::new(
            ResourceBudget::new(100, 65536, Deadline::unbounded()),
            &memory,
        )
        .unwrap(),
        memory,
        observer: None,
    };
    let mut cursor = snapshot.open_governed_id_range(&request).unwrap();
    drop(snapshot);
    let progress = storage.reencrypt_next_storage_file().unwrap();
    assert!(!progress.retirement_ready);
    assert!(
        !storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    let page = cursor.next_page().unwrap().unwrap();
    assert_eq!(page.rows()[0].payload, b"cursor-old-key");
    // This one-row page fully materializes the final source. The cursor's
    // existing EOF path promptly releases its original physical owner.
    assert!(cursor.next_page().unwrap().is_none());
    assert_eq!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .historical_version_owners,
        0
    );
    assert!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
    drop(page);
    drop(cursor);
    drop(request);
    assert!(
        storage
            .encrypted_key_dependency_snapshot()
            .unwrap()
            .retirement_ready()
    );
}

#[test]
fn original_expired_scope_refuses_capture_before_memory_and_namespace_or_provider() {
    let root = FailureRoot::new();
    let provider = Arc::new(TestProvider::new());
    let (storage, memory) = live(root.path(), provider.clone());
    let before = provider.decrypted.load(Ordering::SeqCst);
    let endpoint = Deadline::after(Duration::from_secs(1));
    let scope = storage
        .device_io
        .observe_scoped_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1048576,
                maximum_metadata_operations: 1,
            },
            endpoint,
        )
        .unwrap();
    std::thread::sleep(endpoint.remaining());
    while endpoint.check().is_ok() {
        std::thread::yield_now();
    }
    let usage = memory.usage().used;
    let pressure = memory.reserve(memory.usage().limit - usage - 1).unwrap();
    let error = scope
        .run(|| storage.capture_encrypted_backup_snapshot())
        .err()
        .unwrap();
    assert_eq!(error.code, "IO_OPERATION_DEADLINE");
    assert_eq!(provider.decrypted.load(Ordering::SeqCst), before);
    assert_eq!(scope.receipt().unwrap().completed_data_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    drop(pressure);
}
