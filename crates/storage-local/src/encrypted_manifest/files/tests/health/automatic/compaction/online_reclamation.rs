//! Real public lifecycle, original caps, durable grace and original fee refusal.
use super::*;

#[test]
fn public_zero_grace_purges_in_original_batches_and_confirms_all_receipts() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        max_purge_files: 2,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let baseline = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let first = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            first.quarantined_files,
            first.purged_files,
            first.retired_pending
        ),
        (4, 2, 2)
    );
    let second = storage.reclaim_storage().unwrap();
    assert_eq!(
        (
            second.quarantined_files,
            second.purged_files,
            second.retired_pending
        ),
        (0, 2, 0)
    );
    assert!(
        storage
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .is_empty()
    );
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    assert_eq!(
        storage.reclaim_storage().unwrap(),
        crate::StorageReclaimReport::default()
    );
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(
        storage.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
        Some(vec![4; 8])
    );
    assert!(storage.is_write_healthy());
    drop(storage);
    assert_eq!(account.usage().used, baseline);
}

#[test]
fn public_quarantine_grace_survives_readonly_and_writable_authenticated_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    storage.compact_delta().unwrap();
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
    let phases = storage
        .lock_encrypted_runtime()
        .unwrap()
        .manifest
        .retired
        .iter()
        .map(|record| record.phase.clone())
        .collect::<Vec<_>>();
    assert!(phases.iter().all(|phase| matches!(phase, crate::encrypted_manifest::retired::RetirementPhase::Quarantined { started_unix_millis } if *started_unix_millis > 0)));
    let names = super::guards::names(root.path());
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
    assert_eq!(
        writable
            .lock_encrypted_runtime()
            .unwrap()
            .manifest
            .retired
            .iter()
            .map(|record| record.phase.clone())
            .collect::<Vec<_>>(),
        phases
    );
    assert_eq!(super::guards::names(root.path()), names);
    assert_eq!(writable.head().unwrap(), CommitSeq(4));
}

#[test]
fn public_reclaim_original_account_refusal_has_zero_io_zero_provider_and_can_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..Default::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider.clone());
    storage.compact_delta().unwrap();
    let before = account.usage().used;
    let pressure = account.reserve(account.usage().limit - before - 1).unwrap();
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    let names = super::guards::names(root.path());
    let error = storage.reclaim_storage().unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(super::guards::names(root.path()), names);
    drop(pressure);
    assert_eq!(account.usage().used, before);
    assert_eq!(storage.reclaim_storage().unwrap().quarantined_files, 4);
}

#[test]
fn public_reclaim_unknown_reserved_name_never_grants_delete_authority() {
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
        provider,
    );
    storage.compact_delta().unwrap();
    let unknown = root
        .path()
        .join("base/.retired-00000000000000000999-RUN-00000000000000000998-0000.cvdelta.enc");
    fs::write(&unknown, b"preserve unknown evidence").unwrap();
    let names = super::guards::names(root.path());
    assert_eq!(
        storage.reclaim_storage().unwrap_err().code,
        "STORAGE_CORRUPT"
    );
    assert_eq!(fs::read(&unknown).unwrap(), b"preserve unknown evidence");
    assert_eq!(super::guards::names(root.path()), names);
}
