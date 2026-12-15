//! Actual public compaction exposes paid debt while retaining only Weak leases.
use super::*;

#[test]
fn public_compaction_keeps_paid_retirement_debt_and_original_reader_backup_leases() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let initial = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider);
    let (weak, names) = {
        let state = storage.read_state().unwrap();
        (
            state
                .file_view
                .runs
                .iter()
                .map(Arc::downgrade)
                .collect::<Vec<_>>(),
            state
                .file_view
                .manifest
                .runs
                .iter()
                .map(|run| root.path().join("base").join(&run.file.name))
                .collect::<Vec<_>>(),
        )
    };
    let original = storage.snapshot(CommitSeq(1)).unwrap();
    let backup = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.retired_pending, 4);
    assert!(metrics.managed_bytes > metrics.active_bytes);
    assert!(names.iter().all(|path| path.is_file()));
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
    drop(original);
    assert!(weak.iter().all(|lease| lease.upgrade().is_some()));
    verify_original_backup(backup.authenticate().unwrap());
    assert!(weak.iter().all(|lease| lease.upgrade().is_none()));
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
    assert!(names.iter().all(|path| path.is_file()));
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    drop(weak);
    drop(storage);
    assert_eq!(account.usage().used, initial);
}

#[test]
fn retirement_fee_refuses_on_original_account_before_output_io_and_refunds_for_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        freeze_rows: 1,
        ..LocalStorageConfig::default()
    };
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(root.path(), &config, resources, provider.clone());
    let before = account.usage().used;
    let candidate_fee = {
        let state = storage.read_state().unwrap();
        crate::read_view::MetadataOwner::reserve(&state.file_view.manifest, &account)
            .unwrap()
            .bytes()
    };
    assert_eq!(account.usage().used, before);
    let pressure = account
        .reserve(account.usage().limit - before - candidate_fee - 128)
        .unwrap();
    let pressured = account.usage().used;
    let io = format!("{:?}", storage.device_io.snapshot().unwrap());
    let calls = provider.calls.load(Ordering::SeqCst);
    let names = super::guards::names(root.path());
    let error = storage.compact_delta().unwrap_err();
    assert_eq!(error.code, "STORAGE_MANIFEST_MEMORY");
    assert!(error.retryable && storage.is_write_healthy());
    assert_eq!(format!("{:?}", storage.device_io.snapshot().unwrap()), io);
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(super::guards::names(root.path()), names);
    assert_eq!(account.usage().used, pressured);
    drop(pressure);
    assert_eq!(account.usage().used, before);
    assert_eq!(storage.compact_delta().unwrap(), 1);
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
}
