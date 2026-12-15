//! Original public lifecycle must retain authenticated debt across reopen.
use super::*;

fn config() -> LocalStorageConfig {
    LocalStorageConfig {
        freeze_rows: 1,
        quarantine_grace_seconds: 3600,
        ..LocalStorageConfig::default()
    }
}

fn old_runs(root: &Path) -> Vec<String> {
    super::guards::names(root)
        .into_iter()
        .map(|name| name.into_string().unwrap())
        .filter(|name| name.starts_with("RUN-"))
        .collect()
}

#[test]
fn public_reclaim_waits_for_original_snapshot_and_fd_backup_before_nonzero_grace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = config();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider,
    );
    let names = old_runs(root.path());
    assert_eq!(names.len(), 4);
    let original = storage.snapshot(CommitSeq(1)).unwrap();
    let backup = storage
        .capture_encrypted_backup_snapshot()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let pinned = storage.reclaim_storage().unwrap();
    assert_eq!((pinned.retired_pending, pinned.leased_skipped), (4, 4));
    assert_eq!((pinned.quarantined_files, pinned.purged_files), (0, 0));
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(original.get(&id).unwrap(), Some(vec![1; 8]));
    drop(original);
    assert_eq!(storage.reclaim_storage().unwrap().leased_skipped, 4);
    assert!(
        names
            .iter()
            .all(|name| root.path().join("base").join(name).is_file())
    );
    verify_original_backup(backup);
    let unpinned = storage.reclaim_storage().unwrap();
    assert_eq!((unpinned.quarantined_files, unpinned.purged_files), (4, 0));
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
    assert_eq!(storage.head().unwrap(), CommitSeq(4));
    assert!(storage.is_write_healthy());
}

#[test]
fn readonly_and_writable_reopen_preserve_published_retirement_before_quarantine_grace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = config();
    let provider = Arc::new(PausedProvider::new());
    let storage = super::origins::open_shared(
        root.path(),
        &config,
        StorageResources::isolated(&config).unwrap(),
        provider.clone(),
    );
    let names = old_runs(root.path());
    assert_eq!(names.len(), 4);
    assert_eq!(storage.compact_delta().unwrap(), 1);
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
    assert!(
        names
            .iter()
            .all(|name| root.path().join("base").join(name).is_file())
    );
    assert!(readonly.reclaim_storage().is_err());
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
    assert_eq!(writable.maintenance_snapshot().unwrap().retired_pending, 4);
    assert!(
        names
            .iter()
            .all(|name| root.path().join("base").join(name).is_file())
    );
    let report = writable.reclaim_storage().unwrap();
    assert_eq!((report.quarantined_files, report.purged_files), (4, 0));
    assert_eq!(writable.head().unwrap(), CommitSeq(4));
}
