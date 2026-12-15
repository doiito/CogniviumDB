//! Real automatic progress from a legal preexisting hard-source inventory.
use super::*;

#[test]
fn automatic_compaction_coalesces_legacy_eight_sources_then_freezes_ninth_original_commit() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    assert_eq!(config.range_source_hard_limit, 8);
    let account = storage.metadata_memory.clone();
    for value in 1..=8 {
        publish(&storage, value);
        assert!(storage.flush_delta().unwrap());
    }
    assert_eq!(
        storage.read_state().unwrap().file_view.range_sources.peak,
        8
    );
    assert_eq!(storage.read_state().unwrap().compactions_total, 0);
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    let backup = storage.capture_encrypted_backup_snapshot().unwrap();
    publish(&storage, 9);
    storage.finish_encrypted_commit_maintenance().unwrap();
    {
        let state = storage.read_state().unwrap();
        assert_eq!(
            (state.head, state.file_view.manifest.durable_delta_watermark),
            (CommitSeq(9), CommitSeq(9))
        );
        assert_eq!(state.freezes_total, 9);
        assert_eq!(state.delta.len(), 0);
        assert!((1..=2).contains(&state.compactions_total));
        assert!(state.file_view.range_sources.peak <= config.range_source_hard_limit);
        assert_eq!(state.last_error_code, None);
    }
    assert!(storage.is_write_healthy());
    let id = batch(1).mutations.remove(0).resource_id;
    assert_eq!(old.get(&id).unwrap(), Some(vec![1; 8]));
    for value in 1..=9 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
    let backup = backup.authenticate().unwrap();
    assert_eq!(
        (backup.logical_head(), backup.durable_head()),
        (CommitSeq(8), CommitSeq(8))
    );
    verify_original_backup(backup);
    drop(old);
    drop(storage);
    assert_eq!(account.usage().used, 0);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.head().unwrap(), CommitSeq(9));
    for value in 1..=9 {
        assert_eq!(
            readonly
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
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
        .finish_encrypted_writable_replay_verified(CommitSeq(9))
        .unwrap();
    assert!(writable.is_write_healthy());
    for value in 1..=9 {
        assert_eq!(
            writable
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![value; 8])
        );
    }
}
