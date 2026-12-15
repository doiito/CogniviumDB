//! Ordinary encrypted commits must advance eligible retirement in bounded batches.
use super::*;

#[test]
fn ordinary_commits_retire_unpinned_inputs_in_bounded_batches_and_preserve_live_delta() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let config = LocalStorageConfig {
        max_purge_files: 2,
        ..Default::default()
    };
    assert_eq!(config.quarantine_grace_seconds, 0);
    let resources = StorageResources::isolated(&config).unwrap();
    let account = resources.metadata_memory().clone();
    let initial = account.usage().used;
    let provider = Arc::new(PausedProvider::new());
    let storage = origins::open_shared(root.path(), &config, resources, provider.clone());
    let original_files: Vec<_> = storage
        .read_state()
        .unwrap()
        .file_view
        .manifest
        .runs
        .iter()
        .map(|run| root.path().join("base").join(&run.file.name))
        .collect();
    assert_eq!(original_files.len(), 4);
    let id = batch(1).mutations.remove(0).resource_id;
    let pinned = storage.snapshot(CommitSeq(2)).unwrap();
    let captured = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(storage.compact_delta().unwrap(), 1);
    let calls = provider.calls.load(Ordering::SeqCst);
    commit(&storage, &batch(5), 5);
    storage.finish_encrypted_commit_maintenance().unwrap();
    assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
    assert_eq!(storage.maintenance_snapshot().unwrap().retired_pending, 4);
    assert!(original_files.iter().all(|path| path.is_file()));
    assert_eq!(pinned.get(&id).unwrap(), Some(vec![2; 8]));
    drop(pinned);
    verify_original_backup(captured.authenticate().unwrap());

    for (seq, expected_debt) in [(6, 2), (7, 0)] {
        commit(&storage, &batch(seq), seq);
        storage.finish_encrypted_commit_maintenance().unwrap();
        let metrics = storage.maintenance_snapshot().unwrap();
        assert_eq!(metrics.logical_head, CommitSeq(seq.into()));
        assert_eq!(metrics.durable_delta_watermark, CommitSeq(4));
        assert_eq!(metrics.last_error_code, None);
        assert_eq!(
            metrics.retired_pending, expected_debt,
            "eligible retirement after ordinary commit {seq}"
        );
        assert!(!metrics.prepared_write_pending && !metrics.publication.recovery_required);
        assert_eq!(
            storage
                .snapshot(CommitSeq(seq.into()))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![seq; 8])
        );
    }
    assert!(original_files.iter().all(|path| !path.exists()));
    for seq in 1..=7 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(seq.into()))
                .unwrap()
                .get(&id)
                .unwrap(),
            Some(vec![seq; 8])
        );
    }
    drop(storage);
    assert_eq!(account.usage().used, initial);
    let readonly = LocalStorage::open_existing_encrypted_read_only_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    assert_eq!(readonly.head().unwrap(), CommitSeq(4));
    assert_eq!(readonly.maintenance_snapshot().unwrap().retired_pending, 0);
    assert_eq!(
        readonly.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
        Some(vec![4; 8])
    );
}
