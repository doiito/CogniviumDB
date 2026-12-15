//! Ordinary deferred commits must schedule bounded, history-preserving merges.
use super::*;

fn expected(value: u8) -> Option<Vec<u8>> {
    (!matches!(value, 2 | 17 | 29)).then(|| vec![value; 8])
}

#[test]
fn automatic_compaction_bounds_sustained_encrypted_writes_and_keeps_all_history() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let root = Root::new();
    let provider = Arc::new(PausedProvider::new());
    let (storage, config) = open(root.path(), provider.clone());
    let account = storage.metadata_memory.clone();
    assert_eq!(config.freeze_rows, 1);
    assert_eq!(config.compaction_fan_in, 4);
    assert_eq!(config.range_source_hard_limit, 8);
    assert_eq!(config.l0_hard_runs, 16);
    let id = batch(1).mutations.remove(0).resource_id;
    let mut original = None;
    let mut backup = None;
    for value in 1_u8..=32 {
        let mut changes = batch(value);
        if expected(value).is_none() {
            changes.mutations[0].operation = MutationOperation::Delete;
            changes.mutations[0].payload.clear();
        }
        commit(&storage, &changes, value);
        storage.finish_encrypted_commit_maintenance().unwrap();
        if value == 3 {
            original = Some(storage.snapshot(CommitSeq(1)).unwrap());
            backup = Some(storage.capture_encrypted_backup_snapshot().unwrap());
        }
        assert!(storage.is_write_healthy());
        let state = storage.read_state().unwrap();
        assert_eq!(
            (state.head, state.file_view.manifest.durable_delta_watermark),
            (CommitSeq(u64::from(value)), CommitSeq(u64::from(value)))
        );
        assert_eq!(state.freezes_total, u64::from(value));
        assert_eq!(state.delta.len(), 0);
        if value >= 4 {
            assert!(
                state.compactions_total > 0,
                "normal encrypted writes reached the original fan-in without automatic compaction: head={:?}, runs={}, compactions={}",
                state.head,
                state.file_view.runs.len(),
                state.compactions_total
            );
        }
        assert!(state.file_view.runs.len() <= config.range_source_hard_limit);
        assert_eq!(state.last_error_code, None);
    }
    assert_eq!(
        original.as_ref().unwrap().get(&id).unwrap(),
        Some(vec![1; 8])
    );
    for value in 1_u8..=32 {
        assert_eq!(
            storage
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            expected(value),
            "original MVCC version {value}"
        );
    }
    let captured = backup.take().unwrap().authenticate().unwrap();
    assert_eq!(
        (captured.logical_head(), captured.durable_head()),
        (CommitSeq(3), CommitSeq(3))
    );
    verify_original_backup(captured);
    drop(original);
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
    assert_eq!(readonly.head().unwrap(), CommitSeq(32));
    for value in 1_u8..=32 {
        assert_eq!(
            readonly
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            expected(value)
        );
    }
    drop(readonly);
    let reopened = LocalStorage::open_existing_encrypted_writable_with_resources(
        root.path(),
        config.clone(),
        StorageResources::isolated(&config).unwrap(),
        provider,
        trusted_root(),
    )
    .unwrap();
    reopened
        .finish_encrypted_writable_replay_verified(CommitSeq(32))
        .unwrap();
    assert!(reopened.is_write_healthy());
    for value in 1_u8..=32 {
        assert_eq!(
            reopened
                .snapshot(CommitSeq(u64::from(value)))
                .unwrap()
                .get(&id)
                .unwrap(),
            expected(value)
        );
    }
}
