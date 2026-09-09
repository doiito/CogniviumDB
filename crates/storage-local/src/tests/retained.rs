use super::*;

#[test]
fn old_readers_share_one_budget_across_freeze_checkpoint_and_history_migration() {
    for operation in 0..3 {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig {
            memtable_retained_hard_bytes: 2500,
            ..Default::default()
        };
        let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
        let id = ResourceId::parse("pinned").unwrap();
        publish(
            &storage,
            1,
            &id,
            "test",
            MutationOperation::Put,
            &vec![1; 1500],
        );
        let pinned = storage.snapshot(CommitSeq(1)).unwrap();
        let before = storage
            .maintenance_snapshot()
            .unwrap()
            .memtable_retained_bytes;
        let pool = storage.delta_budget.clone();
        match operation {
            0 => {
                storage.flush_delta().unwrap();
            }
            1 => {
                storage.checkpoint(CommitSeq(1)).unwrap();
            }
            _ => {
                storage.augment_history(CommitSeq(1), []).unwrap();
            }
        }
        let metrics = storage.maintenance_snapshot().unwrap();
        assert_eq!(metrics.memtable_rows, 0);
        assert_eq!(metrics.memtable_retained_bytes, before);
        assert_eq!(metrics.memtable_retained_limit_bytes, 2500);
        let batch = MutationBatch {
            mutations: vec![Mutation {
                resource_id: id.clone(),
                type_url: "test".into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![2; 1500],
            }],
        };
        let write = || storage.prepare(&batch).unwrap();
        let receipt = || CommitReceipt {
            commit_seq: CommitSeq(2),
            durable_lsn: 2,
        };
        let error = storage.publish(write(), receipt()).unwrap_err();
        assert_eq!(error.code, "STORAGE_BACKPRESSURE");
        assert_eq!(storage.head().unwrap(), CommitSeq(1));
        assert_eq!(pinned.get(&id).unwrap(), Some(vec![1; 1500]));
        drop(pinned);
        assert_eq!(pool.usage().used, 0);
        storage.publish(write(), receipt()).unwrap();
        let pinned = storage.snapshot(CommitSeq(2)).unwrap();
        storage.checkpoint(CommitSeq(2)).unwrap();
        assert!(pool.usage().used > 0);
        drop(storage);
        assert_eq!(pinned.get(&id).unwrap(), Some(vec![2; 1500]));
        drop(pinned);
        assert_eq!(pool.usage().used, 0);
        let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
        assert_eq!(
            reopened.snapshot(CommitSeq(1)).unwrap().get(&id).unwrap(),
            Some(vec![1; 1500])
        );
        assert_eq!(
            reopened.snapshot(CommitSeq(2)).unwrap().get(&id).unwrap(),
            Some(vec![2; 1500])
        );
    }
}

#[test]
fn local_snapshot_capture_does_not_allocate_retained_rows() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let id = ResourceId::parse("hot").unwrap();
    for seq in 1..=30 {
        publish(
            &storage,
            seq,
            &id,
            "test",
            MutationOperation::Put,
            &vec![seq as u8; 4096],
        );
    }
    let before = storage.delta_budget.usage();
    let readers: Vec<_> = (1..=30)
        .map(|seq| storage.snapshot(CommitSeq(seq)).unwrap())
        .collect();
    assert_eq!(storage.delta_budget.usage(), before);
    std::thread::scope(|scope| {
        for (index, reader) in readers.iter().enumerate() {
            let id = &id;
            scope.spawn(move || {
                assert_eq!(reader.get(id).unwrap(), Some(vec![(index + 1) as u8; 4096]))
            });
        }
        publish(&storage, 31, &id, "test", MutationOperation::Delete, b"");
        storage.checkpoint(CommitSeq(15)).unwrap();
    });
    assert_eq!(
        storage.snapshot(CommitSeq(31)).unwrap().get(&id).unwrap(),
        None
    );
    for (index, reader) in readers.iter().enumerate() {
        assert_eq!(
            reader.get(&id).unwrap(),
            Some(vec![(index + 1) as u8; 4096])
        );
    }
}
