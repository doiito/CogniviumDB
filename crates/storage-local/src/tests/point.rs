use super::*;
use cognivium_storage_columnar::{ColumnarLimits, PayloadCompression};

#[test]
fn file_point_history_survives_freeze_checkpoint_pins_and_reopen() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let directory = tempfile::tempdir().unwrap();
        let config = LocalStorageConfig {
            compaction_fan_in: 8,
            columnar: ColumnarLimits {
                row_group_rows: 2,
                max_cached_row_group_bytes: 1,
                payload_compression: compression,
                ..Default::default()
            },
            ..Default::default()
        };
        let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
        let id = ResourceId::parse("file-point-history").unwrap();
        let a = vec![1; 4097];
        let b = vec![2; 4097];
        let c = vec![4; 4097];
        publish(&storage, 1, &id, "type-a", MutationOperation::Put, &a);
        storage.checkpoint(CommitSeq(1)).unwrap();
        publish(&storage, 2, &id, "type-b", MutationOperation::Put, &b);
        storage.flush_delta().unwrap();
        publish(&storage, 3, &id, "type-b", MutationOperation::Delete, &[]);
        storage.flush_delta().unwrap();
        let before = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            storage.snapshot(CommitSeq(3)).unwrap().get(&id).unwrap(),
            None
        );
        let deleted = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            before.lazy_payload_read_bytes,
            deleted.lazy_payload_read_bytes
        );
        assert!(deleted.lazy_metadata_read_calls > before.lazy_metadata_read_calls);
        publish(&storage, 4, &id, "type-a", MutationOperation::Put, &c);
        assert_eq!(
            storage.snapshot(CommitSeq(4)).unwrap().get(&id).unwrap(),
            Some(c.clone())
        );
        let memory = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            deleted.lazy_payload_read_bytes,
            memory.lazy_payload_read_bytes
        );
        storage.flush_delta().unwrap();
        let pinned = storage.snapshot(CommitSeq(2)).unwrap();
        assert_eq!(pinned.get(&id).unwrap(), Some(b.clone()));
        storage.checkpoint(CommitSeq(4)).unwrap();
        storage.reclaim_storage().unwrap();
        assert_eq!(pinned.get(&id).unwrap(), Some(b.clone()));
        drop(pinned);
        drop(storage);
        let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
        for (seq, expected) in [
            (0, None),
            (1, Some(a)),
            (2, Some(b)),
            (3, None),
            (4, Some(c)),
        ] {
            assert_eq!(
                reopened.snapshot(CommitSeq(seq)).unwrap().get(&id).unwrap(),
                expected
            );
        }
    }
}
