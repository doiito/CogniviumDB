use super::*;
use cognivium_common::Deadline;
use cognivium_storage_api::PointBatchOptions;
use std::time::Duration;

fn put(storage: &LocalStorage, seq: u64, operation: MutationOperation, bytes: usize) {
    let prepared = storage
        .prepare(&MutationBatch {
            mutations: vec![Mutation {
                resource_id: ResourceId::parse("bounded").unwrap(),
                type_url: "bounded.type".into(),
                schema_version: 1,
                operation,
                payload: if operation == MutationOperation::Put {
                    vec![7; bytes]
                } else {
                    Vec::new()
                },
            }],
        })
        .unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .unwrap();
}

#[test]
fn delta_run_base_limits_precede_winning_payload_materialization() {
    for tier in ["delta", "run", "base"] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = LocalStorageConfig::default();
        config.columnar.max_cached_row_group_bytes = 1;
        let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
        put(&storage, 1, MutationOperation::Put, 4096);
        match tier {
            "run" => {
                storage.flush_delta().unwrap();
            }
            "base" => {
                storage.checkpoint(CommitSeq(1)).unwrap();
            }
            _ => {}
        }
        let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
        let id = ResourceId::parse("bounded").unwrap();
        let before = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            snapshot
                .get_row_with_payload_limit(&id, 4095, PointBatchOptions::default())
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );
        let after = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            after.lazy_payload_materializations, before.lazy_payload_materializations,
            "{tier}"
        );
        assert_eq!(
            after.lazy_payload_read_bytes, before.lazy_payload_read_bytes,
            "{tier}"
        );
        assert_eq!(
            after.lazy_payload_materialized_bytes, before.lazy_payload_materialized_bytes,
            "{tier}"
        );
        assert_eq!(
            snapshot
                .get_rows_with_payload_limits(
                    std::slice::from_ref(&id),
                    4095,
                    usize::MAX,
                    PointBatchOptions::default(),
                )
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );
        assert_eq!(
            snapshot
                .get_rows_with_payload_limits(
                    std::slice::from_ref(&id),
                    4096,
                    1,
                    PointBatchOptions::default(),
                )
                .unwrap_err()
                .code,
            "STORAGE_LIMIT"
        );
        let bounded = storage.maintenance_snapshot().unwrap();
        assert_eq!(
            bounded.lazy_payload_materializations, before.lazy_payload_materializations,
            "{tier}"
        );
        assert_eq!(
            bounded.lazy_payload_read_bytes, before.lazy_payload_read_bytes,
            "{tier}"
        );
        assert_eq!(
            bounded.lazy_payload_materialized_bytes, before.lazy_payload_materialized_bytes,
            "{tier}"
        );
        let exact = snapshot
            .get_row_with_payload_limit(&id, 4096, PointBatchOptions::default())
            .unwrap()
            .unwrap();
        assert_eq!(exact.payload, vec![7; 4096]);
        assert_eq!(snapshot.get_row(&id).unwrap().unwrap(), exact);
    }
}

#[test]
fn bounded_points_preserve_mvcc_missing_tombstone_deadline_and_zero_limit() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    put(&storage, 1, MutationOperation::Put, 16);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    put(&storage, 2, MutationOperation::Put, 32);
    storage.flush_delta().unwrap();
    let current = storage.snapshot(CommitSeq(2)).unwrap();
    let id = ResourceId::parse("bounded").unwrap();
    assert_eq!(
        pinned
            .get_row_with_payload_limit(&id, 16, PointBatchOptions::default())
            .unwrap()
            .unwrap()
            .payload
            .len(),
        16
    );
    assert!(
        current
            .get_row_with_payload_limit(&id, 16, PointBatchOptions::default())
            .is_err()
    );
    assert!(
        current
            .get_row_with_payload_limit(
                &ResourceId::parse("missing").unwrap(),
                1,
                PointBatchOptions::default()
            )
            .unwrap()
            .is_none()
    );
    assert!(
        current
            .get_row_with_payload_limit(&id, 0, PointBatchOptions::default())
            .is_err()
    );
    assert!(
        current
            .get_row_with_payload_limit(
                &id,
                32,
                PointBatchOptions {
                    deadline: Some(Deadline::after(Duration::ZERO)),
                    observer: None
                }
            )
            .is_err()
    );
    put(&storage, 3, MutationOperation::Delete, 0);
    assert!(
        storage
            .snapshot(CommitSeq(3))
            .unwrap()
            .get_row_with_payload_limit(&id, 1, PointBatchOptions::default())
            .unwrap()
            .is_none()
    );
}
