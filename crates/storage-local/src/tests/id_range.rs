use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_storage_api::{IdRangePage, IdRangePageRequest, Mutation, MutationBatch};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow};

use super::*;

fn publish_range_rows(
    storage: &LocalStorage,
    seq: u64,
    rows: &[(&str, MutationOperation, u8, usize)],
) {
    let batch = MutationBatch {
        mutations: rows
            .iter()
            .map(|(id, operation, marker, bytes)| Mutation {
                resource_id: ResourceId::parse(*id).unwrap(),
                type_url: "range.type".into(),
                schema_version: 1,
                operation: *operation,
                payload: if *operation == MutationOperation::Put {
                    vec![*marker; *bytes]
                } else {
                    Vec::new()
                },
            })
            .collect(),
    };
    let prepared = storage.prepare(&batch).unwrap();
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

fn request(
    lower: &str,
    upper: &str,
    after: Option<&str>,
    max_rows: usize,
    max_bytes: usize,
) -> IdRangePageRequest {
    IdRangePageRequest {
        lower_inclusive: ResourceId::parse(lower).unwrap(),
        upper_exclusive: ResourceId::parse(upper).unwrap(),
        after: after.map(|value| ResourceId::parse(value).unwrap()),
        max_rows,
        max_materialized_bytes: max_bytes,
        deadline: None,
        observer: None,
    }
}

fn ids(page: &IdRangePage) -> Vec<(&str, u64, u8)> {
    page.rows
        .iter()
        .map(|row| {
            (
                row.resource_id.as_str(),
                row.commit_seq.0,
                row.payload.first().copied().unwrap(),
            )
        })
        .collect()
}

#[test]
fn range_pages_merge_base_runs_delta_and_preserve_old_snapshots() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        max_range_page_rows: 2,
        max_range_page_materialized_bytes: 1_000_000,
        compaction_fan_in: 8,
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    publish_range_rows(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 1, 64),
            ("b", MutationOperation::Put, 1, 64),
            ("c", MutationOperation::Put, 1, 64),
            ("d", MutationOperation::Put, 1, 64),
        ],
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let old = storage.snapshot(CommitSeq(1)).unwrap();

    publish_range_rows(
        &storage,
        2,
        &[
            ("b", MutationOperation::Put, 2, 65),
            ("d", MutationOperation::Delete, 0, 0),
        ],
    );
    storage.flush_delta().unwrap();
    publish_range_rows(
        &storage,
        3,
        &[
            ("c", MutationOperation::Delete, 0, 0),
            ("e", MutationOperation::Put, 3, 66),
            ("f", MutationOperation::Put, 3, 67),
        ],
    );

    let current = storage.snapshot(CommitSeq(3)).unwrap();
    let first = current
        .scan_id_range_page(&request("b", "g", None, 2, 1_000_000))
        .unwrap();
    assert_eq!(ids(&first), vec![("b", 2, 2), ("e", 3, 3)]);
    assert!(first.read.operation.source_calls > 0);
    assert!(first.read.operation.source_completed_bytes > 0);
    assert!(first.read.operation.backend.unwrap().backend_calls > 0);
    assert_eq!(first.read.work.payload_materializations, 1);
    assert!(first.read.work.payload_read_extents > 0);
    assert!(first.read.work.codec.encoded_crc_calls > 0);
    assert_eq!(first.next_after.as_ref().unwrap().as_str(), "e");
    let second = current
        .scan_id_range_page(&request("b", "g", Some("e"), 2, 1_000_000))
        .unwrap();
    assert_eq!(ids(&second), vec![("f", 3, 3)]);
    assert!(second.next_after.is_none());

    let old_first = old
        .scan_id_range_page(&request("b", "g", None, 2, 1_000_000))
        .unwrap();
    assert_eq!(ids(&old_first), vec![("b", 1, 1), ("c", 1, 1)]);
    let old_second = old
        .scan_id_range_page(&request("b", "g", Some("c"), 2, 1_000_000))
        .unwrap();
    assert_eq!(ids(&old_second), vec![("d", 1, 1)]);
}

#[test]
fn range_page_limits_deadline_and_cursor_fail_without_partial_success() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        max_range_page_rows: 2,
        max_range_page_materialized_bytes: 4_096,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    publish_range_rows(&storage, 1, &[("bounded", MutationOperation::Put, 7, 64)]);
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();

    for invalid in [
        request("a", "a", None, 1, 1_000),
        request("b", "z", Some("a"), 1, 1_000),
        request("a", "z", Some("z"), 1, 1_000),
        request("a", "z", None, 0, 1_000),
        request("a", "z", None, 3, 1_000),
        request("a", "z", None, 1, 0),
        request("a", "z", None, 1, 4_097),
    ] {
        assert_eq!(
            snapshot.scan_id_range_page(&invalid).unwrap_err().code,
            "INVALID_RANGE_PAGE"
        );
    }

    let estimated = std::mem::size_of::<PhysicalRow>() + "bounded".len() + "range.type".len() + 64;
    assert_eq!(
        snapshot
            .scan_id_range_page(&request("bounded", "c", None, 1, estimated - 1))
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
    let mut expired = request("bounded", "c", None, 1, 4_096);
    expired.deadline = Some(Deadline::after(Duration::ZERO));
    assert_eq!(
        snapshot.scan_id_range_page(&expired).unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(
        ids(&snapshot
            .scan_id_range_page(&request("bounded", "c", None, 1, estimated))
            .unwrap()),
        vec![("bounded", 1, 7)]
    );
    let resident = snapshot
        .scan_id_range_page(&request("bounded", "c", None, 1, estimated))
        .unwrap();
    assert_eq!(resident.read.operation.source_calls, 0);
    assert_eq!(resident.read.operation.backend.unwrap().bytes, 0);
    assert_eq!(resident.read.work.payload_materializations, 0);
}
