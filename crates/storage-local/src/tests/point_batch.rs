use std::time::Duration;

use cognivium_common::Deadline;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_storage_api::{Mutation, MutationBatch, PointBatchOptions, SnapshotRow};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow};

use super::*;

fn publish_rows(storage: &LocalStorage, seq: u64, rows: &[(&str, MutationOperation, usize)]) {
    let batch = MutationBatch {
        mutations: rows
            .iter()
            .map(|(id, operation, bytes)| Mutation {
                resource_id: ResourceId::parse(*id).unwrap(),
                type_url: "batch.type".into(),
                schema_version: 1,
                operation: *operation,
                payload: if *operation == MutationOperation::Put {
                    vec![id.as_bytes()[0]; *bytes]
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

fn payloads(rows: &[Option<cognivium_storage_api::SnapshotRow>]) -> Vec<Option<Vec<u8>>> {
    rows.iter()
        .map(|row| row.as_ref().map(|row| row.payload.clone()))
        .collect()
}

#[test]
fn point_batch_preserves_order_duplicates_mvcc_tombstones_and_old_views() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        compaction_fan_in: 8,
        columnar: ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish_rows(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 4_096),
            ("b", MutationOperation::Put, 4_096),
        ],
    );
    storage.checkpoint(CommitSeq(1)).unwrap();
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    publish_rows(&storage, 2, &[("a", MutationOperation::Put, 4_097)]);
    storage.flush_delta().unwrap();
    publish_rows(&storage, 3, &[("c", MutationOperation::Put, 4_098)]);
    storage.flush_delta().unwrap();
    publish_rows(&storage, 4, &[("b", MutationOperation::Delete, 0)]);

    let ids = ["c", "a", "missing", "b", "a"].map(|id| ResourceId::parse(id).unwrap());
    let rows = storage
        .snapshot(CommitSeq(4))
        .unwrap()
        .get_rows(&ids)
        .unwrap();
    assert_eq!(
        payloads(&rows),
        vec![
            Some(vec![b'c'; 4_098]),
            Some(vec![b'a'; 4_097]),
            None,
            None,
            Some(vec![b'a'; 4_097]),
        ]
    );
    assert_eq!(
        payloads(
            &pinned
                .get_rows(&[
                    ResourceId::parse("b").unwrap(),
                    ResourceId::parse("a").unwrap(),
                ])
                .unwrap()
        ),
        vec![Some(vec![b'b'; 4_096]), Some(vec![b'a'; 4_096])]
    );
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.point_batch_requests_total, 2);
    assert_eq!(metrics.point_batch_input_ids_total, 7);
    assert_eq!(metrics.point_batch_unique_ids_total, 6);
    assert_eq!(metrics.point_batch_deduplicated_ids_total, 1);
    assert_eq!(metrics.point_gets_total, 7);
    assert!(metrics.point_delta_hits_total >= 1);
    assert!(metrics.point_batch_result_materialized_bytes_total > 20_000);

    storage.flush_delta().unwrap();
    drop(pinned);
    drop(storage);
    let reopened = LocalStorage::open_with_config(directory.path(), config).unwrap();
    assert_eq!(
        payloads(
            &reopened
                .snapshot(CommitSeq(4))
                .unwrap()
                .get_rows(&ids)
                .unwrap()
        ),
        payloads(&rows)
    );
}

#[test]
fn point_batch_reads_one_group_metadata_and_one_payload_extent() {
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        columnar: ColumnarLimits {
            row_group_rows: 64,
            max_cached_row_group_bytes: 1,
            payload_page_bytes: 32 * 1024,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    let input = (0..8)
        .map(|index| (format!("dense-{index:02}"), MutationOperation::Put, 4_096))
        .collect::<Vec<_>>();
    let borrowed = input
        .iter()
        .map(|(id, operation, bytes)| (id.as_str(), *operation, *bytes))
        .collect::<Vec<_>>();
    publish_rows(&storage, 1, &borrowed);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let before = storage.maintenance_snapshot().unwrap();
    let ids = input
        .iter()
        .map(|(id, _, _)| ResourceId::parse(id).unwrap())
        .collect::<Vec<_>>();
    let observer = ReadOperationObserver::new();
    let rows = storage
        .snapshot(CommitSeq(1))
        .unwrap()
        .get_rows_with_options(
            &ids,
            PointBatchOptions {
                deadline: None,
                observer: Some(observer.clone()),
            },
        )
        .unwrap();
    assert!(rows.iter().all(Option::is_some));
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        after.lazy_metadata_read_calls - before.lazy_metadata_read_calls,
        1
    );
    assert_eq!(
        after.lazy_payload_read_extents - before.lazy_payload_read_extents,
        1
    );
    assert_eq!(
        after.lazy_payload_read_pages - before.lazy_payload_read_pages,
        1
    );
    assert_eq!(
        after.lazy_point_batch_calls - before.lazy_point_batch_calls,
        1
    );
    assert_eq!(after.lazy_point_batch_ids - before.lazy_point_batch_ids, 8);
    assert_eq!(
        after.lazy_point_batch_groups - before.lazy_point_batch_groups,
        1
    );
    let receipt = observer.receipt();
    assert_eq!(receipt.source_calls, 2);
    assert!(receipt.source_completed_bytes > 8 * 4_096);
    assert_eq!(
        receipt.backend.unwrap().bytes,
        receipt.source_completed_bytes
    );
}

#[test]
fn point_batch_rows_bytes_and_deadline_fail_before_partial_results() {
    let row_bytes = std::mem::size_of::<PhysicalRow>() + "bounded".len() + "batch.type".len() + 32;
    let exact_bytes = row_bytes * 2
        + std::mem::size_of::<Option<SnapshotRow>>()
        + std::mem::size_of::<Option<PhysicalRow>>();
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        max_point_batch_rows: 2,
        max_point_batch_materialized_bytes: exact_bytes,
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    publish_rows(&storage, 1, &[("bounded", MutationOperation::Put, 32)]);
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let id = ResourceId::parse("bounded").unwrap();
    assert_eq!(
        snapshot
            .get_rows(&[id.clone(), id.clone(), id.clone()])
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
    assert_eq!(
        snapshot.get_rows(std::slice::from_ref(&id)).unwrap()[0]
            .as_ref()
            .unwrap()
            .payload,
        vec![b'b'; 32]
    );
    assert_eq!(
        snapshot
            .get_rows_with_options(
                std::slice::from_ref(&id),
                PointBatchOptions {
                    deadline: Some(Deadline::after(Duration::ZERO)),
                    observer: None,
                },
            )
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    let metrics = storage.maintenance_snapshot().unwrap();
    assert_eq!(metrics.point_batch_rejections_total, 2);

    let tight_directory = tempfile::tempdir().unwrap();
    let tight = LocalStorage::open_with_config(
        tight_directory.path(),
        LocalStorageConfig {
            max_point_batch_rows: 2,
            max_point_batch_materialized_bytes: exact_bytes - 1,
            ..Default::default()
        },
    )
    .unwrap();
    publish_rows(&tight, 1, &[("bounded", MutationOperation::Put, 32)]);
    assert_eq!(
        tight
            .snapshot(CommitSeq(1))
            .unwrap()
            .get_rows(std::slice::from_ref(&id))
            .unwrap_err()
            .code,
        "STORAGE_LIMIT"
    );
    assert_eq!(
        tight
            .maintenance_snapshot()
            .unwrap()
            .point_batch_rejections_total,
        1
    );
}

#[test]
fn mixed_multiplicities_return_independent_rows_per_input() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    let ids = (b'a'..=b'x')
        .map(|c| ResourceId::parse(format!("{}-key", char::from(c))).unwrap())
        .collect::<Vec<_>>();
    let mut input = ids
        .iter()
        .map(|id| (id.as_str(), MutationOperation::Put, 4_096))
        .collect::<Vec<_>>();
    input.push(("empty", MutationOperation::Put, 0));
    publish_rows(&storage, 1, &input);
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let missing = ResourceId::parse("missing").unwrap();
    let empty = ResourceId::parse("empty").unwrap();
    let unique = ids.iter().rev().cloned().collect::<Vec<_>>();
    let mut mixed = unique.clone();
    mixed.extend([missing.clone(), empty.clone()]);
    mixed.extend(ids.iter().step_by(2).cloned());
    mixed.extend([empty.clone(), ids[2].clone(), missing.clone()]);
    let repeated = vec![ids[2].clone(); 9];
    for request in [&unique[..], &mixed, &repeated, &[]] {
        let mut rows = snapshot.get_rows(request).unwrap();
        assert_eq!(rows.len(), request.len());
        for (row, id) in rows.iter_mut().zip(request) {
            if id == &missing {
                assert!(row.is_none());
                continue;
            }
            let row = row.as_mut().unwrap();
            assert_eq!(row.resource_id, *id);
            assert_eq!(row.type_url, "batch.type");
            assert_eq!(row.commit_seq, CommitSeq(1));
            assert_eq!(row.schema_version, 1);
            let len = if id == &empty { 0 } else { 4_096 };
            assert_eq!(row.payload.len(), len);
            assert!(row.payload.iter().all(|b| *b == id.as_str().as_bytes()[0]));
            row.payload.fill(0);
            row.type_url.clear();
        }
    }
    let one = snapshot
        .get_row_with_payload_limit(&ids[2], 4_096, PointBatchOptions::default())
        .unwrap()
        .unwrap();
    assert_eq!(one.payload, vec![b'c'; 4_096]);
    assert_eq!(one.type_url, "batch.type");
}

#[test]
fn repeated_point_boundaries_charge_each_position_before_delivery() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(directory.path()).unwrap();
    publish_rows(&storage, 1, &[("one", MutationOperation::Put, 32)]);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let ids = ["one", "miss", "one", "miss", "one"].map(|id| ResourceId::parse(id).unwrap());
    let bytes = std::mem::size_of::<PhysicalRow>() + "one".len() + "batch.type".len() + 32;
    let peak = 4 * bytes
        + ids.len() * std::mem::size_of::<Option<SnapshotRow>>()
        + 2 * std::mem::size_of::<Option<PhysicalRow>>();
    let read = |limit| {
        snapshot.get_rows_with_payload_limits(&ids, 32, limit, PointBatchOptions::default())
    };
    let before = storage.maintenance_snapshot().unwrap();
    assert_eq!(read(peak - 1).unwrap_err().code, "STORAGE_LIMIT");
    let rejected = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        rejected.lazy_payload_materializations,
        before.lazy_payload_materializations
    );
    let rows = read(peak).unwrap();
    let value = Some(vec![b'o'; 32]);
    assert_eq!(
        payloads(&rows),
        [value.clone(), None, value.clone(), None, value]
    );
    let after = storage.maintenance_snapshot().unwrap();
    assert_eq!(
        after.point_batch_result_materialized_bytes_total
            - before.point_batch_result_materialized_bytes_total,
        3 * bytes as u64
    );
    assert_eq!(
        after.point_batch_rejections_total - before.point_batch_rejections_total,
        1
    );
}

#[test]
fn batch_routes_match_single_reads_and_pruning_across_snapshots() {
    use MutationOperation::{Delete, Put};
    let directory = tempfile::tempdir().unwrap();
    let config = LocalStorageConfig {
        compaction_fan_in: 16,
        columnar: ColumnarLimits {
            row_group_rows: 16,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    };
    let storage = LocalStorage::open_with_config(directory.path(), config).unwrap();
    for (seq, keys, deleted) in [
        (1, "acegikmo", ""),
        (2, "aeim", ""),
        (3, "bgn", "g"),
        (4, "cjl", ""),
        (5, "fhm", "h"),
        (6, "dk", "k"),
    ] {
        let changes = (0..keys.len())
            .map(|i| {
                let key = &keys[i..i + 1];
                let op = if deleted.contains(key) { Delete } else { Put };
                (key, op, 1_024 + seq as usize)
            })
            .collect::<Vec<_>>();
        publish_rows(&storage, seq, &changes);
        match seq {
            1 => {
                storage.checkpoint(CommitSeq(seq)).unwrap();
            }
            2..=5 => {
                storage.flush_delta().unwrap();
            }
            _ => {}
        }
    }
    let counts = || {
        let m = storage.maintenance_snapshot().unwrap();
        [
            m.point_delta_hits_total,
            m.point_run_readers_touched_total,
            m.point_base_readers_touched_total,
            m.point_future_runs_pruned_total,
            m.point_checkpoint_runs_pruned_total,
            m.point_range_runs_pruned_total,
        ]
    };
    for seq in 1..=6 {
        let snapshot = storage.snapshot(CommitSeq(seq)).unwrap();
        for keys in ["zonmlkjihgfedcbagak", "azmo", "zz", "kdd"] {
            let ids = keys
                .chars()
                .map(|key| ResourceId::parse(key.to_string()).unwrap())
                .collect::<Vec<_>>();
            let mut unique = ids.clone();
            unique.sort_unstable();
            unique.dedup();
            let before = counts();
            let singles = unique
                .iter()
                .map(|id| snapshot.get_row(id).unwrap())
                .collect::<Vec<_>>();
            let middle = counts();
            let observer = ReadOperationObserver::new();
            let batch = snapshot
                .get_rows_with_options(
                    &ids,
                    PointBatchOptions {
                        deadline: None,
                        observer: Some(observer.clone()),
                    },
                )
                .unwrap();
            let after = counts();
            assert_eq!(batch.len(), ids.len());
            for (id, row) in ids.iter().zip(&batch) {
                assert_eq!(row, &singles[unique.binary_search(id).unwrap()]);
            }
            for i in 0..before.len() {
                assert_eq!(
                    after[i] - middle[i],
                    middle[i] - before[i],
                    "{seq} {keys} {i}"
                );
            }
            let receipt = observer.receipt();
            if keys == "zz" || (keys == "kdd" && seq == 6) {
                assert_eq!(receipt.source_calls, 0);
            }
            eprintln!(
                "batch sources {seq} {keys} {} {}",
                receipt.source_calls, receipt.source_completed_bytes
            );
        }
    }
}
