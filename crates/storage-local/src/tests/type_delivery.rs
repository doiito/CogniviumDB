use super::*;
use cognivium_common::{ResourceBudget, SharedResourceBudget};
use cognivium_storage_api::TypeScanOptions;
use std::time::Duration;

const KIND: &str = "test.type";

fn key(i: usize) -> ResourceId {
    ResourceId::parse(format!("中文-{i:02}")).unwrap()
}

fn populate(storage: &LocalStorage) {
    let batch = MutationBatch {
        mutations: (0..33)
            .map(|i| Mutation {
                resource_id: key(i),
                type_url: KIND.into(),
                schema_version: 1,
                operation: MutationOperation::Put,
                payload: vec![i as u8; 4096],
            })
            .collect(),
    };
    let write = storage.prepare(&batch).unwrap();
    storage
        .publish(
            write,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
}

fn check_delivery(reader: &dyn SnapshotReader) {
    let mut total = 0;
    let mut sizes = Vec::new();
    reader
        .scan_type_batches(KIND, 8, &mut |rows| {
            sizes.push(rows.len());
            for row in rows {
                assert_eq!(row.resource_id, key(total));
                assert_eq!(row.commit_seq, CommitSeq(1));
                assert_eq!(row.type_url, KIND);
                assert_eq!(row.schema_version, 1);
                assert_eq!(row.payload.len(), 4096);
                assert!(row.payload.iter().all(|v| usize::from(*v) == total));
                total += 1;
            }
            Ok(true)
        })
        .unwrap();
    assert_eq!(sizes, [8, 8, 8, 8, 1]);
    let mut result = reader.scan_type(KIND).unwrap();
    assert_eq!(result.len(), 33);
    for (i, (id, bytes)) in result.iter().enumerate() {
        assert_eq!(*id, key(i));
        assert_eq!(bytes.len(), 4096);
        assert!(bytes.iter().all(|v| usize::from(*v) == i));
    }
    result[0].1.fill(90);
    assert_eq!(reader.get(&key(0)).unwrap().unwrap(), vec![0; 4096]);
}

#[test]
fn batched_and_collected_rows_survive_repeated_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    populate(&storage);
    let pinned = storage.snapshot(CommitSeq(1)).unwrap();
    check_delivery(pinned.as_ref());
    check_delivery(pinned.as_ref());
}

fn options(units: usize) -> TypeScanOptions {
    let deadline = Deadline::unbounded();
    TypeScanOptions {
        deadline,
        work: SharedResourceBudget::new(
            ResourceBudget::new(units, 0, deadline),
            &SharedMemoryBudget::new(4096),
        )
        .unwrap(),
    }
}

#[test]
fn governed_stop_and_errors_charge_once_before_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    populate(&storage);
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let short = options(33);
    let rejected = snapshot
        .scan_type_batches_with_options(KIND, 8, &short, &mut |_| panic!("underfunded scan"));
    assert_eq!(rejected.unwrap_err().code, "BUDGET_EXCEEDED");
    assert_eq!(short.work.snapshot().unwrap().remaining_candidates, 33);
    for fail in [false, true] {
        let exact = options(34);
        let mut calls = 0;
        let result = snapshot.scan_type_batches_with_options(KIND, 8, &exact, &mut |rows| {
            assert_eq!(rows.len(), 8);
            assert_eq!(exact.work.snapshot().unwrap().remaining_candidates, 0);
            calls += 1;
            if fail {
                Err(StableError::new("STOP", "original error"))
            } else {
                Ok(false)
            }
        });
        if fail {
            assert_eq!(result.unwrap_err().code, "STOP")
        } else {
            result.unwrap()
        }
        assert_eq!(calls, 1);
        assert_eq!(exact.work.snapshot().unwrap().remaining_candidates, 0);
    }
    let mut expired = options(34);
    expired.deadline = Deadline::after(Duration::ZERO);
    let invalid =
        snapshot.scan_type_batches_with_options(KIND, 1, &expired, &mut |_| panic!("expired"));
    assert_eq!(invalid.unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(expired.work.snapshot().unwrap().remaining_candidates, 34);
    for (ty, rows) in [("", 1), (" ", 1), (KIND, 0), (KIND, 65537)] {
        let result = snapshot.scan_type_batches(ty, rows, &mut |_| panic!("invalid batch"));
        assert_eq!(result.unwrap_err().code, "INVALID_SCAN_BATCH");
    }
    assert_eq!(
        snapshot.scan_type(" ").unwrap_err().code,
        "INVALID_SCAN_BATCH"
    );
    check_delivery(snapshot.as_ref());
}

#[test]
fn unique_base_and_merged_versions_keep_old_rows_and_type_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open(dir.path()).unwrap();
    populate(&storage);
    let delta = storage.snapshot(CommitSeq(1)).unwrap();
    assert!(delta.definitely_excludes_type("other"));
    assert!(!delta.definitely_excludes_type(KIND));
    storage.checkpoint(CommitSeq(1)).unwrap();
    let old = storage.snapshot(CommitSeq(1)).unwrap();
    assert!(old.definitely_excludes_type("other"));
    assert!(!old.definitely_excludes_type(KIND));
    check_delivery(old.as_ref());
    publish(
        &storage,
        2,
        &key(0),
        "other",
        MutationOperation::Put,
        b"changed type",
    );
    publish(&storage, 3, &key(1), KIND, MutationOperation::Delete, b"");
    publish(&storage, 4, &key(2), KIND, MutationOperation::Put, b"");
    let current = storage.snapshot(CommitSeq(4)).unwrap();
    assert!(old.definitely_excludes_type("other"));
    assert!(!current.definitely_excludes_type("other"));
    assert!(!current.definitely_excludes_type(KIND));
    let mut sizes = Vec::new();
    current
        .scan_type_batches(KIND, 10, &mut |batch| {
            if sizes.is_empty() {
                assert_eq!(batch[0].resource_id, key(2));
                assert!(batch[0].payload.is_empty());
                assert_eq!(batch[0].commit_seq, CommitSeq(4));
            }
            sizes.push(batch.len());
            Ok(true)
        })
        .unwrap();
    assert_eq!(sizes, [10, 10, 10, 1]);
    let actual = current.scan_type(KIND).unwrap();
    assert_eq!(actual.len(), 31);
    assert_eq!(actual[0], (key(2), Vec::new()));
    assert_eq!(actual[30], (key(32), vec![32; 4096]));
    assert_eq!(
        current.scan_type("other").unwrap(),
        [(key(0), b"changed type".to_vec())]
    );
    assert!(current.scan_type("absent").unwrap().is_empty());
    check_delivery(old.as_ref());
    check_delivery(storage.snapshot(CommitSeq(1)).unwrap().as_ref());
}
