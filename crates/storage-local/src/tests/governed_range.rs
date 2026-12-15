use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, SharedResourceBudget};
use cognivium_storage_api::{
    GovernedIdRangeCursor, GovernedIdRangePage, GovernedIdRangePageBuilder, GovernedIdRangeRequest,
};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow};
mod limits;
mod payload_limit;

fn config() -> LocalStorageConfig {
    LocalStorageConfig {
        max_range_page_rows: 2,
        max_range_page_materialized_bytes: 1_000_000,
        columnar: ColumnarLimits {
            row_group_rows: 2,
            max_cached_row_group_bytes: 1,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn accounts(units: usize, io: u64) -> (SharedMemoryBudget, SharedResourceBudget) {
    let memory = SharedMemoryBudget::new(8 * 1024 * 1024);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(units, io, Deadline::unbounded()),
        &memory,
    )
    .unwrap();
    (memory, work)
}
fn account_bytes() -> usize {
    let (memory, _work) = accounts(1, 1);
    memory.usage().used
}
fn request(
    memory: &SharedMemoryBudget,
    work: &SharedResourceBudget,
    max_rows: usize,
    max_ids: usize,
) -> GovernedIdRangeRequest {
    GovernedIdRangeRequest {
        lower_inclusive: ResourceId::parse("a").unwrap(),
        upper_exclusive: ResourceId::parse("z").unwrap(),
        after: None,
        max_rows,
        max_scanned_ids: max_ids,
        max_materialized_bytes: 1_000_000,
        max_row_payload_bytes: None,
        work: work.clone(),
        memory: memory.clone(),
        observer: None,
    }
}
fn write(storage: &LocalStorage, seq: u64, items: &[(&str, MutationOperation, u8, usize)]) {
    let batch = MutationBatch {
        mutations: items
            .iter()
            .map(|(id, op, marker, bytes)| Mutation {
                resource_id: ResourceId::parse(*id).unwrap(),
                type_url: "owned.range".into(),
                schema_version: 1,
                operation: *op,
                payload: if *op == MutationOperation::Put {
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
fn rows(page: &GovernedIdRangePage) -> Vec<(String, u64, u8)> {
    page.rows()
        .iter()
        .map(|row| {
            (
                row.resource_id.as_str().to_owned(),
                row.commit_seq.0,
                row.payload[0],
            )
        })
        .collect()
}
fn drain(cursor: &mut dyn GovernedIdRangeCursor) -> Vec<(String, u64, u8)> {
    let mut output = Vec::new();
    while let Some(page) = cursor.next_page().unwrap() {
        assert!(page.processed_ids() > 0);
        output.extend(rows(&page));
    }
    output
}

#[test]
fn owned_pages_pin_base_run_delta_across_writes_flush_compaction_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(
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
    write(
        &storage,
        2,
        &[
            ("b", MutationOperation::Put, 2, 65),
            ("d", MutationOperation::Delete, 0, 0),
        ],
    );
    storage.flush_delta().unwrap();
    write(
        &storage,
        3,
        &[
            ("c", MutationOperation::Delete, 0, 0),
            ("e", MutationOperation::Put, 3, 66),
            ("f", MutationOperation::Put, 3, 67),
        ],
    );
    storage.flush_delta().unwrap();
    write(&storage, 4, &[("g", MutationOperation::Put, 4, 64)]);
    let snapshot = storage.snapshot(CommitSeq(3)).unwrap();
    let (memory, work) = accounts(1000, 4096);
    let mut requested = request(&memory, &work, 1, 2);
    requested.lower_inclusive = ResourceId::parse("b").unwrap();
    let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
    drop(snapshot);
    drop(requested);
    let first = cursor.next_page().unwrap().unwrap();
    assert_eq!(rows(&first), vec![("b".into(), 2, 2)]);
    assert!(first.read().operation.source_calls > 0);
    assert!(first.read().operation.backend.unwrap().bytes > 0);
    let first_receipt = first.read();
    write(
        &storage,
        5,
        &[
            ("b", MutationOperation::Put, 5, 68),
            ("e", MutationOperation::Delete, 0, 0),
            ("h", MutationOperation::Put, 5, 64),
        ],
    );
    storage.flush_delta().unwrap();
    storage.compact_delta().unwrap();
    storage.checkpoint(CommitSeq(5)).unwrap();
    let mut actual = rows(&first);
    let mut empty = 0;
    while let Some(page) = cursor.next_page().unwrap() {
        assert!(page.processed_ids() > 0 && page.processed_ids() <= 2);
        assert!(page.read().operation.source_calls >= first_receipt.operation.source_calls);
        if page.rows().is_empty() {
            empty += 1;
        }
        actual.extend(rows(&page));
    }
    assert_eq!(
        actual,
        vec![("b".into(), 2, 2), ("e".into(), 3, 3), ("f".into(), 3, 3)]
    );
    assert!(empty > 0);
    drop(cursor);
    assert!(memory.usage().used > account_bytes());
    assert_eq!(rows(&first), vec![("b".into(), 2, 2)]);
    drop(first);
    assert_eq!(memory.usage().used, account_bytes());
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn deleted_and_future_file_ids_produce_positive_empty_pages_without_payload() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(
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
    write(
        &storage,
        2,
        &[
            ("a", MutationOperation::Delete, 0, 0),
            ("b", MutationOperation::Delete, 0, 0),
            ("c", MutationOperation::Delete, 0, 0),
            ("d", MutationOperation::Delete, 0, 0),
        ],
    );
    storage.flush_delta().unwrap();
    write(
        &storage,
        3,
        &[
            ("e", MutationOperation::Put, 3, 64),
            ("f", MutationOperation::Put, 3, 64),
        ],
    );
    let snapshot = storage.snapshot(CommitSeq(2)).unwrap();
    let (memory, work) = accounts(1000, 0);
    let mut cursor = snapshot
        .open_governed_id_range(&request(&memory, &work, 2, 1))
        .unwrap();
    let mut count = 0;
    while let Some(page) = cursor.next_page().unwrap() {
        assert!(page.rows().is_empty());
        assert_eq!(page.processed_ids(), 1);
        assert_eq!(page.read().work.payload_materializations, 0);
        assert_eq!(page.read().work.payload_read_bytes, 0);
        count += 1;
    }
    assert_eq!(count, 6);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn readonly_reopen_and_copied_storage_backup_use_the_owned_cursor() {
    let source = tempfile::tempdir().unwrap();
    let backup = tempfile::tempdir().unwrap();
    let config = config();
    let storage = LocalStorage::open_with_config(source.path(), config.clone()).unwrap();
    write(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 1, 64),
            ("b", MutationOperation::Put, 1, 64),
        ],
    );
    write(
        &storage,
        2,
        &[
            ("b", MutationOperation::Delete, 0, 0),
            ("c", MutationOperation::Put, 2, 64),
        ],
    );
    storage.checkpoint(CommitSeq(2)).unwrap();
    let lease = storage.backup_view().unwrap();
    for path in lease.files() {
        let relative = path.strip_prefix(source.path()).unwrap();
        let destination = backup.path().join(relative);
        fs::create_dir_all(destination.parent().unwrap()).unwrap();
        fs::copy(path, destination).unwrap();
    }
    drop(lease);
    drop(storage);
    for root in [source.path(), backup.path()] {
        let reopened = LocalStorage::open_existing_read_only_with_resources(
            root,
            config.clone(),
            StorageResources::isolated(&config).unwrap(),
        )
        .unwrap();
        let snapshot = reopened.snapshot(CommitSeq(2)).unwrap();
        let (memory, work) = accounts(1000, 4096);
        let mut cursor = snapshot
            .open_governed_id_range(&request(&memory, &work, 1, 2))
            .unwrap();
        drop(snapshot);
        drop(reopened);
        assert_eq!(
            drain(cursor.as_mut()),
            vec![("a".into(), 1, 1), ("c".into(), 2, 2)]
        );
        assert_eq!(memory.usage().used, account_bytes());
    }
}

#[test]
fn cursor_early_drop_releases_delta_pin_but_returned_page_stays_owned() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 1, 1024),
            ("b", MutationOperation::Put, 1, 1024),
        ],
    );
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let (memory, work) = accounts(100, 4096);
    let mut cursor = snapshot
        .open_governed_id_range(&request(&memory, &work, 1, 1))
        .unwrap();
    drop(snapshot);
    let first = cursor.next_page().unwrap().unwrap();
    let pool = storage.delta_budget.clone();
    storage.checkpoint(CommitSeq(1)).unwrap();
    assert!(pool.usage().used > 0);
    assert_eq!(first.read().operation.resident_calls, 1);
    assert_eq!(first.read().operation.resident_bytes, 1024);
    assert_eq!(first.read().operation.source_calls, 0);
    assert_eq!(first.read().operation.backend.unwrap().bytes, 0);
    drop(cursor);
    assert_eq!(pool.usage().used, 0);
    drop(storage);
    drop(work);
    assert!(memory.usage().used > 0);
    assert_eq!(rows(&first), vec![("a".into(), 1, 1)]);
    drop(first);
    assert_eq!(memory.usage().used, 0);
}
