use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Result};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, TypedColumnProjector, TypedColumnSelection, TypedColumnValue, TypedField,
    TypedPredicate, TypedPredicateAlgorithmKey, TypedPredicateOperator, TypedProjectionSchema,
    TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};
use cognivium_types::{CommitSeq, ResourceId};

use super::contract::TypedSnapshotScanRequest;
use crate::{LocalStorage, LocalStorageConfig, StorageResources};

#[derive(Debug)]
struct FirstByteProjector;

impl TypedColumnProjector for FirstByteProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(880, 1)
    }

    fn scratch_memory_bound(
        &self,
        _: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
    ) -> Result<usize> {
        Ok(0)
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(
            source.payload.first().copied().unwrap_or_default().into(),
        )));
        Ok(())
    }
}

fn codecs() -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(FirstByteProjector))
        .unwrap();
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                881,
                1,
                1,
                TypedProjectorKey::new(880, 1),
                "typed.scan",
                1,
                1,
                vec![TypedField {
                    field_id: 1,
                    name: "first_byte".into(),
                    kind: TypedValueKind::UnsignedInteger,
                    nullable: false,
                    max_value_bytes: 8,
                }],
            )
            .unwrap(),
        )
        .unwrap();
    Arc::new(codecs)
}

fn resources(config: &LocalStorageConfig, codecs: Arc<ColumnCodecRegistry>) -> StorageResources {
    let isolated = StorageResources::isolated(config).unwrap();
    StorageResources::new_with_memory_domains(
        isolated.retained_memory().clone(),
        isolated.columnar_read_memory().clone(),
        isolated.metadata_memory().clone(),
        codecs,
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
}

fn publish(
    storage: &LocalStorage,
    sequence: u64,
    id: &str,
    operation: MutationOperation,
    value: u8,
) {
    publish_as(storage, sequence, id, "typed.scan", operation, value);
}

fn publish_as(
    storage: &LocalStorage,
    sequence: u64,
    id: &str,
    type_url: &str,
    operation: MutationOperation,
    value: u8,
) {
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(id).unwrap(),
            type_url: type_url.into(),
            schema_version: 1,
            operation,
            payload: match operation {
                MutationOperation::Put => vec![value, 7, 7],
                MutationOperation::Delete => Vec::new(),
            },
        }],
    };
    let prepared = storage.prepare(&batch).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(sequence),
                durable_lsn: sequence,
            },
        )
        .unwrap();
}

fn request(codecs: &ColumnCodecRegistry, maximum: usize) -> TypedSnapshotScanRequest {
    let selection =
        TypedColumnSelection::from_schema(codecs.typed_projections().schema(881, 1).unwrap(), 1)
            .unwrap();
    TypedSnapshotScanRequest {
        selection,
        predicate: TypedPredicate::compare(
            TypedPredicateAlgorithmKey::scalar_v1(),
            TypedPredicateOperator::GreaterOrEqual,
            TypedColumnValue::UnsignedInteger(10),
        )
        .unwrap(),
        max_physical_candidates: maximum,
        max_candidate_id_bytes: 1_024,
        max_unique_candidates: maximum,
        point_batch_rows: 2,
        max_authority_materialized_bytes: 1_000_000,
        max_projector_memory_bytes: 1_024,
        max_result_rows: maximum,
        max_result_bytes: 1_000_000,
        deadline: None,
        observer: None,
    }
}

fn mixed_storage() -> (tempfile::TempDir, LocalStorage, Arc<ColumnCodecRegistry>) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = LocalStorageConfig::default();
    config.columnar.row_group_rows = 2;
    let old = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish(&old, 1, "a", MutationOperation::Put, 20);
    publish(&old, 2, "b", MutationOperation::Put, 5);
    publish(&old, 3, "q", MutationOperation::Put, 25);
    publish_as(&old, 4, "r", "typed.other", MutationOperation::Put, 70);
    old.flush_delta().unwrap();
    old.checkpoint(CommitSeq(4)).unwrap();
    drop(old);

    let codecs = codecs();
    let injected = resources(&config, codecs.clone());
    let current = LocalStorage::open_with_resources(directory.path(), config, injected).unwrap();
    publish(&current, 5, "c", MutationOperation::Put, 1);
    publish(&current, 6, "d", MutationOperation::Put, 2);
    publish(&current, 7, "y", MutationOperation::Put, 30);
    publish(&current, 8, "z", MutationOperation::Put, 3);
    current.flush_delta().unwrap();
    publish(&current, 9, "a", MutationOperation::Delete, 0);
    publish(&current, 10, "b", MutationOperation::Put, 40);
    publish(&current, 11, "e", MutationOperation::Put, 50);
    publish_as(&current, 12, "q", "typed.other", MutationOperation::Put, 60);
    (directory, current, codecs)
}

#[test]
fn mixed_capability_delta_and_mvcc_winners_match_authority_oracle() {
    let (_directory, storage, codecs) = mixed_storage();
    let before = storage.metadata_memory.usage().used;
    let pinned = storage.typed_snapshot(CommitSeq(12)).unwrap();
    assert_eq!(pinned.physical_candidate_upper_bound().unwrap(), 12);
    assert_eq!(
        pinned.selection(881, 1, 1).unwrap(),
        Some(request(&codecs, 16).selection)
    );
    assert!(pinned.selection(999, 1, 1).unwrap().is_none());
    let result = pinned.scan(&request(&codecs, 16)).unwrap();
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| (row.resource_id.as_str(), row.payload[0]))
            .collect::<Vec<_>>(),
        vec![("b", 40), ("e", 50), ("y", 30)]
    );
    assert_eq!(result.receipt.unavailable_bases, 1);
    assert_eq!(result.receipt.eligible_runs, 1);
    assert_eq!(result.receipt.delta_rows_considered, 4);
    assert_eq!(result.receipt.schema_pruned_file_rows, 1);
    assert_eq!(result.receipt.schema_pruned_delta_rows, 1);
    assert_eq!(result.receipt.groups_pruned_by_statistics, 1);
    assert_eq!(result.receipt.authority_header_read_calls, 3);
    assert_eq!(result.receipt.matched_winners, 3);
    assert_eq!(result.receipt.physical_candidates, 7);
    assert_eq!(result.receipt.fallback_candidates, 6);
    assert_eq!(
        result.receipt.physical_candidates,
        result.receipt.typed_rows_matched + result.receipt.fallback_candidates
    );
    assert!(result.receipt.fallback_winners >= 2);
    assert!(result.receipt.authority.operation.source_completed_bytes > 0);
    assert!(storage.metadata_memory.usage().used > before);
    drop(result);
    assert_eq!(storage.metadata_memory.usage().used, before);

    publish(&storage, 13, "y", MutationOperation::Delete, 0);
    assert_eq!(
        pinned
            .scan(&request(&codecs, 16))
            .unwrap()
            .rows
            .iter()
            .map(|row| row.resource_id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "e", "y"]
    );
    let after_delete = storage
        .typed_snapshot(CommitSeq(13))
        .unwrap()
        .scan(&request(&codecs, 16))
        .unwrap();
    assert_eq!(
        after_delete
            .rows
            .iter()
            .map(|row| row.resource_id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "e"]
    );
    assert_eq!(after_delete.receipt.schema_pruned_file_rows, 1);
    assert_eq!(after_delete.receipt.schema_pruned_delta_rows, 1);
    assert_eq!(after_delete.receipt.physical_candidates, 8);
    assert_eq!(after_delete.receipt.fallback_candidates, 7);
}

#[test]
fn unavailable_file_summary_skips_authority_and_flows_through_local_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = LocalStorageConfig::default();
    config.columnar.row_group_rows = 2;
    let old = LocalStorage::open_with_config(directory.path(), config.clone()).unwrap();
    publish_as(&old, 1, "a", "typed.other", MutationOperation::Put, 20);
    publish_as(&old, 2, "b", "typed.other", MutationOperation::Delete, 0);
    old.flush_delta().unwrap();
    old.checkpoint(CommitSeq(2)).unwrap();
    drop(old);

    let codecs = codecs();
    let storage = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, codecs.clone()),
    )
    .unwrap();
    let result = storage
        .typed_snapshot(CommitSeq(2))
        .unwrap()
        .scan(&request(&codecs, 1))
        .unwrap();
    assert!(result.rows.is_empty());
    assert_eq!(result.receipt.unavailable_bases, 1);
    assert_eq!(result.receipt.physical_candidates, 0);
    assert_eq!(result.receipt.schema_pruned_file_rows, 2);
    assert_eq!(result.receipt.schema_summary_pruned_file_groups, 1);
    assert_eq!(result.receipt.schema_summary_pruned_file_rows, 2);
    assert_eq!(result.receipt.authority_header_read_calls, 0);
    assert_eq!(result.receipt.authority_header_read_bytes, 0);
}

#[test]
fn candidate_limit_and_deadline_fail_without_leaking_query_memory() {
    let (_directory, storage, codecs) = mixed_storage();
    let snapshot = storage.typed_snapshot(CommitSeq(12)).unwrap();
    let before_memory = storage.metadata_memory.usage().used;
    let before_headers = snapshot.files.bases[0].lazy_usage().metadata_read_calls;
    assert_eq!(
        snapshot.scan(&request(&codecs, 2)).unwrap_err().code,
        "TYPED_SCAN_LIMIT"
    );
    assert_eq!(
        snapshot.files.bases[0].lazy_usage().metadata_read_calls,
        before_headers
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);

    let exact = snapshot.scan(&request(&codecs, 7)).unwrap();
    assert_eq!(exact.rows.len(), 3);
    drop(exact);
    assert_eq!(storage.metadata_memory.usage().used, before_memory);
    assert_eq!(
        snapshot.scan(&request(&codecs, 6)).unwrap_err().code,
        "TYPED_SCAN_LIMIT"
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);

    let mut result_limited = request(&codecs, 7);
    result_limited.max_result_rows = 2;
    assert_eq!(
        snapshot.scan(&result_limited).unwrap_err().code,
        "TYPED_SCAN_LIMIT"
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);

    let before_headers = snapshot.files.bases[0].lazy_usage().metadata_read_calls;
    let mut forged = request(&codecs, 7);
    forged.selection.schema_digest[0] ^= 1;
    assert_eq!(
        snapshot.scan(&forged).unwrap_err().code,
        "INVALID_TYPED_SCAN"
    );
    assert_eq!(
        snapshot.files.bases[0].lazy_usage().metadata_read_calls,
        before_headers
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);

    let mut expired = request(&codecs, 16);
    expired.deadline = Some(Deadline::after(Duration::ZERO));
    assert_eq!(
        snapshot.scan(&expired).unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);
}

#[test]
fn bounded_pages_match_atomic_oracle_and_advance_over_filtered_candidates() {
    let (_directory, storage, codecs) = mixed_storage();
    let snapshot = storage.typed_snapshot(CommitSeq(12)).unwrap();
    let oracle = snapshot
        .scan(&request(&codecs, 16))
        .unwrap()
        .rows
        .iter()
        .map(|row| row.resource_id.as_str().to_owned())
        .collect::<Vec<_>>();
    let before_memory = storage.metadata_memory.usage().used;
    let mut paged = request(&codecs, 32);
    paged.max_unique_candidates = 2;
    paged.max_result_rows = 2;
    let mut continuation = None;
    let mut actual = Vec::new();
    let mut boundaries = Vec::new();
    let mut saw_cursor_skip = false;
    let mut saw_early_stop = false;

    loop {
        let page = snapshot.scan_page(&paged, continuation.as_ref()).unwrap();
        actual.extend(
            page.rows
                .iter()
                .map(|row| row.resource_id.as_str().to_owned()),
        );
        saw_cursor_skip |= page.receipt.cursor_skipped_file_groups > 0;
        saw_early_stop |= page.receipt.candidate_source_early_stops > 0;
        assert_eq!(page.receipt.candidate_window_capacity, 3);
        assert!(page.receipt.unique_candidates <= 2);
        assert_eq!(page.receipt.has_more, page.next.is_some());
        if let Some(next) = &page.next {
            assert_eq!(next.contract_version(), 1);
            assert!(page.receipt.continuation_admitted_bytes > 0);
            assert!(page.receipt.continuation_retained_bytes > 0);
            assert!(page.receipt.continuation_id_bytes > 0);
            boundaries.push(next.after().as_str().to_owned());
        }
        continuation = page.next.clone();
        if continuation.is_none() {
            drop(page);
            break;
        }
        drop(page);
    }

    assert_eq!(actual, oracle);
    assert_eq!(boundaries, ["b", "q"]);
    assert!(saw_cursor_skip);
    assert!(saw_early_stop);
    drop(continuation);
    assert_eq!(storage.metadata_memory.usage().used, before_memory);
}

#[test]
fn continuation_rejects_query_and_snapshot_changes_before_file_io() {
    let (_directory, storage, codecs) = mixed_storage();
    let snapshot = storage.typed_snapshot(CommitSeq(12)).unwrap();
    let mut paged = request(&codecs, 32);
    paged.max_unique_candidates = 1;
    paged.max_result_rows = 1;
    let first = snapshot.scan_page(&paged, None).unwrap();
    let continuation = first.next.clone().unwrap();
    drop(first);

    let before = snapshot.files.bases[0].lazy_usage().metadata_read_calls;
    let mut changed = paged.clone();
    changed.predicate = TypedPredicate::compare(
        TypedPredicateAlgorithmKey::scalar_v1(),
        TypedPredicateOperator::GreaterOrEqual,
        TypedColumnValue::UnsignedInteger(30),
    )
    .unwrap();
    assert_eq!(
        snapshot
            .scan_page(&changed, Some(&continuation))
            .unwrap_err()
            .code,
        "INVALID_TYPED_CONTINUATION"
    );
    assert_eq!(
        snapshot.files.bases[0].lazy_usage().metadata_read_calls,
        before
    );

    let older = storage.typed_snapshot(CommitSeq(11)).unwrap();
    let older_before = older.files.bases[0].lazy_usage().metadata_read_calls;
    assert_eq!(
        older
            .scan_page(&paged, Some(&continuation))
            .unwrap_err()
            .code,
        "INVALID_TYPED_CONTINUATION"
    );
    assert_eq!(
        older.files.bases[0].lazy_usage().metadata_read_calls,
        older_before
    );
}

#[test]
fn pinned_continuation_survives_maintenance_but_rejects_a_new_inventory() {
    let (_directory, storage, codecs) = mixed_storage();
    let pinned = storage.typed_snapshot(CommitSeq(12)).unwrap();
    let mut paged = request(&codecs, 32);
    paged.max_unique_candidates = 1;
    paged.max_result_rows = 1;
    let first = pinned.scan_page(&paged, None).unwrap();
    assert!(first.rows.is_empty());
    let continuation = first.next.clone().unwrap();
    assert_eq!(continuation.after().as_str(), "a");
    drop(first);

    storage.flush_delta().unwrap();
    let pinned_next = pinned.scan_page(&paged, Some(&continuation)).unwrap();
    assert_eq!(
        pinned_next
            .rows
            .iter()
            .map(|row| row.resource_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    drop(pinned_next);

    let refreshed = storage.typed_snapshot(CommitSeq(12)).unwrap();
    let before = refreshed.files.bases[0].lazy_usage().metadata_read_calls;
    assert_eq!(
        refreshed
            .scan_page(&paged, Some(&continuation))
            .unwrap_err()
            .code,
        "INVALID_TYPED_CONTINUATION"
    );
    assert_eq!(
        refreshed.files.bases[0].lazy_usage().metadata_read_calls,
        before
    );
}
