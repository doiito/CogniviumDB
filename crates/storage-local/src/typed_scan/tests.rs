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
    old.flush_delta().unwrap();
    old.checkpoint(CommitSeq(3)).unwrap();
    drop(old);

    let codecs = codecs();
    let injected = resources(&config, codecs.clone());
    let current = LocalStorage::open_with_resources(directory.path(), config, injected).unwrap();
    publish(&current, 4, "c", MutationOperation::Put, 1);
    publish(&current, 5, "d", MutationOperation::Put, 2);
    publish(&current, 6, "y", MutationOperation::Put, 30);
    publish(&current, 7, "z", MutationOperation::Put, 3);
    current.flush_delta().unwrap();
    publish(&current, 8, "a", MutationOperation::Delete, 0);
    publish(&current, 9, "b", MutationOperation::Put, 40);
    publish(&current, 10, "e", MutationOperation::Put, 50);
    publish_as(&current, 11, "q", "typed.other", MutationOperation::Put, 60);
    (directory, current, codecs)
}

#[test]
fn mixed_capability_delta_and_mvcc_winners_match_authority_oracle() {
    let (_directory, storage, codecs) = mixed_storage();
    let before = storage.metadata_memory.usage().used;
    let pinned = storage.typed_snapshot(CommitSeq(11)).unwrap();
    assert_eq!(pinned.physical_candidate_upper_bound().unwrap(), 11);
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
    assert_eq!(result.receipt.groups_pruned_by_statistics, 1);
    assert_eq!(result.receipt.authority_header_read_calls, 3);
    assert_eq!(result.receipt.matched_winners, 3);
    assert!(result.receipt.fallback_winners >= 2);
    assert!(result.receipt.authority.operation.source_completed_bytes > 0);
    assert!(storage.metadata_memory.usage().used > before);
    drop(result);
    assert_eq!(storage.metadata_memory.usage().used, before);

    publish(&storage, 12, "y", MutationOperation::Delete, 0);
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
    assert_eq!(
        storage
            .typed_snapshot(CommitSeq(12))
            .unwrap()
            .scan(&request(&codecs, 16))
            .unwrap()
            .rows
            .iter()
            .map(|row| row.resource_id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "e"]
    );
}

#[test]
fn candidate_limit_and_deadline_fail_without_leaking_query_memory() {
    let (_directory, storage, codecs) = mixed_storage();
    let snapshot = storage.typed_snapshot(CommitSeq(11)).unwrap();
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

    let exact = snapshot.scan(&request(&codecs, 8)).unwrap();
    assert_eq!(exact.rows.len(), 3);
    drop(exact);
    assert_eq!(storage.metadata_memory.usage().used, before_memory);
    assert_eq!(
        snapshot.scan(&request(&codecs, 7)).unwrap_err().code,
        "TYPED_SCAN_LIMIT"
    );
    assert_eq!(storage.metadata_memory.usage().used, before_memory);

    let mut result_limited = request(&codecs, 8);
    result_limited.max_result_rows = 2;
    assert_eq!(
        snapshot.scan(&result_limited).unwrap_err().code,
        "TYPED_SCAN_LIMIT"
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
