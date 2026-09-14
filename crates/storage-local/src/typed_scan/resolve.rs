use std::sync::Arc;

use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_storage_api::SnapshotRow;
use cognivium_storage_columnar::{
    ColumnCodecRegistry, LazyPhysicalRow, LazyReadOperationObserver, RowOperation,
    TypedProjectionSource,
};

use crate::metadata_io::MetadataMemoryPool;
use crate::read_view::{FileReadView, PointReadCounters};

use super::candidates::CandidateSet;
use super::contract::{TypedSnapshotScanReceipt, TypedSnapshotScanRequest};

pub(crate) struct ResolveContext<'a> {
    pub files: &'a FileReadView,
    pub delta: &'a cognivium_storage_delta::DeltaSnapshot,
    pub snapshot: cognivium_types::CommitSeq,
    pub point: &'a PointReadCounters,
    pub codecs: &'a Arc<ColumnCodecRegistry>,
    pub request: &'a TypedSnapshotScanRequest,
    pub memory: &'a MetadataMemoryPool,
}

pub(crate) fn resolve(
    context: ResolveContext<'_>,
    candidates: &CandidateSet,
    receipt: &mut TypedSnapshotScanReceipt,
) -> Result<(Vec<SnapshotRow>, MemoryReservation)> {
    let registry = context.codecs.typed_projections();
    let schema = registry
        .schema(
            context.request.selection.schema_id,
            context.request.selection.schema_version,
        )
        .filter(|schema| {
            schema.generation == context.request.selection.generation
                && schema.digest() == context.request.selection.schema_digest
        })
        .ok_or_else(|| invalid("typed scan selection is not in the current registry"))?;
    let field_index = schema
        .fields
        .iter()
        .position(|field| {
            field.field_id == context.request.selection.field_id
                && field.kind == context.request.selection.kind
        })
        .ok_or_else(|| invalid("typed scan field is not in the current schema"))?;
    context
        .codecs
        .typed_predicates()
        .validate(&context.request.predicate)?;
    let result_slots = context
        .request
        .max_result_rows
        .checked_mul(std::mem::size_of::<SnapshotRow>())
        .ok_or_else(|| limit("typed result slot size overflows"))?;
    if result_slots > context.request.max_result_bytes {
        return Err(limit("typed result slots exceed the result byte limit"));
    }
    let resolve_admitted = context
        .request
        .max_authority_materialized_bytes
        .checked_add(context.request.max_result_bytes)
        .and_then(|bytes| bytes.checked_add(context.request.max_projector_memory_bytes))
        .ok_or_else(|| limit("typed resolve admission size overflows"))?;
    let mut result_memory = context.memory.reserve(resolve_admitted)?;
    receipt.resolve_admitted_bytes = to_u64(resolve_admitted)?;
    let source = context.request.observer.clone().unwrap_or_default();
    let operation = LazyReadOperationObserver::with_source(source);
    let mut authority_bytes = 0usize;
    let mut result_bytes = result_slots;
    let mut rows = Vec::new();
    rows.try_reserve_exact(context.request.max_result_rows)
        .map_err(|_| limit("typed result allocation failed"))?;

    for batch in candidates.entries.chunks(context.request.point_batch_rows) {
        if let Some(deadline) = context.request.deadline {
            deadline.check()?;
        }
        let ids = batch.iter().map(|entry| &entry.id).collect::<Vec<_>>();
        let lazy = context.files.visible_lazy_batch(
            context.delta,
            &ids,
            context.snapshot,
            context.point,
            context.request.deadline,
            Some(&operation),
        )?;
        let batch_bytes = lazy.iter().try_fold(0usize, |bytes, row| {
            row.as_ref()
                .map(LazyPhysicalRow::estimated_materialized_bytes)
                .transpose()?
                .unwrap_or(0)
                .checked_add(bytes)
                .ok_or_else(|| limit("typed authority materialized bytes overflow"))
        })?;
        authority_bytes = authority_bytes
            .checked_add(batch_bytes)
            .ok_or_else(|| limit("typed authority materialized bytes overflow"))?;
        if authority_bytes > context.request.max_authority_materialized_bytes {
            return Err(limit("typed authority materialized byte limit exceeded"));
        }
        let physical = LazyPhysicalRow::materialize_optional_batch(
            lazy,
            batch_bytes,
            context.request.deadline,
        )?;
        for (entry, row) in batch.iter().zip(physical) {
            let Some(row) = row else { continue };
            receipt.point_resolved_winners = receipt.point_resolved_winners.saturating_add(1);
            if entry.fallback {
                receipt.fallback_winners = receipt.fallback_winners.saturating_add(1);
            }
            if row.operation != RowOperation::Put {
                continue;
            }
            let projection_source = TypedProjectionSource {
                type_url: &row.type_url,
                schema_version: row.schema_version,
                payload: &row.payload,
            };
            let Some(projector_bytes) = registry.project_memory_bound(projection_source)? else {
                continue;
            };
            receipt.maximum_projector_memory_bytes = receipt
                .maximum_projector_memory_bytes
                .max(to_u64(projector_bytes)?);
            if projector_bytes > context.request.max_projector_memory_bytes {
                return Err(limit("typed projector memory limit exceeded"));
            }
            let Some(projected) = registry.project(projection_source)? else {
                continue;
            };
            receipt.projected_winners = receipt.projected_winners.saturating_add(1);
            if projected.schema_digest != context.request.selection.schema_digest {
                continue;
            }
            let value = projected
                .values
                .get(field_index)
                .ok_or_else(|| invalid("typed projector omitted the selected field"))?;
            receipt.predicate_evaluations = receipt.predicate_evaluations.saturating_add(1);
            if !context
                .codecs
                .typed_predicates()
                .evaluate(&context.request.predicate, value.as_ref())?
            {
                continue;
            }
            if rows.len() == context.request.max_result_rows {
                return Err(limit("typed result row limit exceeded"));
            }
            let bytes = snapshot_row_heap_bytes(&row)?;
            result_bytes = result_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("typed result bytes overflow"))?;
            if result_bytes > context.request.max_result_bytes {
                return Err(limit("typed result byte limit exceeded"));
            }
            rows.push(SnapshotRow {
                resource_id: row.resource_id,
                commit_seq: row.commit_seq,
                type_url: row.type_url,
                schema_version: row.schema_version,
                payload: row.payload,
            });
            receipt.matched_winners = receipt.matched_winners.saturating_add(1);
        }
    }
    receipt.authority_materialized_bytes = to_u64(authority_bytes)?;
    receipt.result_bytes = to_u64(result_bytes)?;
    receipt.authority = crate::snapshot::storage_read_receipt(operation.receipt());
    result_memory
        .shrink(resolve_admitted - result_bytes)
        .map_err(|error| limit(error.message))?;
    Ok((rows, result_memory))
}

fn snapshot_row_heap_bytes(row: &cognivium_storage_columnar::PhysicalRow) -> Result<usize> {
    row.resource_id
        .as_str()
        .len()
        .checked_add(row.type_url.len())
        .and_then(|bytes| bytes.checked_add(row.payload.len()))
        .ok_or_else(|| limit("typed result row size overflows"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_SCAN", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_SCAN_LIMIT", message)
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed scan byte count exceeds u64"))
}
