mod candidates;
mod continuation;
#[cfg(test)]
mod continuation_bench;
mod contract;
mod page_candidates;
mod resolve;

use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{ColumnCodecRegistry, TypedColumnSelection};
use cognivium_storage_delta::DeltaSnapshot;
use cognivium_types::CommitSeq;

use crate::LocalStorage;
use crate::metadata_io::MetadataMemoryPool;
use crate::read_view::{FileReadView, PointReadCounters};

pub use continuation::TypedScanContinuation;
pub use contract::{
    TypedSnapshotScanPageResult, TypedSnapshotScanReceipt, TypedSnapshotScanRequest,
    TypedSnapshotScanResult,
};

#[derive(Debug)]
pub struct LocalTypedSnapshot {
    seq: CommitSeq,
    files: Arc<FileReadView>,
    delta: DeltaSnapshot,
    point: Arc<PointReadCounters>,
    codecs: Arc<ColumnCodecRegistry>,
    memory: MetadataMemoryPool,
    max_point_batch_rows: usize,
    max_point_batch_materialized_bytes: usize,
    continuation_binding: continuation::ContinuationBinding,
}

impl LocalTypedSnapshot {
    pub const fn sequence(&self) -> CommitSeq {
        self.seq
    }

    /// Builds a selection from the registry pinned by this snapshot. Callers
    /// never need to duplicate a schema digest or generation constant.
    pub fn selection(
        &self,
        schema_id: u32,
        schema_version: u16,
        field_id: u32,
    ) -> Result<Option<TypedColumnSelection>> {
        self.codecs
            .typed_projections()
            .schema(schema_id, schema_version)
            .map(|schema| TypedColumnSelection::from_schema(schema, field_id))
            .transpose()
    }

    /// Exact upper bound for physical candidates visible to this immutable
    /// inventory. It deliberately counts versions, not logical winners.
    pub fn physical_candidate_upper_bound(&self) -> Result<usize> {
        self.files
            .bases
            .iter()
            .try_fold(0usize, |rows, reader| rows.checked_add(reader.row_count()))
            .and_then(|rows| {
                self.files
                    .runs
                    .iter()
                    .try_fold(rows, |rows, run| rows.checked_add(run.row_count()))
            })
            .and_then(|rows| rows.checked_add(self.delta.len()))
            .ok_or_else(|| {
                StableError::new(
                    "TYPED_SCAN_LIMIT",
                    "typed physical candidate upper bound overflows",
                )
            })
    }

    /// Computes the exact candidate-side admission used by `scan` without
    /// exposing private collector layout to coordinators.
    pub fn candidate_admission_bytes(
        &self,
        physical_candidates: usize,
        candidate_id_bytes: usize,
        point_batch_rows: usize,
    ) -> Result<usize> {
        candidates::admission_bytes(physical_candidates, candidate_id_bytes, point_batch_rows)
    }

    /// Exact candidate-side admission for `scan_page`, including its single
    /// K+1 lookahead slot.
    pub fn page_candidate_admission_bytes(
        &self,
        page_candidates: usize,
        candidate_id_bytes: usize,
        point_batch_rows: usize,
    ) -> Result<usize> {
        let capacity = page_candidates
            .checked_add(1)
            .ok_or_else(|| StableError::new("TYPED_SCAN_LIMIT", "page capacity overflows"))?;
        candidates::admission_bytes(capacity, candidate_id_bytes, point_batch_rows)
    }

    pub fn scan_memory_limit_bytes(&self) -> usize {
        self.memory.limit()
    }

    pub fn scan(&self, request: &TypedSnapshotScanRequest) -> Result<TypedSnapshotScanResult> {
        request.validate(
            self.max_point_batch_rows,
            self.max_point_batch_materialized_bytes,
        )?;
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        let source_filter = self.validate_scan_contract(request)?;
        let mut receipt = TypedSnapshotScanReceipt::default();
        let candidates = candidates::collect(
            &self.files,
            &self.delta,
            self.seq,
            request,
            &source_filter,
            &self.memory,
            &mut receipt,
        )?;
        let (rows, result_memory) = resolve::resolve(
            resolve::ResolveContext {
                files: &self.files,
                delta: &self.delta,
                snapshot: self.seq,
                point: &self.point,
                codecs: &self.codecs,
                request,
                memory: &self.memory,
            },
            &candidates,
            &mut receipt,
        )?;
        Ok(TypedSnapshotScanResult {
            rows,
            receipt,
            _result_memory: result_memory,
        })
    }

    /// Returns one bounded ResourceID candidate window and an opaque token
    /// bound to this exact snapshot, file inventory, registry and query.
    pub fn scan_page(
        &self,
        request: &TypedSnapshotScanRequest,
        continuation: Option<&TypedScanContinuation>,
    ) -> Result<TypedSnapshotScanPageResult> {
        request.validate(
            self.max_point_batch_rows,
            self.max_point_batch_materialized_bytes,
        )?;
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        if let Some(continuation) = continuation {
            continuation.validate(&self.continuation_binding, request)?;
        }
        let source_filter = self.validate_scan_contract(request)?;
        let mut receipt = TypedSnapshotScanReceipt::default();
        let window = page_candidates::collect(
            page_candidates::CollectContext {
                files: &self.files,
                delta: &self.delta,
                snapshot: self.seq,
                request,
                source_filter: &source_filter,
                after: continuation.map(TypedScanContinuation::after),
                memory: &self.memory,
            },
            &mut receipt,
        )?;
        let next_after = if window.has_more {
            Some(
                &window
                    .set
                    .entries
                    .last()
                    .ok_or_else(|| {
                        StableError::new(
                            "TYPED_SCAN_CORRUPT",
                            "typed page reported more candidates without a cursor boundary",
                        )
                    })?
                    .id,
            )
        } else {
            None
        };
        let (rows, result_memory) = resolve::resolve(
            resolve::ResolveContext {
                files: &self.files,
                delta: &self.delta,
                snapshot: self.seq,
                point: &self.point,
                codecs: &self.codecs,
                request,
                memory: &self.memory,
            },
            &window.set,
            &mut receipt,
        )?;
        let next = next_after
            .map(|after| {
                TypedScanContinuation::create(
                    &self.continuation_binding,
                    request,
                    after,
                    &self.memory,
                )
            })
            .transpose()?;
        receipt.continuation_admitted_bytes = next
            .as_ref()
            .map_or(0, |_| TypedScanContinuation::admitted_bytes())
            .try_into()
            .map_err(|_| {
                StableError::new("TYPED_SCAN_LIMIT", "continuation admission exceeds u64")
            })?;
        receipt.continuation_retained_bytes = next
            .as_ref()
            .map_or(0, TypedScanContinuation::retained_bytes)
            .try_into()
            .map_err(|_| {
                StableError::new("TYPED_SCAN_LIMIT", "continuation retention exceeds u64")
            })?;
        receipt.continuation_id_bytes = next
            .as_ref()
            .map_or(0, TypedScanContinuation::id_bytes)
            .try_into()
            .map_err(|_| {
                StableError::new("TYPED_SCAN_LIMIT", "continuation ID bytes exceed u64")
            })?;
        receipt.pages = 1;
        receipt.continuation_pages = u64::from(next.is_some());
        Ok(TypedSnapshotScanPageResult {
            rows,
            receipt,
            next,
            _result_memory: result_memory,
        })
    }

    fn validate_scan_contract(
        &self,
        request: &TypedSnapshotScanRequest,
    ) -> Result<cognivium_storage_columnar::TypedSourceFilter> {
        let source_filter = self
            .codecs
            .typed_projections()
            .source_filter(
                request.selection.schema_id,
                request.selection.schema_version,
            )
            .filter(|filter| filter == request.selection.source_filter())
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_TYPED_SCAN",
                    "typed scan source filter is not registered by this snapshot",
                )
            })?;
        let schema = self
            .codecs
            .typed_projections()
            .schema(
                request.selection.schema_id,
                request.selection.schema_version,
            )
            .filter(|schema| {
                schema.generation == request.selection.generation
                    && schema.digest() == request.selection.schema_digest
                    && schema.fields.iter().any(|field| {
                        field.field_id == request.selection.field_id
                            && field.kind == request.selection.kind
                    })
            })
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_TYPED_SCAN",
                    "typed scan selection is not registered by this snapshot",
                )
            })?;
        if !schema.fields.iter().any(|field| {
            field.field_id == request.selection.field_id && field.kind == request.predicate.kind()
        }) {
            return Err(StableError::new(
                "INVALID_TYPED_SCAN",
                "typed scan predicate does not match the selected field",
            ));
        }
        self.codecs
            .typed_predicates()
            .validate(&request.predicate)?;
        Ok(source_filter)
    }
}

impl LocalStorage {
    pub fn typed_snapshot(&self, seq: CommitSeq) -> Result<LocalTypedSnapshot> {
        let state = self.read_state()?;
        if seq > state.head {
            return Err(StableError::new(
                "SNAPSHOT_TOO_NEW",
                "snapshot is newer than storage head",
            ));
        }
        let continuation_binding = continuation::ContinuationBinding::new(
            seq,
            &state.file_view.manifest,
            self.column_codecs.as_ref(),
        )?;
        Ok(LocalTypedSnapshot {
            seq,
            files: state.file_view.clone(),
            delta: state.delta.snapshot(),
            point: self.point.clone(),
            codecs: self.column_codecs.clone(),
            memory: self.metadata_memory.clone(),
            max_point_batch_rows: self.config.max_point_batch_rows,
            max_point_batch_materialized_bytes: self.config.max_point_batch_materialized_bytes,
            continuation_binding,
        })
    }
}

#[cfg(test)]
mod tests;
