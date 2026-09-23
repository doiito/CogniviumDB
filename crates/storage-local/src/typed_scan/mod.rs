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
    TypedSnapshotScanFailure, TypedSnapshotScanPageResult, TypedSnapshotScanPhase,
    TypedSnapshotScanReceipt, TypedSnapshotScanRequest, TypedSnapshotScanResult,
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
        let authority_scope = request.observer.as_ref().map_or_else(
            cognivium_common::read_observer::ReadOperationObserver::isolated_scope,
            cognivium_common::read_observer::ReadOperationObserver::child_scope,
        );
        let authority = cognivium_storage_columnar::LazyReadOperationObserver::with_source(
            authority_scope.observer().clone(),
        );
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
            &authority,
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
        self.scan_page_diagnostic(request, continuation)
            .map_err(|failure| failure.error)
    }

    /// Diagnostic page scan which retains bounded partial work on failure.
    /// It never returns rows or a continuation together with an error.
    pub fn scan_page_diagnostic(
        &self,
        request: &TypedSnapshotScanRequest,
        continuation: Option<&TypedScanContinuation>,
    ) -> std::result::Result<TypedSnapshotScanPageResult, TypedSnapshotScanFailure> {
        let mut receipt = TypedSnapshotScanReceipt::default();
        request
            .validate(
                self.max_point_batch_rows,
                self.max_point_batch_materialized_bytes,
            )
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Validate, &receipt))?;
        if let Some(deadline) = request.deadline {
            deadline
                .check()
                .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Validate, &receipt))?;
        }
        if let Some(continuation) = continuation {
            continuation
                .validate(&self.continuation_binding, request)
                .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Validate, &receipt))?;
        }
        let source_filter = self
            .validate_scan_contract(request)
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Validate, &receipt))?;
        let candidate_scope = request.observer.as_ref().map_or_else(
            cognivium_common::read_observer::ReadOperationObserver::isolated_scope,
            cognivium_common::read_observer::ReadOperationObserver::child_scope,
        );
        let window = page_candidates::collect(
            page_candidates::CollectContext {
                files: &self.files,
                delta: &self.delta,
                snapshot: self.seq,
                request,
                source_filter: &source_filter,
                after: continuation.map(TypedScanContinuation::after),
                memory: &self.memory,
                observer: candidate_scope.observer(),
            },
            &mut receipt,
        )
        .map_err(|error| {
            receipt.candidate_source = candidate_scope.receipt();
            scan_failure(error, TypedSnapshotScanPhase::Candidate, &receipt)
        })?;
        receipt.candidate_source = candidate_scope.receipt();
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
                    })
                    .map_err(|error| {
                        scan_failure(error, TypedSnapshotScanPhase::Candidate, &receipt)
                    })?
                    .id,
            )
        } else {
            None
        };
        let authority_scope = request.observer.as_ref().map_or_else(
            cognivium_common::read_observer::ReadOperationObserver::isolated_scope,
            cognivium_common::read_observer::ReadOperationObserver::child_scope,
        );
        let authority = cognivium_storage_columnar::LazyReadOperationObserver::with_source(
            authority_scope.observer().clone(),
        );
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
            &authority,
            &mut receipt,
        )
        .map_err(|error| {
            receipt.authority = crate::snapshot::storage_read_receipt(authority.receipt());
            scan_failure(error, TypedSnapshotScanPhase::Authority, &receipt)
        })?;
        receipt.authority = crate::snapshot::storage_read_receipt(authority.receipt());
        let next = next_after
            .map(|after| {
                TypedScanContinuation::create(
                    &self.continuation_binding,
                    request,
                    after,
                    &self.memory,
                )
            })
            .transpose()
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Continuation, &receipt))?;
        receipt.continuation_admitted_bytes = next
            .as_ref()
            .map_or(0, |_| TypedScanContinuation::admitted_bytes())
            .try_into()
            .map_err(|_| StableError::new("TYPED_SCAN_LIMIT", "continuation admission exceeds u64"))
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Continuation, &receipt))?;
        receipt.continuation_retained_bytes = next
            .as_ref()
            .map_or(0, TypedScanContinuation::retained_bytes)
            .try_into()
            .map_err(|_| StableError::new("TYPED_SCAN_LIMIT", "continuation retention exceeds u64"))
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Continuation, &receipt))?;
        receipt.continuation_id_bytes = next
            .as_ref()
            .map_or(0, TypedScanContinuation::id_bytes)
            .try_into()
            .map_err(|_| StableError::new("TYPED_SCAN_LIMIT", "continuation ID bytes exceed u64"))
            .map_err(|error| scan_failure(error, TypedSnapshotScanPhase::Continuation, &receipt))?;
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

fn scan_failure(
    error: StableError,
    phase: TypedSnapshotScanPhase,
    receipt: &TypedSnapshotScanReceipt,
) -> TypedSnapshotScanFailure {
    TypedSnapshotScanFailure {
        error,
        phase,
        receipt: Box::new(receipt.clone()),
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
