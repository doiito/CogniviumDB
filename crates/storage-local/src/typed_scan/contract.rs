use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{Deadline, MemoryReservation, Result, StableError};
use cognivium_storage_api::{SnapshotRow, StorageReadReceipt};
use cognivium_storage_columnar::{
    PhysicalIdRangeVisitReceipt, TypedColumnSelection, TypedPhysicalCandidateRangeReceipt,
    TypedPhysicalCandidateReceipt, TypedPredicate,
};

#[derive(Debug, Clone)]
pub struct TypedSnapshotScanRequest {
    pub selection: TypedColumnSelection,
    pub predicate: TypedPredicate,
    pub max_physical_candidates: usize,
    pub max_candidate_id_bytes: usize,
    pub max_unique_candidates: usize,
    pub point_batch_rows: usize,
    pub max_authority_materialized_bytes: usize,
    pub max_projector_memory_bytes: usize,
    pub max_result_rows: usize,
    pub max_result_bytes: usize,
    pub deadline: Option<Deadline>,
    pub observer: Option<ReadOperationObserver>,
}

impl TypedSnapshotScanRequest {
    pub fn validate(
        &self,
        max_point_batch_rows: usize,
        max_point_batch_materialized_bytes: usize,
    ) -> Result<()> {
        if self.selection.kind != self.predicate.kind()
            || self.max_physical_candidates == 0
            || self.max_candidate_id_bytes == 0
            || self.max_unique_candidates == 0
            || self.max_unique_candidates > self.max_physical_candidates
            || self.point_batch_rows == 0
            || self.point_batch_rows > max_point_batch_rows
            || self.max_authority_materialized_bytes == 0
            || self.max_authority_materialized_bytes > max_point_batch_materialized_bytes
            || self.max_projector_memory_bytes == 0
            || self.max_result_rows == 0
            || self.max_result_rows > self.max_unique_candidates
            || self.max_result_bytes == 0
            || self.max_result_bytes > self.max_authority_materialized_bytes
        {
            return Err(StableError::new(
                "INVALID_TYPED_SCAN",
                "typed snapshot scan limits or predicate kind are invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypedSnapshotScanReceipt {
    pub eligible_bases: u64,
    pub unavailable_bases: u64,
    pub eligible_runs: u64,
    pub unavailable_runs: u64,
    pub delta_rows_considered: u64,
    pub schema_pruned_file_rows: u64,
    pub schema_pruned_delta_rows: u64,
    pub schema_summary_pruned_file_groups: u64,
    pub schema_summary_pruned_file_rows: u64,
    pub groups_considered: u64,
    pub groups_pruned_by_statistics: u64,
    pub groups_evaluated: u64,
    pub groups_requiring_fallback: u64,
    pub typed_rows_tested: u64,
    pub typed_rows_matched: u64,
    pub typed_statistics_read_calls: u64,
    pub typed_statistics_read_bytes: u64,
    pub typed_value_read_calls: u64,
    pub typed_value_read_bytes: u64,
    pub authority_header_read_calls: u64,
    pub authority_header_read_bytes: u64,
    pub cursor_skipped_file_groups: u64,
    pub cursor_skipped_file_rows: u64,
    pub cursor_skipped_delta_boundary_versions: u64,
    pub candidate_lookahead: u64,
    pub candidate_source_early_stops: u64,
    pub candidate_window_capacity: u64,
    pub physical_candidates: u64,
    pub fallback_candidates: u64,
    pub unique_candidates: u64,
    pub fallback_unique_candidates: u64,
    pub point_resolved_winners: u64,
    pub fallback_winners: u64,
    pub projected_winners: u64,
    pub predicate_evaluations: u64,
    pub matched_winners: u64,
    pub candidate_admitted_bytes: u64,
    pub candidate_retained_bytes: u64,
    pub authority_materialized_bytes: u64,
    pub maximum_projector_memory_bytes: u64,
    pub result_bytes: u64,
    pub resolve_admitted_bytes: u64,
    pub continuation_admitted_bytes: u64,
    pub continuation_retained_bytes: u64,
    pub continuation_id_bytes: u64,
    pub has_more: bool,
    pub candidate_source: ReadOperationReceipt,
    pub authority: StorageReadReceipt,
}

impl TypedSnapshotScanReceipt {
    pub(crate) fn record_typed(&mut self, receipt: TypedPhysicalCandidateReceipt) {
        let predicate = receipt.predicate;
        self.groups_considered = self
            .groups_considered
            .saturating_add(predicate.groups_considered);
        self.groups_pruned_by_statistics = self
            .groups_pruned_by_statistics
            .saturating_add(predicate.groups_pruned_by_statistics);
        self.groups_evaluated = self
            .groups_evaluated
            .saturating_add(predicate.groups_evaluated);
        self.groups_requiring_fallback = self
            .groups_requiring_fallback
            .saturating_add(predicate.groups_requiring_fallback);
        self.typed_rows_tested = self.typed_rows_tested.saturating_add(predicate.rows_tested);
        self.typed_rows_matched = self
            .typed_rows_matched
            .saturating_add(predicate.rows_matched);
        self.typed_statistics_read_calls = self
            .typed_statistics_read_calls
            .saturating_add(predicate.statistics_read_calls);
        self.typed_statistics_read_bytes = self
            .typed_statistics_read_bytes
            .saturating_add(predicate.statistics_read_bytes);
        self.typed_value_read_calls = self
            .typed_value_read_calls
            .saturating_add(predicate.value.value_read_calls);
        self.typed_value_read_bytes = self
            .typed_value_read_bytes
            .saturating_add(predicate.value.value_read_bytes);
        self.physical_candidates = self
            .physical_candidates
            .saturating_add(receipt.physical_candidates);
        self.fallback_candidates = self
            .fallback_candidates
            .saturating_add(receipt.fallback_candidates);
        self.schema_pruned_file_rows = self
            .schema_pruned_file_rows
            .saturating_add(receipt.schema_pruned_rows);
        self.schema_summary_pruned_file_groups = self
            .schema_summary_pruned_file_groups
            .saturating_add(receipt.summary_pruned_groups);
        self.schema_summary_pruned_file_rows = self
            .schema_summary_pruned_file_rows
            .saturating_add(receipt.summary_pruned_rows);
        self.record_headers(receipt.authority);
        merge_read(&mut self.candidate_source, predicate.statistics_source);
        merge_read(&mut self.candidate_source, predicate.value.source);
        merge_read(&mut self.candidate_source, receipt.authority.source);
    }

    pub(crate) fn record_fallback_visit(
        &mut self,
        receipt: cognivium_storage_columnar::PhysicalIdVisitReceipt,
    ) {
        self.physical_candidates = self
            .physical_candidates
            .saturating_add(receipt.physical_candidates);
        self.fallback_candidates = self
            .fallback_candidates
            .saturating_add(receipt.physical_candidates);
        self.schema_pruned_file_rows = self
            .schema_pruned_file_rows
            .saturating_add(receipt.schema_pruned_rows);
        self.schema_summary_pruned_file_groups = self
            .schema_summary_pruned_file_groups
            .saturating_add(receipt.summary_pruned_groups);
        self.schema_summary_pruned_file_rows = self
            .schema_summary_pruned_file_rows
            .saturating_add(receipt.summary_pruned_rows);
        self.record_headers(receipt.authority);
        merge_read(&mut self.candidate_source, receipt.authority.source);
    }

    pub(crate) fn record_typed_range(&mut self, receipt: TypedPhysicalCandidateRangeReceipt) {
        self.cursor_skipped_file_groups = self
            .cursor_skipped_file_groups
            .saturating_add(receipt.cursor_skipped_groups);
        self.cursor_skipped_file_rows = self
            .cursor_skipped_file_rows
            .saturating_add(receipt.cursor_skipped_rows);
        self.candidate_lookahead = self
            .candidate_lookahead
            .saturating_add(receipt.lookahead_candidates);
        self.record_typed(receipt.candidate);
    }

    pub(crate) fn record_fallback_range(&mut self, receipt: PhysicalIdRangeVisitReceipt) {
        self.cursor_skipped_file_groups = self
            .cursor_skipped_file_groups
            .saturating_add(receipt.cursor_skipped_groups);
        self.cursor_skipped_file_rows = self
            .cursor_skipped_file_rows
            .saturating_add(receipt.cursor_skipped_rows);
        self.candidate_lookahead = self
            .candidate_lookahead
            .saturating_add(receipt.lookahead_candidates);
        self.record_fallback_visit(receipt.visit);
    }

    fn record_headers(&mut self, receipt: cognivium_storage_columnar::LazyReadOperationReceipt) {
        self.authority_header_read_calls = self
            .authority_header_read_calls
            .saturating_add(receipt.lazy.metadata_read_calls);
        self.authority_header_read_bytes = self
            .authority_header_read_bytes
            .saturating_add(receipt.lazy.metadata_read_bytes);
    }
}

#[derive(Debug)]
pub struct TypedSnapshotScanResult {
    pub rows: Vec<SnapshotRow>,
    pub receipt: TypedSnapshotScanReceipt,
    pub(crate) _result_memory: MemoryReservation,
}

#[derive(Debug)]
pub struct TypedSnapshotScanPageResult {
    pub rows: Vec<SnapshotRow>,
    pub receipt: TypedSnapshotScanReceipt,
    pub next: Option<super::TypedScanContinuation>,
    pub(crate) _result_memory: MemoryReservation,
}

pub(crate) fn merge_read(target: &mut ReadOperationReceipt, source: ReadOperationReceipt) {
    target.resident_calls = target.resident_calls.saturating_add(source.resident_calls);
    target.resident_bytes = target.resident_bytes.saturating_add(source.resident_bytes);
    target.source_calls = target.source_calls.saturating_add(source.source_calls);
    target.source_requested_bytes = target
        .source_requested_bytes
        .saturating_add(source.source_requested_bytes);
    target.source_completed_bytes = target
        .source_completed_bytes
        .saturating_add(source.source_completed_bytes);
    target.source_errors = target.source_errors.saturating_add(source.source_errors);
    target.backend = match (target.backend, source.backend) {
        (Some(left), Some(right)) => Some(cognivium_common::positioned_io::PositionedReadReceipt {
            backend_calls: left.backend_calls.saturating_add(right.backend_calls),
            bytes: left.bytes.saturating_add(right.bytes),
            interrupts: left.interrupts.saturating_add(right.interrupts),
            short_progress: left.short_progress.saturating_add(right.short_progress),
        }),
        _ => None,
    };
}
