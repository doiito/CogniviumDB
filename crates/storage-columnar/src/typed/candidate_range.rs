use cognivium_common::positioned_io::PositionedReadReceipt;
use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{Deadline, Result, StableError};
use cognivium_types::ResourceId;

use crate::{LazyReadOperationObserver, SegmentReader};

use super::{
    PhysicalCandidateKind, PhysicalIdVisitReceipt, TypedPhysicalCandidateReceipt,
    TypedPredicateGroupState, TypedPredicateScanReceipt, TypedPredicateScanRequest,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateVisitControl {
    Continue,
    Stop,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypedPhysicalCandidateRangeReceipt {
    pub candidate: TypedPhysicalCandidateReceipt,
    pub cursor_skipped_groups: u64,
    pub cursor_skipped_rows: u64,
    pub lookahead_candidates: u64,
    pub exhausted: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhysicalIdRangeVisitReceipt {
    pub visit: PhysicalIdVisitReceipt,
    pub cursor_skipped_groups: u64,
    pub cursor_skipped_rows: u64,
    pub lookahead_candidates: u64,
    pub exhausted: bool,
}

pub(crate) fn visit_typed_physical_candidates_after(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
    after: Option<&ResourceId>,
    parent_observer: Option<&ReadOperationObserver>,
    visitor: &mut dyn FnMut(&ResourceId, PhysicalCandidateKind) -> Result<CandidateVisitControl>,
) -> Result<TypedPhysicalCandidateRangeReceipt> {
    let start = first_group_after(reader, after);
    let (cursor_skipped_groups, cursor_skipped_rows) = skipped(reader, start)?;
    let source_scope = parent_observer.map_or_else(
        ReadOperationObserver::isolated_scope,
        ReadOperationObserver::child_scope,
    );
    let authority = LazyReadOperationObserver::with_source(source_scope.observer().clone());
    let mut receipt = TypedPhysicalCandidateRangeReceipt {
        cursor_skipped_groups,
        cursor_skipped_rows,
        ..TypedPhysicalCandidateRangeReceipt::default()
    };
    let mut candidates = 0usize;

    for group in &reader.groups[start..] {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        let group_request = TypedPredicateScanRequest::new(
            request.selection.clone(),
            request.predicate.clone(),
            group.row_count,
        )?
        .with_deadline(request.deadline);
        let mut predicate = super::scan_physical_predicate(
            reader.source.as_ref(),
            reader.region_start,
            std::slice::from_ref(group),
            &reader.limits,
            reader.codec_registry.as_ref(),
            reader.decoded_groups.read_memory(),
            &group_request,
            Some(source_scope.observer()),
        )?;
        merge_predicate_receipt(&mut receipt.candidate.predicate, predicate.receipt);
        let mapped = predicate
            .groups
            .pop()
            .ok_or_else(|| corrupt("typed range predicate omitted its group"))?;
        if !predicate.groups.is_empty()
            || mapped.first_row != group.first_row
            || mapped.row_count != group.row_count
        {
            return Err(corrupt("typed range predicate group identity changed"));
        }
        let selected = match mapped.state {
            TypedPredicateGroupState::MatchedOrdinals(ordinals) if ordinals.is_empty() => continue,
            TypedPredicateGroupState::PrunedByStatistics => continue,
            TypedPredicateGroupState::MatchedOrdinals(ordinals) => Some(ordinals),
            TypedPredicateGroupState::FallbackRequired => None,
        };
        if selected.is_none()
            && request
                .selection
                .source_filter()
                .definitely_excluded_by(&group.source_schema_summary)
        {
            receipt.candidate.summary_pruned_groups =
                receipt.candidate.summary_pruned_groups.saturating_add(1);
            receipt.candidate.summary_pruned_rows = receipt
                .candidate
                .summary_pruned_rows
                .saturating_add(to_u64(group.row_count)?);
            receipt.candidate.schema_pruned_rows = receipt
                .candidate
                .schema_pruned_rows
                .saturating_add(to_u64(group.row_count)?);
            continue;
        }
        let rows = reader.lazy_group(group, Some(&authority))?;
        if rows.len() != group.row_count {
            return Err(corrupt("authority metadata row count changed"));
        }
        match selected {
            Some(ordinals) => {
                let mut previous = None;
                for ordinal in ordinals {
                    let ordinal = usize::try_from(ordinal)
                        .map_err(|_| corrupt("typed physical ordinal exceeds address space"))?;
                    if previous.is_some_and(|value| value >= ordinal) {
                        return Err(corrupt("typed physical ordinals are not strictly ordered"));
                    }
                    let row = rows
                        .get(ordinal)
                        .ok_or_else(|| corrupt("typed physical ordinal is outside its group"))?;
                    previous = Some(ordinal);
                    if is_before_or_equal(&row.header().resource_id, after) {
                        continue;
                    }
                    if offer(
                        &row.header().resource_id,
                        PhysicalCandidateKind::TypedMatch,
                        request.max_candidate_rows,
                        &mut candidates,
                        visitor,
                    )? == CandidateVisitControl::Stop
                    {
                        receipt.lookahead_candidates =
                            receipt.lookahead_candidates.saturating_add(1);
                        return finish_typed(receipt, authority, candidates, false);
                    }
                    receipt.candidate.matched_candidates =
                        receipt.candidate.matched_candidates.saturating_add(1);
                }
            }
            None => {
                for row in rows.iter() {
                    let header = row.header();
                    if is_before_or_equal(&header.resource_id, after) {
                        continue;
                    }
                    if !request
                        .selection
                        .accepts_source(&header.type_url, header.schema_version)
                    {
                        receipt.candidate.schema_pruned_rows =
                            receipt.candidate.schema_pruned_rows.saturating_add(1);
                        continue;
                    }
                    if offer(
                        &header.resource_id,
                        PhysicalCandidateKind::Fallback,
                        request.max_candidate_rows,
                        &mut candidates,
                        visitor,
                    )? == CandidateVisitControl::Stop
                    {
                        receipt.lookahead_candidates =
                            receipt.lookahead_candidates.saturating_add(1);
                        return finish_typed(receipt, authority, candidates, false);
                    }
                    receipt.candidate.fallback_candidates =
                        receipt.candidate.fallback_candidates.saturating_add(1);
                }
            }
        }
    }
    finish_typed(receipt, authority, candidates, true)
}

pub(crate) fn visit_schema_physical_resource_ids_after(
    reader: &SegmentReader,
    filter: &super::TypedSourceFilter,
    max_candidate_rows: usize,
    after: Option<&ResourceId>,
    deadline: Option<Deadline>,
    parent_observer: Option<&ReadOperationObserver>,
    visitor: &mut dyn FnMut(&ResourceId, PhysicalCandidateKind) -> Result<CandidateVisitControl>,
) -> Result<PhysicalIdRangeVisitReceipt> {
    if max_candidate_rows == 0 {
        return Err(limit(
            "physical ResourceID range visit has a zero row limit",
        ));
    }
    let start = first_group_after(reader, after);
    let (cursor_skipped_groups, cursor_skipped_rows) = skipped(reader, start)?;
    let source_scope = parent_observer.map_or_else(
        ReadOperationObserver::isolated_scope,
        ReadOperationObserver::child_scope,
    );
    let authority = LazyReadOperationObserver::with_source(source_scope.observer().clone());
    let mut receipt = PhysicalIdRangeVisitReceipt {
        cursor_skipped_groups,
        cursor_skipped_rows,
        ..PhysicalIdRangeVisitReceipt::default()
    };
    let mut candidates = 0usize;
    for group in &reader.groups[start..] {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        if filter.definitely_excluded_by(&group.source_schema_summary) {
            receipt.visit.summary_pruned_groups =
                receipt.visit.summary_pruned_groups.saturating_add(1);
            receipt.visit.summary_pruned_rows = receipt
                .visit
                .summary_pruned_rows
                .saturating_add(to_u64(group.row_count)?);
            receipt.visit.schema_pruned_rows = receipt
                .visit
                .schema_pruned_rows
                .saturating_add(to_u64(group.row_count)?);
            continue;
        }
        let rows = reader.lazy_group(group, Some(&authority))?;
        if rows.len() != group.row_count {
            return Err(corrupt("authority metadata row count changed"));
        }
        for row in rows.iter() {
            let header = row.header();
            if is_before_or_equal(&header.resource_id, after) {
                continue;
            }
            if !filter.accepts(&header.type_url, header.schema_version) {
                receipt.visit.schema_pruned_rows =
                    receipt.visit.schema_pruned_rows.saturating_add(1);
                continue;
            }
            if offer(
                &header.resource_id,
                PhysicalCandidateKind::Fallback,
                max_candidate_rows,
                &mut candidates,
                visitor,
            )? == CandidateVisitControl::Stop
            {
                receipt.lookahead_candidates = receipt.lookahead_candidates.saturating_add(1);
                receipt.visit.authority = authority.receipt();
                receipt.visit.physical_candidates = to_u64(candidates)?;
                receipt.exhausted = false;
                return Ok(receipt);
            }
        }
    }
    receipt.visit.authority = authority.receipt();
    receipt.visit.physical_candidates = to_u64(candidates)?;
    receipt.exhausted = true;
    Ok(receipt)
}

fn offer(
    id: &ResourceId,
    kind: PhysicalCandidateKind,
    maximum: usize,
    candidates: &mut usize,
    visitor: &mut dyn FnMut(&ResourceId, PhysicalCandidateKind) -> Result<CandidateVisitControl>,
) -> Result<CandidateVisitControl> {
    let control = visitor(id, kind)?;
    if control == CandidateVisitControl::Stop {
        return Ok(control);
    }
    if *candidates == maximum {
        return Err(limit("typed physical candidate range limit exceeded"));
    }
    *candidates = candidates
        .checked_add(1)
        .ok_or_else(|| limit("typed physical candidate range count overflows"))?;
    Ok(control)
}

fn first_group_after(reader: &SegmentReader, after: Option<&ResourceId>) -> usize {
    after.map_or(0, |after| {
        reader
            .groups
            .partition_point(|group| group.max_id.as_str() <= after.as_str())
    })
}

fn skipped(reader: &SegmentReader, start: usize) -> Result<(u64, u64)> {
    let rows = reader.groups[..start]
        .iter()
        .try_fold(0usize, |total, group| total.checked_add(group.row_count))
        .ok_or_else(|| limit("typed cursor skipped row count overflows"))?;
    Ok((to_u64(start)?, to_u64(rows)?))
}

fn is_before_or_equal(id: &ResourceId, after: Option<&ResourceId>) -> bool {
    after.is_some_and(|after| id <= after)
}

fn finish_typed(
    mut receipt: TypedPhysicalCandidateRangeReceipt,
    authority: LazyReadOperationObserver,
    candidates: usize,
    exhausted: bool,
) -> Result<TypedPhysicalCandidateRangeReceipt> {
    receipt.candidate.authority = authority.receipt();
    receipt.candidate.physical_candidates = to_u64(candidates)?;
    receipt.exhausted = exhausted;
    Ok(receipt)
}

fn merge_predicate_receipt(
    target: &mut TypedPredicateScanReceipt,
    source: TypedPredicateScanReceipt,
) {
    target.groups_considered = target
        .groups_considered
        .saturating_add(source.groups_considered);
    target.groups_pruned_by_statistics = target
        .groups_pruned_by_statistics
        .saturating_add(source.groups_pruned_by_statistics);
    target.groups_evaluated = target
        .groups_evaluated
        .saturating_add(source.groups_evaluated);
    target.groups_requiring_fallback = target
        .groups_requiring_fallback
        .saturating_add(source.groups_requiring_fallback);
    target.rows_tested = target.rows_tested.saturating_add(source.rows_tested);
    target.rows_matched = target.rows_matched.saturating_add(source.rows_matched);
    target.statistics_read_calls = target
        .statistics_read_calls
        .saturating_add(source.statistics_read_calls);
    target.statistics_read_bytes = target
        .statistics_read_bytes
        .saturating_add(source.statistics_read_bytes);
    target.maximum_statistics_decode_admitted_bytes = target
        .maximum_statistics_decode_admitted_bytes
        .max(source.maximum_statistics_decode_admitted_bytes);
    target.maximum_candidate_admitted_bytes = target
        .maximum_candidate_admitted_bytes
        .max(source.maximum_candidate_admitted_bytes);
    target.retained_candidate_bytes = target
        .retained_candidate_bytes
        .max(source.retained_candidate_bytes);
    merge_column_receipt(&mut target.value, source.value);
    merge_source_receipt(&mut target.statistics_source, source.statistics_source);
}

fn merge_column_receipt(
    target: &mut super::TypedColumnReadReceipt,
    source: super::TypedColumnReadReceipt,
) {
    target.groups_considered = target
        .groups_considered
        .saturating_add(source.groups_considered);
    target.groups_projected = target
        .groups_projected
        .saturating_add(source.groups_projected);
    target.groups_requiring_fallback = target
        .groups_requiring_fallback
        .saturating_add(source.groups_requiring_fallback);
    target.coalesced_pack_groups = target
        .coalesced_pack_groups
        .saturating_add(source.coalesced_pack_groups);
    target.fragmented_pack_groups = target
        .fragmented_pack_groups
        .saturating_add(source.fragmented_pack_groups);
    target.coalesced_extra_read_bytes = target
        .coalesced_extra_read_bytes
        .saturating_add(source.coalesced_extra_read_bytes);
    target.pack_read_calls = target
        .pack_read_calls
        .saturating_add(source.pack_read_calls);
    target.pack_read_bytes = target
        .pack_read_bytes
        .saturating_add(source.pack_read_bytes);
    target.directory_read_calls = target
        .directory_read_calls
        .saturating_add(source.directory_read_calls);
    target.directory_read_bytes = target
        .directory_read_bytes
        .saturating_add(source.directory_read_bytes);
    target.value_read_calls = target
        .value_read_calls
        .saturating_add(source.value_read_calls);
    target.value_read_bytes = target
        .value_read_bytes
        .saturating_add(source.value_read_bytes);
    target.legacy_full_pack_groups = target
        .legacy_full_pack_groups
        .saturating_add(source.legacy_full_pack_groups);
    target.legacy_full_pack_bytes = target
        .legacy_full_pack_bytes
        .saturating_add(source.legacy_full_pack_bytes);
    target.decoded_values = target.decoded_values.saturating_add(source.decoded_values);
    target.maximum_decode_admitted_bytes = target
        .maximum_decode_admitted_bytes
        .max(source.maximum_decode_admitted_bytes);
    merge_source_receipt(&mut target.source, source.source);
}

fn merge_source_receipt(target: &mut ReadOperationReceipt, source: ReadOperationReceipt) {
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
        (Some(left), Some(right)) => Some(PositionedReadReceipt {
            backend_calls: left.backend_calls.saturating_add(right.backend_calls),
            bytes: left.bytes.saturating_add(right.bytes),
            interrupts: left.interrupts.saturating_add(right.interrupts),
            short_progress: left.short_progress.saturating_add(right.short_progress),
        }),
        _ => None,
    };
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("COLUMNAR_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_PREDICATE_LIMIT", message)
}

fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed candidate range count exceeds u64"))
}
