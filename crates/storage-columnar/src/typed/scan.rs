use cognivium_common::positioned_io::PositionedReadReceipt;
use cognivium_common::read_observer::{ReadOperationObserver, ReadOperationReceipt};
use cognivium_common::{Deadline, MemoryReservation, Result, StableError};

use crate::SegmentReader;
use crate::column_codec::CODEC_TYPED_STATISTICS;
use crate::format_v3::TYPED_STATISTICS_COLUMN_ID;
use crate::model::{ColumnarLimits, GroupMetadata, GroupStorage};
use crate::read_memory::ReadMemoryPool;
use crate::source::{ByteSource, columnar_source_error, read_source_bytes_governed_observed};

use super::{
    MAX_TYPED_FIELDS, TypedColumnGroupState, TypedColumnReadReceipt, TypedColumnSelection,
    TypedPredicate, decode_projection_statistics, projection_statistics_decode_memory_bound,
    read_physical_column, validate_selection,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPredicateScanRequest {
    pub selection: TypedColumnSelection,
    pub predicate: TypedPredicate,
    pub max_candidate_rows: usize,
    pub deadline: Option<Deadline>,
}

impl TypedPredicateScanRequest {
    pub fn new(
        selection: TypedColumnSelection,
        predicate: TypedPredicate,
        max_candidate_rows: usize,
    ) -> Result<Self> {
        let request = Self {
            selection,
            predicate,
            max_candidate_rows,
            deadline: None,
        };
        request.validate_shape(max_candidate_rows)?;
        Ok(request)
    }

    fn validate_shape(&self, maximum: usize) -> Result<()> {
        if self.selection.kind != self.predicate.kind() || maximum == 0 {
            return Err(invalid(
                "typed predicate scan selection, kind or candidate limit is invalid",
            ));
        }
        Ok(())
    }

    pub const fn with_deadline(mut self, deadline: Option<Deadline>) -> Self {
        self.deadline = deadline;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypedPredicateGroupState {
    MatchedOrdinals(Vec<u32>),
    PrunedByStatistics,
    FallbackRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedPredicateGroup {
    pub first_row: usize,
    pub row_count: usize,
    pub state: TypedPredicateGroupState,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TypedPredicateScanReceipt {
    pub groups_considered: u64,
    pub groups_pruned_by_statistics: u64,
    pub groups_evaluated: u64,
    pub groups_requiring_fallback: u64,
    pub rows_tested: u64,
    pub rows_matched: u64,
    pub statistics_read_calls: u64,
    pub statistics_read_bytes: u64,
    pub maximum_statistics_decode_admitted_bytes: u64,
    pub maximum_candidate_admitted_bytes: u64,
    pub retained_candidate_bytes: u64,
    pub statistics_source: ReadOperationReceipt,
    pub value: TypedColumnReadReceipt,
}

#[derive(Debug)]
pub struct TypedPredicateScanResult {
    pub groups: Vec<TypedPredicateGroup>,
    pub receipt: TypedPredicateScanReceipt,
    _decode_memory: Vec<MemoryReservation>,
    _candidate_memory: MemoryReservation,
}

enum ScanTarget<'a> {
    PhysicalOrdinals,
    ResourceCandidates,
    CandidateGroup(&'a GroupMetadata, &'a ReadOperationObserver),
}

pub(crate) fn scan_physical_predicate(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
) -> Result<TypedPredicateScanResult> {
    scan_predicate(reader, request, ScanTarget::PhysicalOrdinals)
}

pub(super) fn scan_candidate_predicate(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
) -> Result<TypedPredicateScanResult> {
    scan_predicate(reader, request, ScanTarget::ResourceCandidates)
}

pub(super) fn scan_candidate_group(
    reader: &SegmentReader,
    group: &GroupMetadata,
    request: &TypedPredicateScanRequest,
    observer: &ReadOperationObserver,
) -> Result<TypedPredicateScanResult> {
    scan_predicate(reader, request, ScanTarget::CandidateGroup(group, observer))
}

fn scan_predicate(
    reader: &SegmentReader,
    request: &TypedPredicateScanRequest,
    target: ScanTarget<'_>,
) -> Result<TypedPredicateScanResult> {
    let (groups, maximum, parent_observer) = match target {
        ScanTarget::PhysicalOrdinals | ScanTarget::ResourceCandidates => {
            (&reader.groups[..], request.max_candidate_rows, None)
        }
        ScanTarget::CandidateGroup(group, observer) => {
            // Page admission limits delivered IDs. Evaluate the whole group
            // first, including ordinals before the cursor and lookahead.
            request.validate_shape(group.row_count)?;
            (std::slice::from_ref(group), group.row_count, Some(observer))
        }
    };
    let source = reader.source.as_ref();
    let region_start = reader.region_start;
    let limits = &reader.limits;
    let codecs = reader.codec_registry.as_ref();
    let memory = reader.decoded_groups.read_memory();
    validate_selection(codecs, &request.selection)?;
    codecs.typed_predicates().validate(&request.predicate)?;
    if maximum > limits.max_rows {
        return Err(limit(
            "typed predicate candidate row limit exceeds the segment limit",
        ));
    }
    let total_rows = groups.iter().try_fold(0usize, |total, group| {
        total
            .checked_add(group.row_count)
            .ok_or_else(|| limit("typed predicate scan row count overflows"))
    })?;
    let admitted_candidates = maximum.min(total_rows);
    let candidate_bytes = admitted_candidates
        .checked_mul(std::mem::size_of::<u32>())
        .ok_or_else(|| limit("typed predicate candidate memory overflows"))?;
    let mut candidate_memory = memory.reserve_lazy_decode(candidate_bytes)?;
    let mut receipt = TypedPredicateScanReceipt {
        maximum_candidate_admitted_bytes: candidate_bytes as u64,
        ..TypedPredicateScanReceipt::default()
    };
    let observer_scope = parent_observer.map_or_else(
        ReadOperationObserver::isolated_scope,
        ReadOperationObserver::child_scope,
    );
    let observer = observer_scope.observer();
    let mut output = Vec::new();
    output
        .try_reserve_exact(groups.len())
        .map_err(|_| limit("typed predicate group result allocation failed"))?;
    let mut decode_memory = Vec::new();
    let mut matched_total = 0usize;
    for group in groups {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        receipt.groups_considered = receipt.groups_considered.saturating_add(1);
        // Only candidate mapping consumes the source proof. Keep the group in
        // its original position so admission and mapping both see the fallback.
        if !matches!(target, ScanTarget::PhysicalOrdinals)
            && request
                .selection
                .source_filter()
                .definitely_excluded_by(group)
        {
            push_fallback(&mut output, &mut receipt, group);
            continue;
        }
        if may_prune_group(
            source,
            region_start,
            group,
            limits,
            codecs,
            memory,
            request,
            observer,
            &mut receipt,
        )? {
            receipt.groups_pruned_by_statistics =
                receipt.groups_pruned_by_statistics.saturating_add(1);
            output.push(TypedPredicateGroup {
                first_row: group.first_row,
                row_count: group.row_count,
                state: TypedPredicateGroupState::PrunedByStatistics,
            });
            continue;
        }
        let mut column = read_physical_column(
            source,
            region_start,
            std::slice::from_ref(group),
            limits,
            codecs,
            memory,
            &request.selection,
            parent_observer,
        )?;
        merge_column_receipt(&mut receipt.value, column.receipt);
        decode_memory.append(&mut column._decode_memory);
        let physical = column
            .groups
            .pop()
            .ok_or_else(|| corrupt("typed predicate column result is missing"))?;
        let values = match physical.state {
            TypedColumnGroupState::Projected(values) => values,
            TypedColumnGroupState::FallbackRequired => {
                push_fallback(&mut output, &mut receipt, group);
                continue;
            }
        };
        let remaining = maximum.saturating_sub(matched_total);
        let mut matches = Vec::new();
        matches
            .try_reserve_exact(values.len().min(remaining))
            .map_err(|_| limit("typed predicate ordinal allocation failed"))?;
        for (ordinal, value) in values.iter().enumerate() {
            if ordinal.is_multiple_of(256)
                && let Some(deadline) = request.deadline
            {
                deadline.check()?;
            }
            receipt.rows_tested = receipt.rows_tested.saturating_add(1);
            if codecs
                .typed_predicates()
                .evaluate(&request.predicate, value.as_ref())?
            {
                if matched_total == maximum {
                    return Err(limit("typed predicate candidate row limit exceeded"));
                }
                matches.push(
                    u32::try_from(ordinal)
                        .map_err(|_| corrupt("typed predicate ordinal exceeds u32"))?,
                );
                matched_total += 1;
                receipt.rows_matched = receipt.rows_matched.saturating_add(1);
            }
        }
        receipt.groups_evaluated = receipt.groups_evaluated.saturating_add(1);
        output.push(TypedPredicateGroup {
            first_row: group.first_row,
            row_count: group.row_count,
            state: TypedPredicateGroupState::MatchedOrdinals(matches),
        });
    }
    let retained_candidate_bytes = matched_total * std::mem::size_of::<u32>();
    candidate_memory
        .shrink(candidate_bytes - retained_candidate_bytes)
        .map_err(|error| corrupt(error.message))?;
    receipt.retained_candidate_bytes = retained_candidate_bytes as u64;
    receipt.statistics_source = observer.receipt();
    Ok(TypedPredicateScanResult {
        groups: output,
        receipt,
        _decode_memory: decode_memory,
        _candidate_memory: candidate_memory,
    })
}

fn push_fallback(
    output: &mut Vec<TypedPredicateGroup>,
    receipt: &mut TypedPredicateScanReceipt,
    group: &GroupMetadata,
) {
    receipt.groups_requiring_fallback = receipt.groups_requiring_fallback.saturating_add(1);
    output.push(TypedPredicateGroup {
        first_row: group.first_row,
        row_count: group.row_count,
        state: TypedPredicateGroupState::FallbackRequired,
    });
}

#[allow(clippy::too_many_arguments)]
fn may_prune_group(
    source: &dyn ByteSource,
    region_start: u64,
    group: &GroupMetadata,
    limits: &ColumnarLimits,
    codecs: &crate::ColumnCodecRegistry,
    memory: &ReadMemoryPool,
    request: &TypedPredicateScanRequest,
    observer: &ReadOperationObserver,
    receipt: &mut TypedPredicateScanReceipt,
) -> Result<bool> {
    let GroupStorage::V3(layout) = &group.storage else {
        return Ok(false);
    };
    let Some(location) = layout
        .columns
        .iter()
        .find(|column| column.column_id == TYPED_STATISTICS_COLUMN_ID)
    else {
        return Ok(false);
    };
    if location.codec_id != CODEC_TYPED_STATISTICS
        || location.logical_values != group.row_count
        || location.range.len() > limits.max_column_bytes
    {
        return Err(corrupt("typed statistics column descriptor is invalid"));
    }
    let physical = region_start
        .checked_add(
            u64::try_from(location.range.start)
                .map_err(|_| corrupt("typed statistics source offset exceeds u64"))?,
        )
        .ok_or_else(|| corrupt("typed statistics source offset overflows"))?;
    let bytes = read_source_bytes_governed_observed(
        source,
        physical,
        location.range.len(),
        memory,
        observer,
    )
    .map_err(columnar_source_error)?;
    receipt.statistics_read_calls = receipt.statistics_read_calls.saturating_add(1);
    receipt.statistics_read_bytes = receipt
        .statistics_read_bytes
        .saturating_add(bytes.len() as u64);
    if cognivium_common::checksum::hash(&bytes) != location.crc32 {
        return Err(corrupt("typed statistics outer checksum is invalid"));
    }
    let decode_bound = projection_statistics_decode_memory_bound(
        &bytes,
        MAX_TYPED_FIELDS,
        limits.max_column_bytes,
    )?;
    let _decode_memory = memory.reserve_lazy_decode(decode_bound)?;
    receipt.maximum_statistics_decode_admitted_bytes = receipt
        .maximum_statistics_decode_admitted_bytes
        .max(decode_bound as u64);
    let statistics = decode_projection_statistics(
        &bytes,
        group.row_count,
        MAX_TYPED_FIELDS,
        limits.max_column_bytes,
    )?;
    if statistics.rows != group.row_count {
        return Err(corrupt("typed statistics row count is inconsistent"));
    }
    let Some(field) = statistics.fields.iter().find(|field| {
        field.schema_id == request.selection.schema_id
            && field.schema_version == request.selection.schema_version
            && field.field_id == request.selection.field_id
    }) else {
        return Ok(false);
    };
    if field.generation != request.selection.generation
        || field.schema_digest != request.selection.schema_digest
        || field.statistics.kind != request.selection.kind
    {
        return Err(corrupt("typed statistics field identity is inconsistent"));
    }
    codecs
        .typed_predicates()
        .may_match(&request.predicate, &field.statistics)
        .map(|may_match| !may_match)
}

fn merge_column_receipt(target: &mut TypedColumnReadReceipt, source: TypedColumnReadReceipt) {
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

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_TYPED_PREDICATE_SCAN", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_PREDICATE_SCAN_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError {
        code: "TYPED_PREDICATE_LIMIT".into(),
        message: message.into(),
        retryable: true,
    }
}
