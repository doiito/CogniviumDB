use cognivium_common::{MemoryReservation, Result, StableError};
use cognivium_storage_columnar::{
    PhysicalCandidateKind, TypedPredicateScanRequest, TypedSourceFilter,
};
use cognivium_types::{CommitSeq, ResourceId};

use crate::manifest::TypedProjectionEligibility;
use crate::metadata_io::MetadataMemoryPool;
use crate::read_view::FileReadView;

use super::contract::{TypedSnapshotScanReceipt, TypedSnapshotScanRequest};

#[derive(Debug)]
pub(crate) struct CandidateEntry {
    pub id: ResourceId,
    pub fallback: bool,
}

#[derive(Debug)]
pub(crate) struct CandidateSet {
    pub entries: Vec<CandidateEntry>,
    pub(crate) _memory: MemoryReservation,
}

pub(crate) fn collect(
    files: &FileReadView,
    delta: &cognivium_storage_delta::DeltaSnapshot,
    snapshot: CommitSeq,
    request: &TypedSnapshotScanRequest,
    source_filter: &TypedSourceFilter,
    memory: &MetadataMemoryPool,
    receipt: &mut TypedSnapshotScanReceipt,
) -> Result<CandidateSet> {
    let admitted_bytes = admission_bytes(
        request.max_physical_candidates,
        request.max_candidate_id_bytes,
        request.point_batch_rows,
    )?;
    let reservation = memory.reserve(admitted_bytes)?;
    let mut collector = Collector {
        entries: Vec::new(),
        maximum_rows: request.max_physical_candidates,
        maximum_id_bytes: request.max_candidate_id_bytes,
        id_bytes: 0,
    };
    collector
        .entries
        .try_reserve_exact(request.max_physical_candidates)
        .map_err(|_| limit("typed candidate allocation failed"))?;

    for ((reader, eligibility), is_base) in files
        .bases
        .iter()
        .zip(&files.typed_projection_bases)
        .map(|(reader, eligibility)| ((reader.as_ref(), eligibility), true))
        .chain(
            files
                .runs
                .iter()
                .zip(&files.typed_projection_runs)
                .map(|(run, eligibility)| ((run.reader(), eligibility), false)),
        )
    {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        let remaining = collector
            .maximum_rows
            .saturating_sub(collector.entries.len());
        match eligibility {
            TypedProjectionEligibility::Eligible => {
                if is_base {
                    receipt.eligible_bases = receipt.eligible_bases.saturating_add(1);
                } else {
                    receipt.eligible_runs = receipt.eligible_runs.saturating_add(1);
                }
                let physical = TypedPredicateScanRequest::new(
                    request.selection.clone(),
                    request.predicate.clone(),
                    remaining.max(1),
                )?
                .with_deadline(request.deadline);
                let source = reader
                    .visit_typed_physical_candidates(&physical, &mut |id, kind| {
                        collector.push(id, kind == PhysicalCandidateKind::Fallback)
                    })
                    .map_err(map_source_limit)?;
                receipt.record_typed(source);
            }
            TypedProjectionEligibility::Unavailable => {
                if is_base {
                    receipt.unavailable_bases = receipt.unavailable_bases.saturating_add(1);
                } else {
                    receipt.unavailable_runs = receipt.unavailable_runs.saturating_add(1);
                }
                let source = reader
                    .visit_schema_physical_resource_ids(
                        source_filter,
                        remaining.max(1),
                        request.deadline,
                        &mut |id, _| collector.push(id, true),
                    )
                    .map_err(map_source_limit)?;
                receipt.record_fallback_visit(source);
            }
        }
    }

    for row in delta.cursor() {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        receipt.delta_rows_considered = receipt.delta_rows_considered.saturating_add(1);
        if row.commit_seq <= snapshot {
            if request
                .selection
                .accepts_source(&row.type_url, row.schema_version)
            {
                collector.push(&row.resource_id, true)?;
                receipt.physical_candidates = receipt.physical_candidates.saturating_add(1);
                receipt.fallback_candidates = receipt.fallback_candidates.saturating_add(1);
            } else {
                receipt.schema_pruned_delta_rows =
                    receipt.schema_pruned_delta_rows.saturating_add(1);
            }
        }
    }
    collector
        .entries
        .sort_unstable_by(|left, right| left.id.cmp(&right.id));
    collector.entries.dedup_by(|current, previous| {
        if current.id == previous.id {
            previous.fallback |= current.fallback;
            true
        } else {
            false
        }
    });
    if collector.entries.len() > request.max_unique_candidates {
        return Err(limit("typed unique candidate limit exceeded"));
    }
    let retained_bytes = collector
        .entries
        .capacity()
        .checked_mul(std::mem::size_of::<CandidateEntry>())
        .and_then(|bytes| {
            collector.entries.iter().try_fold(bytes, |total, entry| {
                total.checked_add(entry.id.allocation_bytes())
            })
        })
        .ok_or_else(|| limit("typed retained candidate size overflows"))?;
    receipt.unique_candidates = to_u64(collector.entries.len())?;
    receipt.fallback_unique_candidates = to_u64(
        collector
            .entries
            .iter()
            .filter(|entry| entry.fallback)
            .count(),
    )?;
    receipt.candidate_admitted_bytes = to_u64(admitted_bytes)?;
    receipt.candidate_retained_bytes = to_u64(retained_bytes)?;
    Ok(CandidateSet {
        entries: collector.entries,
        _memory: reservation,
    })
}

pub(crate) fn admission_bytes(
    physical_candidates: usize,
    candidate_id_bytes: usize,
    point_batch_rows: usize,
) -> Result<usize> {
    physical_candidates
        .checked_mul(std::mem::size_of::<CandidateEntry>())
        .and_then(|slots| slots.checked_add(candidate_id_bytes))
        .and_then(|bytes| {
            point_batch_rows
                .checked_mul(std::mem::size_of::<&ResourceId>())
                .and_then(|scratch| bytes.checked_add(scratch))
        })
        .ok_or_else(|| limit("typed candidate admission size overflows"))
}

struct Collector {
    entries: Vec<CandidateEntry>,
    maximum_rows: usize,
    maximum_id_bytes: usize,
    id_bytes: usize,
}

impl Collector {
    fn push(&mut self, id: &ResourceId, fallback: bool) -> Result<()> {
        if self.entries.len() == self.maximum_rows {
            return Err(limit("typed physical candidate limit exceeded"));
        }
        if id.as_str().len() > self.maximum_id_bytes.saturating_sub(self.id_bytes) {
            return Err(limit("typed candidate ID byte limit exceeded"));
        }
        let owned = id.clone();
        let next_bytes = self
            .id_bytes
            .checked_add(owned.allocation_bytes())
            .ok_or_else(|| limit("typed candidate ID bytes overflow"))?;
        if next_bytes > self.maximum_id_bytes {
            return Err(limit("typed candidate ID byte limit exceeded"));
        }
        self.entries.push(CandidateEntry {
            id: owned,
            fallback,
        });
        self.id_bytes = next_bytes;
        Ok(())
    }
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_SCAN_LIMIT", message)
}

pub(crate) fn map_source_limit(error: StableError) -> StableError {
    if error.code == "TYPED_PREDICATE_LIMIT" {
        limit(error.message)
    } else {
        error
    }
}

pub(crate) fn to_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| limit("typed scan count exceeds u64"))
}
