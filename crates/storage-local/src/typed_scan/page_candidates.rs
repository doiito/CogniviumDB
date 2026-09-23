use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{
    CandidateVisitControl, PhysicalCandidateKind, TypedPredicateScanRequest, TypedSourceFilter,
};
use cognivium_types::{CommitSeq, ResourceId};

use crate::manifest::TypedProjectionEligibility;
use crate::metadata_io::MetadataMemoryPool;
use crate::read_view::FileReadView;

use super::candidates::{CandidateEntry, CandidateSet, admission_bytes, map_source_limit, to_u64};
use super::contract::{TypedSnapshotScanReceipt, TypedSnapshotScanRequest};

pub(crate) struct CandidateWindow {
    pub set: CandidateSet,
    pub has_more: bool,
}

pub(crate) struct CollectContext<'a> {
    pub files: &'a FileReadView,
    pub delta: &'a cognivium_storage_delta::DeltaSnapshot,
    pub snapshot: CommitSeq,
    pub request: &'a TypedSnapshotScanRequest,
    pub source_filter: &'a TypedSourceFilter,
    pub after: Option<&'a ResourceId>,
    pub memory: &'a MetadataMemoryPool,
    pub observer: &'a ReadOperationObserver,
}

pub(crate) fn collect(
    context: CollectContext<'_>,
    receipt: &mut TypedSnapshotScanReceipt,
) -> Result<CandidateWindow> {
    let CollectContext {
        files,
        delta,
        snapshot,
        request,
        source_filter,
        after,
        memory,
        observer,
    } = context;
    let capacity = request
        .max_unique_candidates
        .checked_add(1)
        .ok_or_else(|| limit("typed page lookahead capacity overflows"))?;
    let admitted_bytes = admission_bytes(
        capacity,
        request.max_candidate_id_bytes,
        request.point_batch_rows,
    )?;
    let reservation = memory.reserve(admitted_bytes)?;
    let mut collector = WindowCollector::new(
        capacity,
        request.max_candidate_id_bytes,
        request.max_physical_candidates,
    )?;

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
        let remaining = collector.remaining_physical()?;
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
                    remaining,
                )?
                .with_deadline(request.deadline);
                let physical_before = collector.physical;
                let source = reader
                    .visit_typed_physical_candidates_after_observed(
                        &physical,
                        after,
                        observer,
                        &mut |id, kind| {
                            collector.offer(id, kind == PhysicalCandidateKind::Fallback)
                        },
                    )
                    .map_err(map_source_limit)?;
                collector.verify_source_physical(
                    physical_before,
                    source.candidate.physical_candidates,
                )?;
                if !source.exhausted {
                    collector.source_stops = collector.source_stops.saturating_add(1);
                }
                receipt.record_typed_range(source);
            }
            TypedProjectionEligibility::Unavailable => {
                if is_base {
                    receipt.unavailable_bases = receipt.unavailable_bases.saturating_add(1);
                } else {
                    receipt.unavailable_runs = receipt.unavailable_runs.saturating_add(1);
                }
                let physical_before = collector.physical;
                let source = reader
                    .visit_schema_physical_resource_ids_after_observed(
                        source_filter,
                        remaining,
                        after,
                        request.deadline,
                        observer,
                        &mut |id, _| collector.offer(id, true),
                    )
                    .map_err(map_source_limit)?;
                collector
                    .verify_source_physical(physical_before, source.visit.physical_candidates)?;
                if !source.exhausted {
                    collector.source_stops = collector.source_stops.saturating_add(1);
                }
                receipt.record_fallback_range(source);
            }
        }
    }

    let mut delta_cursor = match after {
        Some(after) => delta.cursor_from(after),
        None => delta.cursor(),
    };
    for row in &mut delta_cursor {
        if let Some(deadline) = request.deadline {
            deadline.check()?;
        }
        if after.is_some_and(|after| &row.resource_id <= after) {
            receipt.cursor_skipped_delta_boundary_versions = receipt
                .cursor_skipped_delta_boundary_versions
                .saturating_add(1);
            continue;
        }
        receipt.delta_rows_considered = receipt.delta_rows_considered.saturating_add(1);
        if row.commit_seq <= snapshot {
            if request
                .selection
                .accepts_source(&row.type_url, row.schema_version)
            {
                match collector.offer(&row.resource_id, true)? {
                    CandidateVisitControl::Continue => {
                        receipt.physical_candidates = receipt.physical_candidates.saturating_add(1);
                        receipt.fallback_candidates = receipt.fallback_candidates.saturating_add(1);
                    }
                    CandidateVisitControl::Stop => {
                        collector.source_stops = collector.source_stops.saturating_add(1);
                        receipt.candidate_lookahead = receipt.candidate_lookahead.saturating_add(1);
                        break;
                    }
                }
            } else {
                receipt.schema_pruned_delta_rows =
                    receipt.schema_pruned_delta_rows.saturating_add(1);
            }
        }
    }

    let has_more = collector.entries.len() > request.max_unique_candidates;
    if has_more {
        let removed = collector
            .entries
            .pop()
            .ok_or_else(|| limit("typed page lookahead entry disappeared"))?;
        collector.id_bytes = collector
            .id_bytes
            .saturating_sub(removed.id.allocation_bytes());
        receipt.candidate_lookahead = receipt.candidate_lookahead.saturating_add(1);
    }
    let retained_bytes = collector
        .entries
        .capacity()
        .checked_mul(std::mem::size_of::<CandidateEntry>())
        .and_then(|bytes| bytes.checked_add(collector.id_bytes))
        .ok_or_else(|| limit("typed retained page candidate size overflows"))?;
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
    receipt.candidate_window_capacity = to_u64(capacity)?;
    receipt.candidate_source_early_stops = collector.source_stops;
    receipt.has_more = has_more;
    Ok(CandidateWindow {
        set: CandidateSet {
            entries: collector.entries,
            _memory: reservation,
        },
        has_more,
    })
}

struct WindowCollector {
    entries: Vec<CandidateEntry>,
    capacity: usize,
    maximum_id_bytes: usize,
    id_bytes: usize,
    maximum_physical: usize,
    physical: usize,
    source_stops: u64,
}

impl WindowCollector {
    fn new(capacity: usize, maximum_id_bytes: usize, maximum_physical: usize) -> Result<Self> {
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(capacity)
            .map_err(|_| limit("typed page candidate allocation failed"))?;
        Ok(Self {
            entries,
            capacity,
            maximum_id_bytes,
            id_bytes: 0,
            maximum_physical,
            physical: 0,
            source_stops: 0,
        })
    }

    fn remaining_physical(&self) -> Result<usize> {
        let remaining = self.maximum_physical.saturating_sub(self.physical);
        Ok(remaining.max(1))
    }

    fn verify_source_physical(&self, before: usize, count: u64) -> Result<()> {
        let count = usize::try_from(count)
            .map_err(|_| limit("typed physical candidate count exceeds address space"))?;
        if self.physical.saturating_sub(before) != count {
            return Err(StableError::new(
                "TYPED_SCAN_CORRUPT",
                "typed source candidate receipt disagrees with the page collector",
            ));
        }
        Ok(())
    }

    fn offer(&mut self, id: &ResourceId, fallback: bool) -> Result<CandidateVisitControl> {
        match self.entries.binary_search_by(|entry| entry.id.cmp(id)) {
            Ok(index) => {
                self.consume_physical()?;
                self.entries[index].fallback |= fallback;
                Ok(CandidateVisitControl::Continue)
            }
            Err(index) if self.entries.len() < self.capacity => {
                self.consume_physical()?;
                self.insert(index, id, fallback)?;
                Ok(CandidateVisitControl::Continue)
            }
            Err(index) if index < self.entries.len() => {
                self.consume_physical()?;
                let removed = self
                    .entries
                    .pop()
                    .ok_or_else(|| limit("typed candidate eviction failed"))?;
                self.id_bytes = self.id_bytes.saturating_sub(removed.id.allocation_bytes());
                self.insert(index, id, fallback)?;
                Ok(CandidateVisitControl::Continue)
            }
            Err(_) => Ok(CandidateVisitControl::Stop),
        }
    }

    fn consume_physical(&mut self) -> Result<()> {
        if self.physical == self.maximum_physical {
            return Err(limit("typed physical candidate limit exceeded"));
        }
        self.physical = self
            .physical
            .checked_add(1)
            .ok_or_else(|| limit("typed physical candidate count overflows"))?;
        Ok(())
    }

    fn insert(&mut self, index: usize, id: &ResourceId, fallback: bool) -> Result<()> {
        if id.as_str().len() > self.maximum_id_bytes.saturating_sub(self.id_bytes) {
            return Err(limit("typed page candidate ID byte limit exceeded"));
        }
        let owned = id.clone();
        let next_bytes = self
            .id_bytes
            .checked_add(owned.allocation_bytes())
            .ok_or_else(|| limit("typed page candidate ID bytes overflow"))?;
        if next_bytes > self.maximum_id_bytes {
            return Err(limit("typed page candidate ID byte limit exceeded"));
        }
        self.entries.insert(
            index,
            CandidateEntry {
                id: owned,
                fallback,
            },
        );
        self.id_bytes = next_bytes;
        Ok(())
    }
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("TYPED_SCAN_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: &str) -> ResourceId {
        ResourceId::parse(value).unwrap()
    }

    #[test]
    fn bounded_top_k_accepts_later_sources_with_smaller_ids() {
        let mut collector = WindowCollector::new(3, 128, 32).unwrap();
        for value in ["d", "e", "f", "a", "b", "c"] {
            assert_eq!(
                collector.offer(&id(value), false).unwrap(),
                CandidateVisitControl::Continue
            );
        }
        assert_eq!(
            collector
                .entries
                .iter()
                .map(|entry| entry.id.as_str())
                .collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(
            collector.offer(&id("z"), false).unwrap(),
            CandidateVisitControl::Stop
        );
        assert_eq!(collector.physical, 6);
    }

    #[test]
    fn duplicate_origins_merge_and_irrelevant_lookahead_needs_no_budget() {
        let mut collector = WindowCollector::new(2, 128, 3).unwrap();
        assert_eq!(
            collector.offer(&id("a"), false).unwrap(),
            CandidateVisitControl::Continue
        );
        assert_eq!(
            collector.offer(&id("a"), true).unwrap(),
            CandidateVisitControl::Continue
        );
        assert!(collector.entries[0].fallback);
        assert_eq!(
            collector.offer(&id("z"), false).unwrap(),
            CandidateVisitControl::Continue
        );
        assert_eq!(
            collector.offer(&id("zz"), false).unwrap(),
            CandidateVisitControl::Stop
        );
        assert_eq!(
            collector.offer(&id("b"), false).unwrap_err().code,
            "TYPED_SCAN_LIMIT"
        );
    }
}
