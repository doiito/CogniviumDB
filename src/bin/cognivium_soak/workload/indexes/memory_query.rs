use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::model::{MemorySearchRequest, MemorySearchResponse, MemoryTextMode};

use super::super::memory_witness::MemoryWitness;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy)]
pub(super) struct MemoryIndexExpectation {
    pub generation: u64,
    pub base_snapshot: u64,
    pub watermark: u64,
}

impl MemoryIndexExpectation {
    pub(super) fn validate_binding(self, head: u64, witness: &MemoryWitness) -> Result<()> {
        if witness.commit_seq == 0
            || witness.commit_seq >= head
            || self.watermark != head
            || self.generation == 0
            || self.base_snapshot > head
        {
            return Err(AppError::corrupt(
                "Memory query evidence is not bound to its durable head",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum MemoryQueryPath {
    FullText(MemoryIndexExpectation),
    Temporal(MemoryIndexExpectation),
    Historical,
}

pub(super) fn request(
    workload: &WorkloadPlan,
    witness: &MemoryWitness,
) -> Result<MemorySearchRequest> {
    let limit = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("Memory oracle result budget exceeds this platform"))?
        .min(1_000);
    let max_candidates = usize::try_from(workload.max_query_scan_rows.min(100_000))
        .map_err(|_| AppError::limit("Memory oracle candidate budget exceeds this platform"))?;
    let request = MemorySearchRequest {
        agent_id: None,
        kinds: vec![witness.kind],
        text: None,
        text_mode: MemoryTextMode::All,
        event_from: Some(witness.event_time),
        event_to: Some(witness.event_end()?),
        snapshot_seq: None,
        effective_at: Some(0),
        limit,
        max_candidates,
        deadline_ms: workload.window_deadline_ms.min(30_000),
        trace: true,
    };
    request.validate()?;
    Ok(request)
}

pub(super) fn validate_response(
    response: &MemorySearchResponse,
    request: &MemorySearchRequest,
    snapshot: u64,
    witness: &MemoryWitness,
    path: MemoryQueryPath,
    present: bool,
) -> Result<()> {
    let trace = response
        .trace
        .as_ref()
        .ok_or_else(|| AppError::corrupt("Memory query has no typed trace"))?;
    let expected_count = usize::from(present);
    if response.snapshot_seq != snapshot
        || response.effective_at != 0
        || response.records.len() != expected_count
        || expected_count > request.limit
        || trace.authority_matched != expected_count
        || trace.authority_examined > request.max_candidates
        || trace.expired_filtered != 0
    {
        return Err(AppError::corrupt(
            "Memory query snapshot, bounds or authority results differ from plan",
        ));
    }
    match path {
        MemoryQueryPath::Historical => {
            if request.snapshot_seq != Some(witness.commit_seq)
                || snapshot != witness.commit_seq
                || trace.access_operator != "authority_version_scan"
                || trace.fallback_reason.as_deref() != Some("HISTORICAL_SNAPSHOT")
                || trace.fulltext_generation.is_some()
                || trace.fulltext_watermark.is_some()
                || trace.temporal_generation.is_some()
                || trace.temporal_watermark.is_some()
                || trace.fulltext_candidates.is_some()
                || trace.attribute_candidates.is_some()
                || trace.temporal_candidates.is_some()
                || trace.intersection_candidates.is_some()
            {
                return Err(AppError::corrupt(
                    "Historical Memory query claims a current index path",
                ));
            }
        }
        MemoryQueryPath::FullText(expectation) | MemoryQueryPath::Temporal(expectation) => {
            expectation.validate_binding(snapshot, witness)?;
            let path_matches = match path {
                MemoryQueryPath::FullText(_) => {
                    request.text.is_some()
                        && trace.fulltext_generation == Some(expectation.generation)
                        && trace
                            .fulltext_candidates
                            .is_some_and(|count| count <= request.max_candidates)
                }
                MemoryQueryPath::Temporal(_) => {
                    request.text.is_none()
                        && trace.temporal_generation == Some(expectation.generation)
                        && trace.fulltext_candidates.is_none()
                }
                MemoryQueryPath::Historical => unreachable!("matched current query path"),
            };
            if !path_matches
                || request.snapshot_seq.is_some()
                || trace.access_operator != "memory_index_intersection"
                || trace.fallback_reason.is_some()
                || trace
                    .fulltext_generation
                    .is_none_or(|generation| generation == 0)
                || trace
                    .temporal_generation
                    .is_none_or(|generation| generation == 0)
                || trace.fulltext_watermark != Some(expectation.watermark)
                || trace.temporal_watermark != Some(expectation.watermark)
                || trace
                    .attribute_candidates
                    .is_none_or(|count| count > request.max_candidates)
                || trace
                    .temporal_candidates
                    .is_none_or(|count| count > request.max_candidates)
                || trace.intersection_candidates != Some(expected_count)
                || trace.authority_examined != expected_count
            {
                return Err(AppError::corrupt(
                    "Memory query did not use its bounded activated index intersection",
                ));
            }
        }
    }
    if let Some(record) = response.records.first() {
        witness.validate_record(record)?;
    }
    Ok(())
}
