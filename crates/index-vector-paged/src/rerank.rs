use std::collections::BTreeSet;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::{Index, QueryCapability};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};

use crate::metrics::RerankMetricUpdate;
use crate::model::DocumentKey;
use crate::topk::StableTopK;
use crate::{PagedVectorIndex, candidate_set, score_vector};

pub(super) fn search(
    index: &PagedVectorIndex,
    tenant: &TenantId,
    query: &[f32],
    candidates: &[ResourceId],
    limit: usize,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<CandidateSet> {
    if !index
        .descriptor
        .capabilities
        .queries
        .contains(&QueryCapability::VectorRerank)
    {
        return Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "this vector generation does not support candidate reranking",
        ));
    }
    if snapshot != index.watermark().delta_seq {
        return Err(StableError::new(
            "UNSUPPORTED_SNAPSHOT",
            "paged vector generation only serves its current watermark",
        ));
    }
    if limit == 0
        || limit > index.config.max_query_k as usize
        || candidates.len() > index.config.max_rerank_candidates as usize
    {
        return Err(StableError::new(
            "INVALID_VECTOR_QUERY",
            "vector rerank limit or candidate count is outside the configured range",
        ));
    }

    let base = index.partitioned_base()?;
    let kernel_bound = usize::try_from(base.kernel.rerank_memory(candidates.len())?.peak_bytes)
        .map_err(|_| StableError::new("BUDGET_EXCEEDED", "rerank memory exceeds address space"))?;
    let _query_memory = index.resources.query_memory.reserve(kernel_bound)?;
    let query = index.config.prepare_query_vector(query)?;
    budget.consume_candidates(candidates.len())?;

    let input_candidates = candidates.len();
    let unique = candidates.iter().collect::<BTreeSet<_>>();
    let unique_candidates = unique.len();
    let overlay = index.overlay()?;
    index
        .resources
        .metrics
        .record_overlay_records(unique_candidates);
    let mut top = StableTopK::new(limit);
    let mut base_candidates = Vec::new();
    let mut matched = 0_usize;
    for resource in unique {
        budget.check_deadline()?;
        let key = DocumentKey::new(tenant.as_str(), resource.as_str());
        match overlay.changes.get(&key) {
            Some(Some(record)) => {
                top.insert(
                    resource.clone(),
                    score_vector(&index.config, &query, &record.vector)?,
                );
                matched = matched.saturating_add(1);
            }
            Some(None) => {}
            None => base_candidates.push(resource.clone()),
        }
    }

    let mut distinct_pages = 0_usize;
    let mut target_page_bytes = 0_u64;
    if !base_candidates.is_empty() {
        let base_limit = limit.min(base_candidates.len());
        let result =
            base.kernel
                .rerank_candidates(tenant, &query, base_candidates, base_limit, budget)?;
        distinct_pages = result.fp32_page_reads as usize;
        target_page_bytes = result.fp32_page_bytes;
        matched = matched.saturating_add(result.values.len());
        for value in result.values {
            top.insert(value.id, value.score);
        }
    }
    index.resources.metrics.record_rerank(RerankMetricUpdate {
        candidates: input_candidates,
        unique_candidates,
        matched_candidates: matched,
        distinct_pages,
        data_extents: distinct_pages,
        target_page_bytes,
        gap_bytes: 0,
    });
    candidate_set(
        index.descriptor.domain,
        snapshot,
        index.base_watermark.policy_generation,
        top.finish(),
    )
}
