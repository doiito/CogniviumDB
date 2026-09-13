use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::{Index, QueryCapability};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};

use crate::config::{MAX_COLLISION_LEAVES, PagedVectorConfig};
use crate::format::{MAX_PAGE_HEADER_BYTES, MAX_ROUTE_HEIGHT, PageFence, TenantScanContext};
use crate::model::DocumentKey;
use crate::topk::StableTopK;
use crate::{
    BaseStorage, PagedVectorIndex, candidate_set, corrupt, distance, format, memory, score_vector,
};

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
    format::validate_vector(&index.config, query)?;
    let _query_memory =
        index
            .resources
            .query_memory
            .reserve(memory::rerank_query_scratch_bytes(
                &index.config,
                limit,
                candidates.len(),
            )?)?;
    budget.consume_candidates(candidates.len())?;
    let input_candidates = candidates.len();
    let unique = candidates.iter().cloned().collect::<BTreeSet<_>>();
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
                    resource,
                    score_vector(index.config.metric, query, &record.vector)?,
                );
                matched = matched.saturating_add(1);
            }
            Some(None) => {}
            None => base_candidates.push(resource),
        }
    }
    let mut distinct_pages = 0_usize;
    if !base_candidates.is_empty() {
        match &index.base {
            BaseStorage::Memory(records) => {
                for resource in &base_candidates {
                    budget.check_deadline()?;
                    let key = DocumentKey::new(tenant.as_str(), resource.as_str());
                    if let Some(record) = records.get(&key) {
                        top.insert(
                            resource.clone(),
                            score_vector(index.config.metric, query, &record.vector)?,
                        );
                        matched = matched.saturating_add(1);
                    }
                }
            }
            BaseStorage::Paged {
                directory,
                data,
                routes,
                ..
            } => {
                let routes = routes.as_ref().ok_or_else(|| {
                    StableError::new(
                        "UNSUPPORTED_CAPABILITY",
                        "this paged vector generation has no candidate page route",
                    )
                })?;
                budget.ensure_io(io_upper_bound(&index.config, base_candidates.len())?)?;
                if let Some(location) =
                    directory.find_tenant_budgeted(tenant, budget, &index.resources.metrics)?
                {
                    let route = location.route.ok_or_else(|| {
                        corrupt("routed vector generation has no tenant route locator")
                    })?;
                    let located = routes.locate(
                        tenant,
                        route,
                        &base_candidates,
                        budget,
                        &index.resources.metrics,
                    )?;
                    let mut pages =
                        BTreeMap::<(u64, u32), (PageFence, BTreeSet<ResourceId>)>::new();
                    for (resource, fence) in located {
                        let key = (fence.data_offset, fence.data_bytes);
                        let entry = pages
                            .entry(key)
                            .or_insert_with(|| (fence.clone(), BTreeSet::new()));
                        if entry.0 != fence {
                            return Err(corrupt("page route aliases one locator to two fences"));
                        }
                        entry.1.insert(resource);
                    }
                    distinct_pages = pages.len();
                    for (_, (fence, targets)) in pages {
                        budget.check_deadline()?;
                        budget.consume_io(u64::from(fence.data_bytes))?;
                        data.read_routed_page(
                            tenant,
                            &fence,
                            TenantScanContext {
                                base_watermark: index.base_watermark.base_seq,
                                config: &index.config,
                                codecs: &index.resources.page_codecs,
                                metrics: &index.resources.metrics,
                            },
                            |resource, _, vector| {
                                if targets.contains(resource) {
                                    top.insert(
                                        resource.clone(),
                                        distance::score_bytes(index.config.metric, query, vector)?,
                                    );
                                    matched = matched.saturating_add(1);
                                }
                                Ok(())
                            },
                        )?;
                    }
                }
            }
        }
    }
    index.resources.metrics.record_rerank(
        input_candidates,
        unique_candidates,
        matched,
        distinct_pages,
    );
    candidate_set(
        index.descriptor.domain,
        snapshot,
        index.base_watermark.policy_generation,
        top.finish(),
    )
}

fn io_upper_bound(config: &PagedVectorConfig, candidates: usize) -> Result<u64> {
    let node_bytes = u64::try_from(config.directory_leaf_bytes)
        .map_err(|_| StableError::new("BUDGET_EXCEEDED", "route node size exceeds u64"))?;
    let page_bytes = config
        .data_page_bytes
        .checked_add(MAX_PAGE_HEADER_BYTES)
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "data page size exceeds u64"))?;
    let candidate_count = u64::try_from(candidates)
        .map_err(|_| StableError::new("BUDGET_EXCEEDED", "candidate count exceeds u64"))?;
    let route_reads = candidate_count
        .checked_mul(u64::from(MAX_ROUTE_HEIGHT))
        .and_then(|count| count.checked_mul(node_bytes))
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "route I/O bound overflow"))?;
    let data_reads = candidate_count
        .checked_mul(page_bytes)
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "data I/O bound overflow"))?;
    let directory_reads = u64::try_from(MAX_COLLISION_LEAVES)
        .ok()
        .and_then(|leaves| leaves.checked_mul(2))
        .and_then(|leaves| leaves.checked_mul(node_bytes))
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "directory I/O bound overflow"))?;
    route_reads
        .checked_add(data_reads)
        .and_then(|bytes| bytes.checked_add(directory_reads))
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "rerank I/O bound overflow"))
}
