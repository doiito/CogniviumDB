use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::{Index, QueryCapability};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};

use crate::config::{MAX_COLLISION_LEAVES, PagedVectorConfig};
use crate::format::{MAX_PAGE_HEADER_BYTES, MAX_ROUTE_HEIGHT, PageFence, TenantScanContext};
use crate::metrics::RerankMetricUpdate;
use crate::model::DocumentKey;
use crate::topk::StableTopK;
use crate::{
    BaseStorage, PagedVectorIndex, candidate_set, corrupt, distance, memory, score_vector,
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
    let legacy_memory = memory::rerank_query_scratch_bytes(&index.config, limit, candidates.len())?;
    let partition_memory = match &index.base {
        BaseStorage::Partitioned(base) => usize::try_from(
            base.kernel.rerank_memory(candidates.len())?.peak_bytes,
        )
        .map_err(|_| StableError::new("BUDGET_EXCEEDED", "rerank memory exceeds address space"))?,
        _ => 0,
    };
    let _query_memory = index
        .resources
        .query_memory
        .reserve(legacy_memory.max(partition_memory))?;
    let query = index.config.prepare_query_vector(query)?;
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
                    score_vector(&index.config, &query, &record.vector)?,
                );
                matched = matched.saturating_add(1);
            }
            Some(None) => {}
            None => base_candidates.push(resource),
        }
    }
    let mut distinct_pages = 0_usize;
    let mut data_extents = 0_usize;
    let mut target_page_bytes = 0_u64;
    let mut gap_bytes = 0_u64;
    if !base_candidates.is_empty() {
        match &index.base {
            BaseStorage::Memory(records) => {
                for resource in &base_candidates {
                    budget.check_deadline()?;
                    let key = DocumentKey::new(tenant.as_str(), resource.as_str());
                    if let Some(record) = records.get(&key) {
                        top.insert(
                            resource.clone(),
                            score_vector(&index.config, &query, &record.vector)?,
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
                    let mut pages = BTreeMap::<(u64, u32), (PageFence, BTreeSet<&str>)>::new();
                    routes.locate(
                        tenant,
                        route,
                        &base_candidates,
                        budget,
                        &index.resources.metrics,
                        |resource, fence| {
                            let key = (fence.data_offset, fence.data_bytes);
                            let entry = pages
                                .entry(key)
                                .or_insert_with(|| (fence.clone(), BTreeSet::new()));
                            if entry.0 != *fence {
                                return Err(corrupt(
                                    "page route aliases one locator to two fences",
                                ));
                            }
                            entry.1.insert(resource.as_str());
                            Ok(())
                        },
                    )?;
                    distinct_pages = pages.len();
                    let mut fences = Vec::with_capacity(pages.len());
                    let mut targets_by_page = BTreeMap::new();
                    for (locator, (fence, targets)) in pages {
                        fences.push(fence);
                        targets_by_page.insert(locator, targets);
                    }
                    let extent_limit = index
                        .config
                        .scan_extent_bytes()
                        .checked_add(MAX_PAGE_HEADER_BYTES)
                        .ok_or_else(|| {
                            StableError::new(
                                "BUDGET_EXCEEDED",
                                "rerank data extent limit overflows",
                            )
                        })?;
                    let mut extent_start = 0_usize;
                    while extent_start < fences.len() {
                        let mut extent_end = extent_start + 1;
                        let mut extent_bytes = fences[extent_start].data_bytes as usize;
                        let mut extent_target_bytes = extent_bytes;
                        let extent_offset = fences[extent_start].data_offset;
                        while let Some(next) = fences.get(extent_end) {
                            let previous = &fences[extent_end - 1];
                            let previous_end = previous
                                .data_offset
                                .checked_add(u64::from(previous.data_bytes))
                                .ok_or_else(|| corrupt("routed data page range overflows"))?;
                            let gap =
                                next.data_offset.checked_sub(previous_end).ok_or_else(|| {
                                    corrupt("routed data pages overlap or are unordered")
                                })?;
                            let next_end = next
                                .data_offset
                                .checked_add(u64::from(next.data_bytes))
                                .ok_or_else(|| corrupt("routed data page range overflows"))?;
                            let Some(combined) = next_end
                                .checked_sub(extent_offset)
                                .and_then(|bytes| usize::try_from(bytes).ok())
                            else {
                                break;
                            };
                            if gap > index.config.rerank_max_gap_bytes() as u64
                                || combined > extent_limit
                            {
                                break;
                            }
                            extent_bytes = combined;
                            extent_target_bytes = extent_target_bytes
                                .checked_add(next.data_bytes as usize)
                                .ok_or_else(|| corrupt("rerank target page bytes overflow"))?;
                            extent_end += 1;
                        }
                        budget.check_deadline()?;
                        budget.consume_io(extent_bytes as u64)?;
                        data.read_routed_extent(
                            tenant,
                            &fences[extent_start..extent_end],
                            TenantScanContext {
                                base_watermark: index.base_watermark.base_seq,
                                config: &index.config,
                                codecs: &index.resources.page_codecs,
                                metrics: &index.resources.metrics,
                            },
                            |fence, resource, _, vector| {
                                let targets = targets_by_page
                                    .get(&(fence.data_offset, fence.data_bytes))
                                    .ok_or_else(|| {
                                        corrupt("routed data extent has no candidate target set")
                                    })?;
                                if targets.contains(resource.as_str()) {
                                    top.insert(
                                        resource.clone(),
                                        distance::score_bytes(
                                            index.config.metric_spec(),
                                            &query,
                                            vector,
                                        )?,
                                    );
                                    matched = matched.saturating_add(1);
                                }
                                Ok(())
                            },
                        )?;
                        data_extents = data_extents.saturating_add(1);
                        target_page_bytes = target_page_bytes
                            .checked_add(extent_target_bytes as u64)
                            .ok_or_else(|| corrupt("rerank target page bytes overflow"))?;
                        gap_bytes = gap_bytes
                            .checked_add((extent_bytes - extent_target_bytes) as u64)
                            .ok_or_else(|| corrupt("rerank gap bytes overflow"))?;
                        extent_start = extent_end;
                    }
                }
            }
            BaseStorage::Partitioned(base) => {
                let base_limit = limit.min(base_candidates.len());
                let result = base.kernel.rerank_candidates(
                    tenant,
                    &query,
                    &base_candidates,
                    base_limit,
                    budget,
                )?;
                distinct_pages = result.fp32_page_reads as usize;
                data_extents = distinct_pages;
                target_page_bytes = result.fp32_page_bytes;
                matched = matched.saturating_add(result.values.len());
                for value in result.values {
                    top.insert(value.id, value.score);
                }
            }
        }
    }
    index.resources.metrics.record_rerank(RerankMetricUpdate {
        candidates: input_candidates,
        unique_candidates,
        matched_candidates: matched,
        distinct_pages,
        data_extents,
        target_page_bytes,
        gap_bytes,
    });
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
        .and_then(|bytes| bytes.checked_add(config.rerank_max_gap_bytes()))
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
