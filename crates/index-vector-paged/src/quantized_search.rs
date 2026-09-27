use std::collections::BTreeSet;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};

use crate::format::{MAX_PAGE_HEADER_BYTES, PageFence};
use crate::topk::StableTopK;
use crate::{BaseStorage, PagedVectorIndex, memory, rerank};

/// Runs the compact-code candidate pass and delegates authoritative scoring to
/// the existing FP32 routed reranker. `None` means the exact scan path should
/// be used (small tenant or overlay pressure).
pub(super) fn search(
    index: &PagedVectorIndex,
    tenant: &TenantId,
    query: &[f32],
    limit: usize,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<Option<CandidateSet>> {
    let Some(candidate_config) = &index.config.candidate_quantization else {
        return Ok(None);
    };
    let BaseStorage::Paged {
        quantized: Some(base),
        ..
    } = &index.base
    else {
        return Ok(None);
    };
    let Some(location) =
        base.directory
            .find_tenant_budgeted(tenant, budget, &index.resources.metrics)?
    else {
        return Ok(None);
    };
    if location.record_count <= candidate_config.exact_scan_threshold {
        return Ok(None);
    }
    let overlay = index.overlay()?;
    let overlay_count = overlay
        .changes
        .keys()
        .filter(|key| key.tenant == tenant.as_str())
        .count();
    let maximum_candidates = index.config.max_rerank_candidates as usize;
    let desired = limit
        .checked_mul(candidate_config.rerank_factor as usize)
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "candidate count overflows"))?;
    let available = maximum_candidates.saturating_sub(overlay_count);
    if available < limit {
        return Ok(None);
    }
    let base_work = usize::try_from(location.record_count).map_err(|_| {
        StableError::new(
            "BUDGET_EXCEEDED",
            "quantized tenant record count exceeds address space",
        )
    })?;
    let candidate_limit = desired.min(available).min(base_work);
    let required_candidates = base_work
        .checked_add(candidate_limit)
        .and_then(|value| value.checked_add(overlay_count))
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "candidate work overflows"))?;
    if budget.remaining_candidates() < required_candidates {
        return Err(StableError::new(
            "BUDGET_EXCEEDED",
            "quantized candidate and rerank work exceeds the request budget",
        ));
    }
    let _memory = index
        .resources
        .query_memory
        .reserve(memory::quantized_query_scratch_bytes(
            &index.config,
            candidate_limit,
        )?)?;
    let prepared_vector = index.config.prepare_query_vector(query)?;
    let prepared = base.model.prepare_query(&prepared_vector, budget)?;
    let route = location
        .route
        .ok_or_else(|| corrupt("quantized tenant has no route locator"))?;
    let mut top = StableTopK::new(candidate_limit);
    let extent_limit = index
        .config
        .scan_extent_bytes()
        .checked_add(MAX_PAGE_HEADER_BYTES)
        .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "code extent limit overflows"))?;
    let mut extent = Vec::<PageFence>::new();
    let mut extent_bytes = 0_usize;
    let mut scanned = 0_u64;
    let mut scanned_pages = 0_usize;
    let mut scanned_extents = 0_usize;
    let mut scanned_bytes = 0_u64;
    base.routes.visit_tenant_fences(
        tenant,
        route,
        budget,
        &index.resources.metrics,
        |fence, budget| {
            let contiguous = extent.last().is_none_or(|previous| {
                previous
                    .data_offset
                    .checked_add(u64::from(previous.data_bytes))
                    == Some(fence.data_offset)
            });
            let combined = extent_bytes.checked_add(fence.data_bytes as usize);
            if !extent.is_empty()
                && (!contiguous || combined.is_none_or(|bytes| bytes > extent_limit))
            {
                scanned = scanned
                    .checked_add(base.data.read_extent(
                        tenant,
                        &extent,
                        base.model.as_ref(),
                        &prepared,
                        budget,
                        |id, score| {
                            top.insert(id, score);
                            Ok(())
                        },
                    )?)
                    .ok_or_else(|| corrupt("quantized scanned record count overflows"))?;
                scanned_pages = scanned_pages.saturating_add(extent.len());
                scanned_extents = scanned_extents.saturating_add(1);
                scanned_bytes = scanned_bytes.saturating_add(extent_bytes as u64);
                extent.clear();
                extent_bytes = 0;
            }
            extent_bytes = extent_bytes
                .checked_add(fence.data_bytes as usize)
                .ok_or_else(|| corrupt("quantized extent bytes overflow"))?;
            extent.push(fence.clone());
            Ok(())
        },
    )?;
    if !extent.is_empty() {
        scanned = scanned
            .checked_add(base.data.read_extent(
                tenant,
                &extent,
                base.model.as_ref(),
                &prepared,
                budget,
                |id, score| {
                    top.insert(id, score);
                    Ok(())
                },
            )?)
            .ok_or_else(|| corrupt("quantized scanned record count overflows"))?;
        scanned_pages = scanned_pages.saturating_add(extent.len());
        scanned_extents = scanned_extents.saturating_add(1);
        scanned_bytes = scanned_bytes.saturating_add(extent_bytes as u64);
    }
    if scanned != location.record_count {
        return Err(corrupt(
            "quantized scan count disagrees with the tenant directory",
        ));
    }
    index.resources.metrics.record_quantized_scan(
        scanned,
        scanned_pages,
        scanned_extents,
        scanned_bytes,
    );
    let mut candidates = top
        .finish()
        .into_iter()
        .map(|value| value.id)
        .collect::<BTreeSet<_>>();
    for key in overlay
        .changes
        .keys()
        .filter(|key| key.tenant == tenant.as_str())
    {
        candidates.insert(
            ResourceId::parse(key.id.clone())
                .map_err(|_| corrupt("overlay resource identity is invalid"))?,
        );
    }
    drop(_memory);
    let candidates = candidates.into_iter().collect::<Vec<_>>();
    rerank::search(index, tenant, query, &candidates, limit, snapshot, budget).map(Some)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_QUANTIZED_CORRUPT", message)
}
