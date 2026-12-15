use std::sync::Arc;

use cognivium_common::{ResourceBudget, Result};
use cognivium_index_api::{ArtifactByteSource, VectorMetricSpec};
use cognivium_page_codec::{PageCodecDecoderPool, PageCodecRuntime};
use cognivium_types::{ResourceId, ScoredId, TenantId};

use crate::distance;
use crate::partition_data::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_DATA_PAGE_FIXED_HEADER_BYTES,
    PartitionDataPagePosition, PartitionDataReadPlan, decode_partition_data_page,
};
use crate::point_route::{PointLocator, PointRouteIndex};
use crate::topk::StableTopK;

use super::{candidate_key, corrupt, limit};

#[derive(Debug)]
pub(super) struct RerankResult {
    pub values: Vec<ScoredId>,
    pub page_reads: u32,
    pub page_bytes: u64,
}

#[derive(Debug)]
struct LocatedCandidate {
    id: ResourceId,
    locator: PointLocator,
}

impl LocatedCandidate {
    fn order_key(&self) -> (u64, u32, &ResourceId) {
        (
            self.locator.fp32_page_offset,
            self.locator.record_ordinal,
            &self.id,
        )
    }
}

fn order_candidates(candidates: &mut [LocatedCandidate]) {
    candidates.sort_unstable_by(|a, b| a.order_key().cmp(&b.order_key()));
}

fn page_group(first: PointLocator, rest: &[LocatedCandidate], final_bytes: u64) -> Result<usize> {
    let locator = first.validate(PARTITION_DATA_FILE_HEADER_BYTES as u64, final_bytes)?;
    let mut count = 1;
    for candidate in rest {
        if candidate.locator.fp32_page_offset != locator.fp32_page_offset {
            break;
        }
        if candidate.locator.fp32_page_bytes != locator.fp32_page_bytes
            || candidate.locator.page_header_crc32 != locator.page_header_crc32
        {
            return Err(corrupt("candidate locators disagree about one FP32 page"));
        }
        count += 1;
    }
    Ok(count)
}

fn prepare_page(page: &mut Vec<u8>, bytes: usize) -> Result<()> {
    // Release smaller storage before growing. A source must see a fresh,
    // zeroed destination of the requested length on every call.
    if page.capacity() < bytes {
        *page = Vec::new();
        page.try_reserve_exact(bytes)
            .map_err(|_| limit("candidate FP32 page allocation failed"))?;
    } else {
        page.clear();
    }
    page.resize(bytes, 0);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn rerank(
    source: Arc<dyn ArtifactByteSource>,
    fp32: &PartitionDataReadPlan,
    codecs: &PageCodecRuntime,
    routes: &PointRouteIndex,
    metric: VectorMetricSpec,
    tenant: &TenantId,
    query: &[f32],
    candidates: impl IntoIterator<Item = ResourceId>,
    result_limit: usize,
    budget: &mut ResourceBudget,
) -> Result<RerankResult> {
    let mut keys = candidates
        .into_iter()
        .map(|id| candidate_key(tenant, id))
        .collect::<Vec<_>>();
    keys.sort_unstable();
    let input_count = keys.len();
    keys.dedup();
    if keys.len() != input_count {
        return Err(corrupt(
            "approximate candidate set contains duplicate resource IDs",
        ));
    }
    let located = routes.locate(&keys, budget)?;
    let mut candidates = keys
        .into_iter()
        .zip(located)
        .map(|(key, locator)| {
            locator
                .ok_or_else(|| corrupt("approximate candidate is absent from Point Route"))
                .map(|locator| LocatedCandidate {
                    id: key.resource_id,
                    locator,
                })
        })
        .collect::<Result<Vec<_>>>()?;
    order_candidates(&mut candidates);
    let planned_io = unique_page_bytes(&candidates)?;
    budget.ensure_io(planned_io)?;

    let mut top = StableTopK::new(result_limit);
    let mut decoders = PageCodecDecoderPool::with_runtime(codecs.clone());
    let mut candidates = candidates.into_iter();
    let mut page = Vec::new();
    let mut page_reads = 0_u32;
    let mut page_bytes_total = 0_u64;
    while let Some((first, rest)) = candidates.as_slice().split_first() {
        let locator = first.locator;
        let count = page_group(locator, rest, fp32.final_bytes)?;
        let page_bytes = locator.fp32_page_bytes as usize;
        if page_bytes < PARTITION_DATA_PAGE_FIXED_HEADER_BYTES
            || page_bytes > fp32.identity.page.maximum_page_bytes as usize
        {
            return Err(corrupt("candidate FP32 page length is invalid"));
        }
        prepare_page(&mut page, page_bytes)?;
        budget.consume_io(locator.fp32_page_bytes as u64)?;
        source
            .read_exact_at(locator.fp32_page_offset, &mut page)
            .map_err(|error| {
                cognivium_common::StableError::new(
                    "PAGED_VECTOR_PARTITION_QUERY_SOURCE_IO",
                    error.to_string(),
                )
            })?;
        let first_record_ordinal = u64::from_le_bytes(
            page[56..64]
                .try_into()
                .map_err(|_| corrupt("candidate FP32 page ordinal is truncated"))?,
        );
        let decoded = decode_partition_data_page(
            &page,
            fp32.identity.page,
            PartitionDataPagePosition {
                page_offset: locator.fp32_page_offset,
                first_record_ordinal,
            },
            &mut decoders,
        )?;
        if decoded.summary.page_bytes != locator.fp32_page_bytes
            || decoded.summary.header_crc32 != locator.page_header_crc32
        {
            return Err(corrupt("candidate locator disagrees with its FP32 page"));
        }
        for candidate in candidates.by_ref().take(count) {
            let record = decoded
                .records
                .get(candidate.locator.record_ordinal as usize)
                .ok_or_else(|| corrupt("candidate ordinal exceeds its FP32 page"))?;
            if record.key.tenant != *tenant
                || record.key.resource_id != candidate.id
                || record.key.partition_ordinal != candidate.locator.partition_ordinal
            {
                return Err(corrupt("candidate locator identifies another FP32 record"));
            }
            top.insert(
                candidate.id,
                distance::score_bytes(metric, query, &record.representation)?,
            );
        }
        page_reads = page_reads
            .checked_add(1)
            .ok_or_else(|| limit("candidate FP32 page count overflows"))?;
        page_bytes_total = page_bytes_total
            .checked_add(locator.fp32_page_bytes as u64)
            .ok_or_else(|| limit("candidate FP32 page bytes overflow"))?;
    }
    if page_bytes_total != planned_io {
        return Err(corrupt("candidate FP32 read plan changed during rerank"));
    }
    Ok(RerankResult {
        values: top.finish(),
        page_reads,
        page_bytes: page_bytes_total,
    })
}

fn unique_page_bytes(candidates: &[LocatedCandidate]) -> Result<u64> {
    let mut total = 0_u64;
    let mut previous = None::<u64>;
    for candidate in candidates {
        if previous != Some(candidate.locator.fp32_page_offset) {
            total = total
                .checked_add(candidate.locator.fp32_page_bytes as u64)
                .ok_or_else(|| limit("candidate FP32 I/O plan overflows"))?;
            previous = Some(candidate.locator.fp32_page_offset);
        }
    }
    Ok(total)
}

#[cfg(test)]
mod tests;
