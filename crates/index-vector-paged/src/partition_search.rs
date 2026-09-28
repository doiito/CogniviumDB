//! Adapter from the mutable index contract to the immutable partition kernel.

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_types::{CandidateSet, CommitSeq, ResourceId, TenantId};

use crate::partition_query::PartitionOverlayChange;
use crate::{BaseStorage, PagedVectorIndex, candidate_set, corrupt_identity};

pub(super) fn search(
    index: &PagedVectorIndex,
    tenant: &TenantId,
    query: &[f32],
    limit: usize,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<CandidateSet> {
    let BaseStorage::Partitioned(base) = &index.base else {
        return Err(StableError::new(
            "PAGED_VECTOR_PARTITION_QUERY_CONTRACT",
            "partition search requires a format 1.3 base",
        ));
    };
    let partitioning = index.config.partitioning.as_ref().ok_or_else(|| {
        StableError::new(
            "PAGED_VECTOR_PARTITION_QUERY_CORRUPT",
            "partition runtime lost its partitioning config",
        )
    })?;
    let quantization = index
        .config
        .candidate_quantization
        .as_ref()
        .ok_or_else(|| {
            StableError::new(
                "PAGED_VECTOR_PARTITION_QUERY_CORRUPT",
                "partition runtime lost its quantization config",
            )
        })?;
    let overlay = index.overlay()?;
    let overlay_count = overlay
        .changes
        .keys()
        .filter(|key| key.tenant == tenant.as_str())
        .count();
    index
        .resources
        .metrics
        .record_overlay_records(overlay_count);
    let required_depth = limit
        .checked_add(overlay_count)
        .ok_or_else(|| limit_error("partition overlay result depth overflows"))?;
    let oversampled = limit
        .checked_mul(quantization.rerank_factor as usize)
        .ok_or_else(|| limit_error("partition candidate depth overflows"))?;
    let candidate_limit = required_depth.max(oversampled);
    if candidate_limit > index.config.max_rerank_candidates as usize {
        return Err(limit_error(
            "partition overlay and rerank depth exceed configured candidates",
        ));
    }
    let memory = base.kernel.memory_with_overlay(
        partitioning.nprobe,
        candidate_limit,
        overlay_count,
        limit,
    )?;
    let _query_memory = index.resources.query_memory.reserve(
        usize::try_from(memory.peak_bytes)
            .map_err(|_| limit_error("partition query memory exceeds address space"))?,
    )?;
    let prepared_query = index.config.prepare_query_vector(query)?;
    let ids = overlay
        .changes
        .keys()
        .filter(|key| key.tenant == tenant.as_str())
        .map(|key| ResourceId::parse(key.id.clone()).map_err(|_| corrupt_identity()))
        .collect::<Result<Vec<_>>>()?;
    let changes = overlay
        .changes
        .iter()
        .filter(|(key, _)| key.tenant == tenant.as_str())
        .zip(ids.iter())
        .map(|((_, record), id)| match record {
            Some(record) => PartitionOverlayChange::upsert(id, &record.vector),
            None => PartitionOverlayChange::delete(id),
        })
        .collect::<Vec<_>>();
    if changes.len() != overlay_count {
        return Err(StableError::new(
            "PAGED_VECTOR_PARTITION_QUERY_CORRUPT",
            "partition overlay changed while holding an immutable snapshot",
        ));
    }
    let result = base.kernel.search_with_overlay(
        tenant,
        &prepared_query,
        partitioning.nprobe,
        candidate_limit,
        limit,
        &changes,
        budget,
    )?;
    index.resources.metrics.record_quantized_scan(
        result.scanned_quantized_records,
        result.scanned_quantized_pages,
        result.scanned_quantized_extents,
        result.scanned_quantized_bytes,
    );
    candidate_set(
        index.descriptor.domain,
        snapshot,
        index.base_watermark.policy_generation,
        result.values,
    )
}

pub(super) fn is_partitioned(index: &PagedVectorIndex) -> bool {
    matches!(&index.base, BaseStorage::Partitioned(_))
}

fn limit_error(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_QUERY_LIMIT", message)
}
