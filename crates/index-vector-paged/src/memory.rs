use std::collections::BTreeMap;

use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract,
    index_deltas_memory_bytes, to_u64,
};
use cognivium_index_api::{ArtifactRangeSnapshot, DeltaOperation, IndexDelta};

use crate::config::{MAX_METADATA_BYTES, MAX_STRING_BYTES, PagedVectorConfig};
use crate::format::{MAX_PAGE_HEADER_BYTES, MAX_ROUTE_HEIGHT};
use crate::model::{DocumentKey, OverlayData, VectorRecord};

const INDEX_FIXED_V1: u64 = 4_096;

pub(crate) fn records_bytes(records: &BTreeMap<DocumentKey, VectorRecord>) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add_btree_entries(records.len())?;
    for (key, record) in records {
        value.add(64)?;
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        value.add_vec_capacity(record.vector.capacity(), 4)?;
    }
    Ok(value.bytes())
}

pub(crate) fn overlay_bytes(overlay: &OverlayData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(256)?;
    value.add_btree_entries(overlay.changes.len())?;
    for (key, record) in &overlay.changes {
        value.add(64)?;
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        if let Some(record) = record {
            value.add_vec_capacity(record.vector.capacity(), 4)?;
            value.add(16)?;
        }
    }
    Ok(value.bytes())
}

pub(crate) fn build(
    config: &PagedVectorConfig,
    deltas: &[IndexDelta],
    routed: bool,
) -> Result<IndexMemoryEstimate> {
    let source = index_deltas_memory_bytes(deltas)?;
    let mut records = MemoryEstimator::new();
    let mut directory_work = MemoryEstimator::new();
    let mut route_work = MemoryEstimator::new();
    let mut count = 0_u64;
    for delta in deltas {
        if delta.operation != DeltaOperation::Upsert {
            continue;
        }
        let Some(vector) = &delta.vector else {
            continue;
        };
        if vector.len() != usize::try_from(config.dimension).unwrap_or(usize::MAX)
            || vector.iter().any(|value| !value.is_finite())
        {
            return Err(contract("paged vector memory input has an invalid vector"));
        }
        count = checked_add(count, 1)?;
        records.add_btree_entries(1)?;
        records.add(64)?;
        records.add_string_len(delta.tenant.as_str().len())?;
        records.add_string_len(delta.resource_id.as_str().len())?;
        records.add_vec_capacity(vector.len(), 4)?;
        directory_work.add(320)?;
        directory_work.add_string_len(delta.tenant.as_str().len())?;
        if routed {
            route_work.add(512)?;
            route_work.add_string_len(delta.tenant.as_str().len())?;
            route_work.add_string_len(delta.resource_id.as_str().len().saturating_mul(4))?;
        }
    }
    if count > config.max_documents {
        return Err(contract("paged vector memory input exceeds document limit"));
    }
    let retained = checked_add(INDEX_FIXED_V1 + 256, records.bytes())?;
    let page_working = checked_mul(to_u64(config.data_page_bytes)?, 4)?;
    let peak = checked_add(
        checked_mul(records.bytes(), 3)?,
        checked_add(
            checked_mul(source, 2)?,
            checked_add(
                checked_mul(directory_work.bytes(), 2)?,
                checked_add(
                    checked_add(page_working, MAX_METADATA_BYTES as u64)?,
                    checked_mul(route_work.bytes(), 8)?,
                )?,
            )?,
        )?,
    )?;
    IndexMemoryEstimate::new(checked_add(peak, INDEX_FIXED_V1)?, retained)
}

pub(crate) fn open_range(
    config: &PagedVectorConfig,
    artifact: &ArtifactRangeSnapshot,
    root_memory_bytes: u64,
) -> Result<IndexMemoryEstimate> {
    let route_index = if artifact.files.contains_key(crate::PAGE_ROUTE_FILE) {
        512
    } else {
        0
    };
    let retained = checked_add(
        checked_add(INDEX_FIXED_V1 + 256, root_memory_bytes)?,
        route_index,
    )?;
    let metadata = artifact
        .files
        .get(crate::META_FILE)
        .ok_or_else(|| contract("paged vector metadata artifact is missing"))?
        .metadata
        .bytes;
    if metadata > MAX_METADATA_BYTES as u64 {
        return Err(contract("paged vector metadata exceeds its byte limit"));
    }
    let peak = checked_add(
        retained,
        checked_add(
            checked_mul(metadata, 4)?,
            checked_add(
                checked_mul(root_memory_bytes, 2)?,
                checked_mul(to_u64(config.directory_leaf_bytes)?, 2)?,
            )?,
        )?,
    )?;
    IndexMemoryEstimate::new(peak, retained)
}

pub(crate) fn apply(
    current: u64,
    base: u64,
    config: &PagedVectorConfig,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let transient = current
        .checked_sub(base)
        .ok_or_else(|| contract("paged vector resident charge is below base"))?;
    let mut growth = MemoryEstimator::new();
    for delta in deltas
        .iter()
        .filter(|delta| delta.operation != DeltaOperation::Noop)
    {
        growth.add_btree_entries(1)?;
        growth.add(64)?;
        growth.add_string_len(delta.tenant.as_str().len())?;
        growth.add_string_len(delta.resource_id.as_str().len())?;
        if delta.operation == DeltaOperation::Upsert
            && let Some(vector) = &delta.vector
        {
            if vector.len() != usize::try_from(config.dimension).unwrap_or(usize::MAX)
                || vector.iter().any(|value| !value.is_finite())
            {
                return Err(contract("paged vector apply input has an invalid vector"));
            }
            growth.add_vec_capacity(vector.len(), 4)?;
            growth.add(16)?;
        }
    }
    let retained = checked_add(current, growth.bytes())?;
    let source = index_deltas_memory_bytes(deltas)?;
    IndexMemoryEstimate::new(
        checked_add(retained, checked_add(transient, source)?)?,
        retained,
    )
}

pub(crate) fn query_scratch_bytes(config: &PagedVectorConfig, limit: usize) -> Result<usize> {
    let prepared_query = usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(std::mem::size_of::<f32>()))
        .ok_or_else(|| contract("paged vector prepared-query memory overflow"))?;
    let page = config
        .data_page_bytes
        .checked_mul(3)
        .ok_or_else(|| contract("paged vector query page memory overflow"))?;
    let extent = config.scan_extent_bytes();
    let leaf = config
        .directory_leaf_bytes
        .checked_mul(2)
        .ok_or_else(|| contract("paged vector query leaf memory overflow"))?;
    let heap = limit
        .checked_mul(MAX_STRING_BYTES + 128)
        .ok_or_else(|| contract("paged vector top-k memory overflow"))?;
    page.checked_add(extent)
        .and_then(|bytes| bytes.checked_add(MAX_PAGE_HEADER_BYTES))
        .and_then(|bytes| bytes.checked_add(leaf))
        .and_then(|bytes| bytes.checked_add(heap))
        .and_then(|bytes| bytes.checked_add(prepared_query))
        .and_then(|bytes| bytes.checked_add(64 * 1024))
        .ok_or_else(|| contract("paged vector query memory overflow"))
}

pub(crate) fn rerank_query_scratch_bytes(
    config: &PagedVectorConfig,
    limit: usize,
    candidates: usize,
) -> Result<usize> {
    let prepared_query = usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(std::mem::size_of::<f32>()))
        .ok_or_else(|| contract("paged vector prepared-query memory overflow"))?;
    // One coalesced encoded extent remains live while one page is decoded and
    // the codec keeps its bounded page-sized session scratch.
    let data_pages = config
        .scan_extent_bytes()
        .checked_add(config.data_page_bytes.saturating_mul(2))
        .ok_or_else(|| contract("paged vector rerank data memory overflow"))?;
    let route_nodes = config
        .directory_leaf_bytes
        .checked_mul(2)
        .ok_or_else(|| contract("paged vector rerank route memory overflow"))?;
    // Per candidate: one owned base ID; in the worst one-page-per-candidate
    // shape, one first and one last fence ID. Page target sets borrow the base
    // IDs and route tasks store only index ranges plus fixed-size locators.
    let candidate_work = candidates
        .checked_mul(MAX_STRING_BYTES.saturating_mul(3).saturating_add(512))
        .ok_or_else(|| contract("paged vector rerank candidate memory overflow"))?;
    let heap = limit
        .checked_mul(MAX_STRING_BYTES + 128)
        .ok_or_else(|| contract("paged vector rerank heap memory overflow"))?;
    data_pages
        .checked_add(route_nodes)
        .and_then(|bytes| bytes.checked_add(candidate_work))
        .and_then(|bytes| bytes.checked_add(heap))
        .and_then(|bytes| bytes.checked_add(prepared_query))
        .and_then(|bytes| bytes.checked_add(MAX_PAGE_HEADER_BYTES))
        .and_then(|bytes| bytes.checked_add(64 * 1024))
        .ok_or_else(|| contract("paged vector rerank query memory overflow"))
}

pub(crate) fn quantized_query_scratch_bytes(
    config: &PagedVectorConfig,
    candidates: usize,
) -> Result<usize> {
    let prepared_query = usize::try_from(config.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(std::mem::size_of::<f32>() * 3))
        .ok_or_else(|| contract("quantized prepared-query memory overflow"))?;
    let code_extent = config
        .scan_extent_bytes()
        .checked_add(config.data_page_bytes)
        .and_then(|bytes| bytes.checked_add(MAX_PAGE_HEADER_BYTES))
        .ok_or_else(|| contract("quantized code extent memory overflow"))?;
    let route_nodes = config
        .directory_leaf_bytes
        .checked_mul(2)
        .ok_or_else(|| contract("quantized route memory overflow"))?;
    let candidate_work = candidates
        .checked_mul(MAX_STRING_BYTES + 192)
        .ok_or_else(|| contract("quantized candidate memory overflow"))?;
    prepared_query
        .checked_add(code_extent)
        .and_then(|bytes| bytes.checked_add(route_nodes))
        .and_then(|bytes| bytes.checked_add(candidate_work))
        .and_then(|bytes| bytes.checked_add(64 * 1024))
        .ok_or_else(|| contract("quantized query memory overflow"))
}

pub(crate) fn scrub_scratch_bytes(config: &PagedVectorConfig) -> Result<usize> {
    // One directory branch/leaf, one encoded+decoded route frontier per tree
    // level, one coalesced data extent, codec page scratch, and the streaming
    // artifact hash buffer. This is deliberately conservative and is reserved
    // before scrub performs its first I/O.
    let route_frontier = config
        .directory_leaf_bytes
        .checked_mul(MAX_ROUTE_HEIGHT as usize * 4 + 8)
        .ok_or_else(|| contract("paged vector scrub route memory overflow"))?;
    config
        .scan_extent_bytes()
        .checked_add(config.data_page_bytes.saturating_mul(3))
        .and_then(|bytes| bytes.checked_add(route_frontier))
        .and_then(|bytes| bytes.checked_add(config.directory_leaf_bytes.saturating_mul(3)))
        .and_then(|bytes| bytes.checked_add(256 * 1024))
        .and_then(|bytes| bytes.checked_add(MAX_PAGE_HEADER_BYTES))
        .ok_or_else(|| contract("paged vector scrub memory overflow"))
}

pub(crate) fn paged_base_bytes(root_memory_bytes: u64) -> Result<u64> {
    checked_add(INDEX_FIXED_V1, root_memory_bytes)
}
