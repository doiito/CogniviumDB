use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, contract, index_deltas_memory_bytes,
};
use cognivium_index_api::{DeltaOperation, IndexDelta};

use crate::config::PagedVectorConfig;
use crate::model::OverlayData;

const INDEX_FIXED_V1: u64 = 4_096;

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

pub(crate) fn paged_base_bytes(root_memory_bytes: u64) -> Result<u64> {
    checked_add(INDEX_FIXED_V1, root_memory_bytes)
}
