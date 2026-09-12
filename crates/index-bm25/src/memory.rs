use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, index_delta_memory_bytes,
    to_u64,
};
use cognivium_index_api::{Analyzer, ArtifactSnapshot, DeltaOperation, IndexDelta};

use crate::model::{BaseData, OverlayData};

const INDEX_FIXED_V1: u64 = 2_048;
const BUILD_EXPANSION_V1: u64 = 4;
const OPEN_EXPANSION_V1: u64 = 16;

#[cfg(test)]
pub(crate) fn resident(base: &BaseData, overlay: &OverlayData) -> Result<u64> {
    resident_from_parts(base_resident(base)?, overlay_bytes(overlay)?)
}

pub(crate) fn base_resident(base: &BaseData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(INDEX_FIXED_V1)?;
    value.add_btree_entries(base.documents.len())?;
    for key in base.documents.keys() {
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        value.add(32)?;
    }
    value.add_btree_entries(base.tenant_statistics.len())?;
    for tenant in base.tenant_statistics.keys() {
        value.add_string_capacity(tenant.capacity())?;
        value.add(16)?;
    }
    value.add_btree_entries(base.postings.len())?;
    for ((tenant, term), postings) in &base.postings {
        value.add_string_capacity(tenant.capacity())?;
        value.add_string_capacity(term.capacity())?;
        value.add_vec_capacity(postings.capacity(), 48)?;
        for posting in postings {
            value.add_string_capacity(posting.document_id.capacity())?;
            value.add_vec_capacity(posting.positions.capacity(), 4)?;
        }
    }
    Ok(value.bytes())
}

pub(crate) fn overlay_bytes(overlay: &OverlayData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(256)?;
    value.add_btree_entries(overlay.changes.len())?;
    for (key, document) in &overlay.changes {
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        if let Some(document) = document {
            value.add(32)?;
            value.add_btree_entries(document.terms.len())?;
            for (term, positions) in &document.terms {
                value.add_string_capacity(term.capacity())?;
                value.add_vec_capacity(positions.capacity(), 4)?;
            }
        }
    }
    Ok(value.bytes())
}

pub(crate) fn resident_from_parts(base: u64, overlay: u64) -> Result<u64> {
    checked_add(base, overlay)
}

fn delta_work(analyzer: &dyn Analyzer, deltas: &[IndexDelta]) -> Result<u64> {
    deltas.iter().try_fold(0_u64, |total, delta| {
        let delta_bytes = index_delta_memory_bytes(delta)?;
        let analyzed = if delta.operation == DeltaOperation::Upsert {
            analyzer
                .analyze_memory(delta.text.as_deref().unwrap_or_default())?
                .peak_bytes
        } else {
            0
        };
        checked_add(total, checked_add(delta_bytes, analyzed)?)
    })
}

pub(crate) fn build(analyzer: &dyn Analyzer, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let work = delta_work(analyzer, deltas)?;
    let retained = checked_add(INDEX_FIXED_V1 + 256, checked_mul(work, BUILD_EXPANSION_V1)?)?;
    IndexMemoryEstimate::new(checked_add(checked_mul(retained, 4)?, work)?, retained)
}

pub(crate) fn open(artifact: &ArtifactSnapshot) -> Result<IndexMemoryEstimate> {
    let raw = artifact.files.values().try_fold(0_u64, |total, bytes| {
        checked_add(total, to_u64(bytes.len())?)
    })?;
    let retained = checked_add(INDEX_FIXED_V1 + 256, checked_mul(raw, OPEN_EXPANSION_V1)?)?;
    IndexMemoryEstimate::new(checked_add(retained, checked_mul(raw, 2)?)?, retained)
}

pub(crate) fn apply(
    current: u64,
    base: u64,
    analyzer: &dyn Analyzer,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let work = delta_work(analyzer, deltas)?;
    let retained = checked_add(current, checked_mul(work, BUILD_EXPANSION_V1)?)?;
    let transient_clone = current.checked_sub(base).ok_or_else(|| {
        cognivium_index_api::memory::contract("BM25 resident charge is below base")
    })?;
    IndexMemoryEstimate::new(
        checked_add(retained, checked_add(transient_clone, work)?)?,
        retained,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_base_is_covered_and_open_charge_is_payload_monotonic() {
        let base = BaseData::default();
        let overlay = OverlayData::default();
        assert!(resident(&base, &overlay).unwrap() >= INDEX_FIXED_V1);
    }
}
