use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, index_deltas_memory_bytes,
};
use cognivium_index_api::{DeltaOperation, IndexDelta};

use crate::{Data, Document, DocumentKey, ExactKey};

const INDEX_FIXED_V1: u64 = 1_024;
const BUILD_MULTIPLIER_V1: u64 = 8;

pub(crate) fn resident(data: &Data) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(INDEX_FIXED_V1)?;
    value.add_btree_entries(data.documents.len())?;
    for ((tenant, id), document) in &data.documents {
        value.add_string_capacity(tenant.capacity())?;
        value.add_string_capacity(id.capacity())?;
        value.add_btree_entries(document.fields.len())?;
        for (field, field_value) in &document.fields {
            value.add_string_capacity(field.capacity())?;
            value.add_string_capacity(field_value.capacity())?;
        }
        value.add_string_capacity(document.text.capacity())?;
        value.add_vec_capacity(document.vector.capacity(), 4)?;
    }
    value.add_btree_entries(data.exact.len())?;
    for ((tenant, field, field_value), ids) in &data.exact {
        value.add_string_capacity(tenant.capacity())?;
        value.add_string_capacity(field.capacity())?;
        value.add_string_capacity(field_value.capacity())?;
        value.add_btree_entries(ids.len())?;
        for id in ids {
            value.add_string_capacity(id.capacity())?;
        }
    }
    Ok(value.bytes())
}

// Only changed entries are charged during apply. The complete independent
// walk in resident() is used for verification, never on the write hot path.
pub(super) fn document(key: &DocumentKey, doc: &Document) -> Result<MemoryEstimator> {
    let mut bytes = MemoryEstimator::new();
    bytes.add_btree_entries(1)?;
    bytes.add_string_capacity(key.0.capacity())?;
    bytes.add_string_capacity(key.1.capacity())?;
    bytes.add_btree_entries(doc.fields.len())?;
    for (field, value) in &doc.fields {
        bytes.add_string_capacity(field.capacity())?;
        bytes.add_string_capacity(value.capacity())?;
    }
    bytes.add_string_capacity(doc.text.capacity())?;
    bytes.add_vec_capacity(doc.vector.capacity(), 4)?;
    Ok(bytes)
}

pub(super) fn posting_key(bytes: &mut MemoryEstimator, key: &ExactKey) -> Result<()> {
    bytes.add_btree_entries(1)?;
    bytes.add_string_capacity(key.0.capacity())?;
    bytes.add_string_capacity(key.1.capacity())?;
    bytes.add_string_capacity(key.2.capacity())?;
    Ok(())
}

pub(super) fn posting(bytes: &mut MemoryEstimator, capacity: usize) -> Result<()> {
    bytes.add_btree_entries(1)?;
    bytes.add_string_capacity(capacity)?;
    Ok(())
}

fn growth(input: u64, deltas: &[IndexDelta]) -> Result<u64> {
    // The input owns a single tenant and ID. A long pair can dominate
    // the estimate when copied to many distinct postings.
    let mut extra = MemoryEstimator::new();
    for d in deltas
        .iter()
        .filter(|d| d.operation == DeltaOperation::Upsert)
    {
        let mut pair = MemoryEstimator::new();
        pair.add_string_len(d.tenant.as_str().len())?;
        pair.add_string_len(d.resource_id.as_str().len())?;
        extra.add_product(
            cognivium_index_api::memory::to_u64(d.fields.len())?,
            pair.bytes(),
        )?;
    }
    checked_add(checked_mul(input, BUILD_MULTIPLIER_V1)?, extra.bytes())
}

pub(crate) fn build(deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let input = index_deltas_memory_bytes(deltas)?;
    let retained = checked_add(INDEX_FIXED_V1, growth(input, deltas)?)?;
    IndexMemoryEstimate::new(checked_add(retained, input)?, retained)
}

pub(crate) fn apply(current: u64, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let input = index_deltas_memory_bytes(deltas)?;
    let growth = growth(input, deltas)?;
    let retained = checked_add(current, growth)?;
    IndexMemoryEstimate::new(checked_add(retained, input)?, retained)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn estimates_are_monotonic_and_cover_empty_index() {
        let empty = resident(&Data::default()).unwrap();
        let plan = build(&[]).unwrap();
        assert!(plan.retained_bytes >= empty);
        assert!(plan.peak_bytes >= plan.retained_bytes);
    }
}
