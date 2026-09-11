use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, index_deltas_memory_bytes,
};
use cognivium_index_api::{DeltaOperation, IndexDelta};

use crate::Data;

const INDEX_FIXED_V1: u64 = 1_024;
const BUILD_MULTIPLIER_V1: u64 = 8;

pub(crate) fn resident(data: &Data) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(INDEX_FIXED_V1)?;
    value.add_hash_entries(data.documents.capacity())?;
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

pub(crate) fn build(deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let input = index_deltas_memory_bytes(deltas)?;
    let retained = checked_add(INDEX_FIXED_V1, checked_mul(input, BUILD_MULTIPLIER_V1)?)?;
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
    let growth = checked_mul(input, BUILD_MULTIPLIER_V1)?;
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
