use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract,
    index_deltas_memory_bytes,
};
use cognivium_index_api::{DeltaOperation, IndexDelta};

use crate::Data;

const INDEX_FIXED_V1: u64 = 2_048;
const BUILD_MULTIPLIER_V1: u64 = 16;
pub(crate) const INTERVAL_NODE_V1: u64 = 160;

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
        value.add_btree_entries(document.ordered_fields.len())?;
        for (field, scalar) in &document.ordered_fields {
            value.add_string_capacity(field.capacity())?;
            value.add_allocation(as_u64(scalar.allocation_bytes())?)?;
            value.add(32)?;
        }
    }
    value.add_btree_entries(data.exact.len())?;
    for ((tenant, field, field_value), ids) in &data.exact {
        add_strings(&mut value, [tenant, field, field_value])?;
        add_ids(&mut value, ids)?;
    }
    value.add_btree_entries(data.ordered.len())?;
    for ((tenant, field), postings) in &data.ordered {
        add_strings(&mut value, [tenant, field])?;
        value.add_btree_entries(postings.len())?;
        for (scalar, ids) in postings {
            value.add_allocation(as_u64(scalar.allocation_bytes())?)?;
            value.add(32)?;
            add_ids(&mut value, ids)?;
        }
    }
    value.add(data.temporal.memory_bytes()?)?;
    Ok(value.bytes())
}

fn add_strings<'a>(
    value: &mut MemoryEstimator,
    strings: impl IntoIterator<Item = &'a String>,
) -> Result<()> {
    for string in strings {
        value.add_string_capacity(string.capacity())?;
    }
    Ok(())
}

fn add_ids(value: &mut MemoryEstimator, ids: &std::collections::BTreeSet<String>) -> Result<()> {
    value.add_btree_entries(ids.len())?;
    add_strings(value, ids)
}

fn as_u64(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| contract("scalar allocation exceeds u64"))
}

pub(crate) fn build(deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let input = index_deltas_memory_bytes(deltas)?;
    let retained = checked_add(INDEX_FIXED_V1, checked_mul(input, BUILD_MULTIPLIER_V1)?)?;
    IndexMemoryEstimate::new(checked_add(retained, checked_mul(input, 2)?)?, retained)
}

pub(crate) fn apply(current: u64, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let input = index_deltas_memory_bytes(deltas)?;
    let retained = checked_add(current, checked_mul(input, BUILD_MULTIPLIER_V1)?)?;
    IndexMemoryEstimate::new(checked_add(retained, checked_mul(input, 2)?)?, retained)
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
