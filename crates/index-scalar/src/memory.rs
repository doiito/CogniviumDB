use cognivium_common::Result;
use cognivium_index_api::memory::{
    HASH_ENTRY_OVERHEAD_V1, IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul,
    contract, index_deltas_memory_bytes, to_u64,
};
use cognivium_index_api::{DeltaOperation, IndexDelta, OrderedScalar};

use crate::Data;

const INDEX_FIXED_V1: u64 = 2_048;
const DOCUMENT_FIXED_V1: u64 = 64;
const ORDERED_SCALAR_FIXED_V1: u64 = 32;
const PREPARED_INTERVAL_V1: u64 = 32;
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
            value.add(ORDERED_SCALAR_FIXED_V1)?;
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
    let retained = checked_add(
        INDEX_FIXED_V1,
        checked_add(retained_growth(deltas)?, document_hash_bytes(0, 0, deltas)?)?,
    )?;
    let peak = checked_add(checked_add(retained, input)?, prepared_bytes(deltas.len())?)?;
    IndexMemoryEstimate::new(peak, retained)
}

pub(crate) fn apply(
    current: u64,
    document_len: usize,
    document_capacity: usize,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let input = index_deltas_memory_bytes(deltas)?;
    let retained = checked_add(
        current,
        checked_add(
            retained_growth(deltas)?,
            document_hash_bytes(document_len, document_capacity, deltas)?,
        )?,
    )?;
    let peak = checked_add(checked_add(retained, input)?, prepared_bytes(deltas.len())?)?;
    IndexMemoryEstimate::new(peak, retained)
}

fn retained_growth(deltas: &[IndexDelta]) -> Result<u64> {
    deltas.iter().try_fold(0_u64, |total, delta| {
        if delta.operation != DeltaOperation::Upsert {
            return Ok(total);
        }
        checked_add(total, upsert_growth(delta)?)
    })
}

fn upsert_growth(delta: &IndexDelta) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    add_len_strings(
        &mut value,
        [delta.tenant.as_str(), delta.resource_id.as_str()],
    )?;
    value.add(DOCUMENT_FIXED_V1)?;

    value.add_btree_entries(delta.fields.len())?;
    for (field, field_value) in &delta.fields {
        add_len_strings(&mut value, [field.as_str(), field_value.as_str()])?;

        // exact outer key and its ID-set entry, with independent String
        // owners in both collections.
        value.add_btree_entries(2)?;
        add_len_strings(
            &mut value,
            [
                delta.tenant.as_str(),
                field.as_str(),
                field_value.as_str(),
                delta.resource_id.as_str(),
            ],
        )?;
    }

    value.add_btree_entries(delta.ordered_fields.len())?;
    for (field, scalar) in &delta.ordered_fields {
        value.add_string_len(field.len())?;
        add_scalar(&mut value, scalar)?;

        // ordered field map, scalar posting map and ID-set entry. Repeated
        // keys are still charged as unique, making replacements conservative.
        value.add_btree_entries(3)?;
        add_len_strings(
            &mut value,
            [
                delta.tenant.as_str(),
                field.as_str(),
                delta.resource_id.as_str(),
            ],
        )?;
        add_scalar(&mut value, scalar)?;
    }

    // TemporalPostings owns one tenant key in the worst case and one interval
    // node plus ID for every live document.
    value.add_btree_entries(1)?;
    value.add_string_len(delta.tenant.as_str().len())?;
    value.add(INTERVAL_NODE_V1)?;
    value.add_string_len(delta.resource_id.as_str().len())?;
    Ok(value.bytes())
}

fn document_hash_bytes(
    document_len: usize,
    document_capacity: usize,
    deltas: &[IndexDelta],
) -> Result<u64> {
    let upserts = deltas
        .iter()
        .filter(|delta| delta.operation == DeltaOperation::Upsert)
        .count();
    let target_documents = checked_add(to_u64(document_len)?, to_u64(upserts)?)?;
    let maximum_capacity = checked_mul(target_documents, 3)?;
    let additional_slots = maximum_capacity.saturating_sub(to_u64(document_capacity)?);
    checked_mul(additional_slots, HASH_ENTRY_OVERHEAD_V1)
}

fn add_scalar(value: &mut MemoryEstimator, scalar: &OrderedScalar) -> Result<()> {
    value.add_allocation(as_u64(scalar.allocation_bytes())?)?;
    value.add(ORDERED_SCALAR_FIXED_V1)?;
    Ok(())
}

fn add_len_strings<'a>(
    value: &mut MemoryEstimator,
    strings: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    for string in strings {
        value.add_string_len(string.len())?;
    }
    Ok(())
}

fn prepared_bytes(delta_count: usize) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add_vec_capacity(delta_count, PREPARED_INTERVAL_V1)?;
    Ok(value.bytes())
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
