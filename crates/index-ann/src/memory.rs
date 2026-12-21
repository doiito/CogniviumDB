use std::collections::BTreeMap;

use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract,
    index_deltas_memory_bytes, to_u64,
};
use cognivium_index_api::{
    ArtifactSnapshot, DeltaOperation, IndexDelta, VectorAlgorithm, VectorBuildSpec,
    VectorMemoryInput,
};

use crate::codec::VectorTableShape;
use crate::{DocumentKey, OverlayData, VectorRecord};

const INDEX_FIXED_V1: u64 = 2_048;

pub(crate) fn base_resident(
    graph_bytes: u64,
    records: &BTreeMap<DocumentKey, VectorRecord>,
) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(checked_add(INDEX_FIXED_V1, graph_bytes)?)?;
    value.add_btree_entries(records.len())?;
    for (key, record) in records {
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        value.add_vec_capacity(record.vector.capacity(), 4)?;
        value.add(16)?;
    }
    Ok(value.bytes())
}

pub(crate) fn overlay_bytes(overlay: &OverlayData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(256)?;
    value.add_btree_entries(overlay.changes.len())?;
    for (key, record) in &overlay.changes {
        value.add_string_capacity(key.tenant.capacity())?;
        value.add_string_capacity(key.id.capacity())?;
        if let Some(record) = record {
            value.add_vec_capacity(record.vector.capacity(), 4)?;
            value.add(16)?;
        }
    }
    Ok(value.bytes())
}

pub(crate) fn resident_from_parts(base: u64, overlay: u64) -> Result<u64> {
    checked_add(base, overlay)
}

fn input_shape(spec: &VectorBuildSpec, deltas: &[IndexDelta]) -> Result<VectorMemoryInput> {
    let mut input = VectorMemoryInput::default();
    for delta in deltas {
        if delta.operation != DeltaOperation::Upsert {
            continue;
        }
        let Some(vector) = &delta.vector else {
            continue;
        };
        if vector.len() != usize::try_from(spec.dimension).unwrap_or(usize::MAX)
            || vector.iter().any(|value| !value.is_finite())
        {
            return Err(contract("ANN memory input has an invalid vector"));
        }
        input.point_count = checked_add(input.point_count, 1)?;
        input.tenant_bytes = checked_add(input.tenant_bytes, to_u64(delta.tenant.as_str().len())?)?;
        input.resource_id_bytes = checked_add(
            input.resource_id_bytes,
            to_u64(delta.resource_id.as_str().len())?,
        )?;
        input.vector_elements = checked_add(input.vector_elements, to_u64(vector.len())?)?;
    }
    Ok(input)
}

fn records_shape(shape: VectorMemoryInput) -> Result<u64> {
    table_shape_bytes(VectorTableShape {
        records: shape.point_count,
        tenant_bytes: shape.tenant_bytes,
        resource_bytes: shape.resource_id_bytes,
        vector_elements: shape.vector_elements,
    })
}

fn table_shape_bytes(shape: VectorTableShape) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add_btree_entries(
        usize::try_from(shape.records).map_err(|_| contract("ANN record count exceeds usize"))?,
    )?;
    value.add_allocation(shape.tenant_bytes)?;
    value.add_product(shape.records, 32)?;
    value.add_allocation(shape.resource_bytes)?;
    value.add_product(shape.records, 32)?;
    value.add_allocation(checked_mul(shape.vector_elements, 8)?)?;
    value.add_product(shape.records, 48)?;
    Ok(value.bytes())
}

fn overlay_growth(deltas: &[IndexDelta]) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    let changed = deltas
        .iter()
        .filter(|delta| delta.operation != DeltaOperation::Noop)
        .count();
    value.add_btree_entries(changed)?;
    for delta in deltas
        .iter()
        .filter(|delta| delta.operation != DeltaOperation::Noop)
    {
        value.add_string_len(delta.tenant.as_str().len())?;
        value.add_string_len(delta.resource_id.as_str().len())?;
        if delta.operation == DeltaOperation::Upsert
            && let Some(vector) = &delta.vector
        {
            value.add_vec_capacity(vector.len(), 4)?;
            value.add(16)?;
        }
    }
    Ok(value.bytes())
}

pub(crate) fn build(
    spec: &VectorBuildSpec,
    algorithm: &dyn VectorAlgorithm,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    let input = input_shape(spec, deltas)?;
    // Match input_shape exactly. Repeated IDs are deliberately counted each
    // time, so later replacement or removal only reduces the set of nodes.
    let mut keys = deltas
        .iter()
        .filter(|d| d.operation == DeltaOperation::Upsert && d.vector.is_some())
        .map(|d| (&d.tenant, &d.resource_id));
    let algorithm_plan = algorithm
        .build_memory_with_keys(spec, input, &mut keys)?
        .validate()?;
    let records = records_shape(input)?;
    let retained = checked_add(
        INDEX_FIXED_V1 + 256,
        checked_add(records, algorithm_plan.retained_bytes)?,
    )?;
    let source = index_deltas_memory_bytes(deltas)?;
    let peak = checked_add(
        checked_mul(retained, 3)?,
        checked_add(algorithm_plan.peak_bytes, checked_mul(source, 2)?)?,
    )?;
    IndexMemoryEstimate::new(peak, retained)
}

pub(crate) fn open(
    spec: &VectorBuildSpec,
    max_documents: u64,
    algorithm: &dyn VectorAlgorithm,
    artifact: &ArtifactSnapshot,
) -> Result<IndexMemoryEstimate> {
    let vector_bytes = artifact
        .files
        .get(crate::VECTOR_FILE)
        .ok_or_else(|| contract("ANN vector artifact is missing"))?;
    let graph_bytes = artifact
        .files
        .get(crate::GRAPH_FILE)
        .ok_or_else(|| contract("ANN graph artifact is missing"))?;
    let table = crate::codec::inspect(spec, vector_bytes, max_documents)?;
    let algorithm_plan = algorithm.open_memory(spec, graph_bytes)?.validate()?;
    let retained = checked_add(
        INDEX_FIXED_V1 + 256,
        checked_add(table_shape_bytes(table)?, algorithm_plan.retained_bytes)?,
    )?;
    let peak = checked_add(
        retained,
        checked_add(
            algorithm_plan.peak_bytes,
            checked_mul(to_u64(vector_bytes.len())?, 2)?,
        )?,
    )?;
    IndexMemoryEstimate::new(peak, retained)
}

pub(crate) fn apply(
    current: u64,
    base: u64,
    spec: &VectorBuildSpec,
    deltas: &[IndexDelta],
) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == cognivium_index_api::DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let transient_clone = current.checked_sub(base).ok_or_else(|| {
        cognivium_index_api::memory::contract("ANN resident charge is below base")
    })?;
    input_shape(spec, deltas)?;
    let growth = overlay_growth(deltas)?;
    let retained = checked_add(current, growth)?;
    let source = index_deltas_memory_bytes(deltas)?;
    IndexMemoryEstimate::new(
        checked_add(retained, checked_add(transient_clone, source)?)?,
        retained,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_record_shape_is_bounded() {
        assert_eq!(records_shape(VectorMemoryInput::default()).unwrap(), 0);
    }
}
