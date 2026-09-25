use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract, to_u64,
};
use cognivium_index_api::{VectorBuildSpec, VectorMemoryInput};

use crate::{Graph, validate_spec};

const GRAPH_FIXED_V1: u64 = 2_048;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct GraphShape {
    pub nodes: u64,
    pub tenant_bytes: u64,
    pub resource_bytes: u64,
    pub vector_elements: u64,
    pub layers: u64,
    pub neighbors: u64,
}

pub(crate) fn resident(graph: &Graph) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(GRAPH_FIXED_V1)?;
    value.add_vec_capacity(graph.nodes.capacity(), 96)?;
    for node in &graph.nodes {
        value.add_string_capacity(node.tenant.allocation_bytes())?;
        value.add_string_capacity(node.resource_id.allocation_bytes())?;
        value.add_vec_capacity(node.vector.capacity(), 4)?;
        value.add_vec_capacity(node.neighbors.capacity(), 24)?;
        for layer in &node.neighbors {
            value.add_vec_capacity(layer.capacity(), 4)?;
        }
    }
    value.add_btree_entries(graph.entries.len())?;
    for tenant in graph.entries.keys() {
        value.add_string_capacity(tenant.allocation_bytes())?;
    }
    value.add_btree_entries(graph.lookup.len())?;
    for (tenant, resource) in graph.lookup.keys() {
        value.add_string_capacity(tenant.allocation_bytes())?;
        value.add_string_capacity(resource.allocation_bytes())?;
    }
    Ok(value.bytes())
}

pub(crate) fn build(
    spec: &VectorBuildSpec,
    input: VectorMemoryInput,
) -> Result<IndexMemoryEstimate> {
    validate_spec(spec)?;
    validate_input(spec, input)?;
    let layers = checked_mul(input.point_count, u64::from(spec.max_layers))?;
    let shape = GraphShape {
        nodes: input.point_count,
        tenant_bytes: input.tenant_bytes,
        resource_bytes: input.resource_id_bytes,
        vector_elements: input.vector_elements,
        layers,
        neighbors: checked_mul(layers, u64::from(spec.max_neighbors))?,
    };
    let retained = shape_bytes(shape)?;
    let input_copy = checked_add(
        checked_add(input.tenant_bytes, input.resource_id_bytes)?,
        checked_mul(input.vector_elements, 4)?,
    )?;
    IndexMemoryEstimate::new(
        checked_add(checked_mul(retained, 3)?, checked_mul(input_copy, 2)?)?,
        retained,
    )
}

pub(crate) fn open(shape: GraphShape, encoded_bytes: usize) -> Result<IndexMemoryEstimate> {
    let retained = shape_bytes(shape)?;
    IndexMemoryEstimate::new(
        checked_add(retained, checked_add(retained / 2, to_u64(encoded_bytes)?)?)?,
        retained,
    )
}

fn validate_input(spec: &VectorBuildSpec, input: VectorMemoryInput) -> Result<()> {
    let expected_elements = checked_mul(input.point_count, u64::from(spec.dimension))?;
    let maximum_identity = checked_mul(input.point_count, 4_096)?;
    if input.point_count > u64::from(u32::MAX)
        || input.vector_elements != expected_elements
        || input.tenant_bytes < input.point_count
        || input.tenant_bytes > maximum_identity
        || input.resource_id_bytes < input.point_count
        || input.resource_id_bytes > maximum_identity
    {
        return Err(contract(
            "vector memory input does not match the build spec",
        ));
    }
    Ok(())
}

fn shape_bytes(shape: GraphShape) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(GRAPH_FIXED_V1)?;
    value.add_allocation(checked_mul(shape.nodes, 192)?)?;
    value.add_allocation(checked_mul(shape.vector_elements, 8)?)?;
    value.add_product(shape.nodes, 32)?;
    value.add_allocation(checked_mul(shape.layers, 48)?)?;
    value.add_product(shape.nodes, 32)?;
    value.add_product(shape.layers, 32)?;
    value.add_allocation(checked_mul(shape.neighbors, 8)?)?;
    value.add_allocation(shape.tenant_bytes)?;
    value.add_product(shape.nodes, 32)?;
    value.add_allocation(shape.resource_bytes)?;
    value.add_product(shape.nodes, 32)?;

    value.add_product(shape.nodes, 192)?;
    value.add_allocation(shape.tenant_bytes)?;
    value.add_product(shape.nodes, 32)?;

    value.add_product(shape.nodes, 192)?;
    value.add_allocation(shape.tenant_bytes)?;
    value.add_product(shape.nodes, 32)?;
    value.add_allocation(shape.resource_bytes)?;
    value.add_product(shape.nodes, 32)?;
    Ok(value.bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_index_api::VectorMetric;

    #[test]
    fn build_shape_rejects_dimension_mismatch_and_is_monotonic() {
        let spec = VectorBuildSpec {
            dimension: 4,
            metric: VectorMetric::Cosine,
            curvature: 1.0,
            normalization: cognivium_index_api::VectorNormalization::None,
            max_neighbors: 8,
            max_layers: 4,
            build_seed: 1,
        };
        let one = VectorMemoryInput {
            point_count: 1,
            tenant_bytes: 1,
            resource_id_bytes: 1,
            vector_elements: 4,
        };
        let two = VectorMemoryInput {
            point_count: 2,
            tenant_bytes: 2,
            resource_id_bytes: 2,
            vector_elements: 8,
        };
        assert!(build(&spec, two).unwrap().peak_bytes > build(&spec, one).unwrap().peak_bytes);
        assert_eq!(
            build(
                &spec,
                VectorMemoryInput {
                    vector_elements: 3,
                    ..one
                }
            )
            .unwrap_err()
            .code,
            "INDEX_MEMORY_CONTRACT"
        );
    }
}
