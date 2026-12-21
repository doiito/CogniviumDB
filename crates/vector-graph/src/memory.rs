use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract, to_u64,
};
use cognivium_index_api::{VectorBuildSpec, VectorMemoryInput};
use cognivium_types::{ResourceId, TenantId};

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
    build_with_layers(spec, input, layers)
}

pub(super) fn build_with_keys<'a>(
    spec: &VectorBuildSpec,
    input: VectorMemoryInput,
    keys: &mut dyn Iterator<Item = (&'a TenantId, &'a ResourceId)>,
) -> Result<IndexMemoryEstimate> {
    validate_spec(spec)?;
    validate_input(spec, input)?;
    let (mut layers, mut count, mut tenants, mut ids) = (0, 0, 0, 0);
    for (tenant, id) in keys {
        count = checked_add(count, 1)?;
        if count > input.point_count {
            return Err(contract("excess vector build identities"));
        }
        tenants = checked_add(tenants, to_u64(tenant.as_str().len())?)?;
        ids = checked_add(ids, to_u64(id.as_str().len())?)?;
        layers = checked_add(
            layers,
            1 + u64::from(crate::assigned_level(spec, tenant, id)),
        )?;
    }
    if (count, tenants, ids)
        != (
            input.point_count,
            input.tenant_bytes,
            input.resource_id_bytes,
        )
    {
        return Err(contract("vector build identity shape mismatch"));
    }
    build_with_layers(spec, input, layers)
}

fn build_with_layers(
    spec: &VectorBuildSpec,
    input: VectorMemoryInput,
    layers: u64,
) -> Result<IndexMemoryEstimate> {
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
    fn keyed_shape_matches_all_layers_on_skew_and_rejects_bad_dimensions() {
        let spec = VectorBuildSpec {
            dimension: 4,
            metric: VectorMetric::Cosine,
            curvature: 1.0,
            normalization: cognivium_index_api::VectorNormalization::None,
            max_neighbors: 8,
            max_layers: 4,
            build_seed: 1,
        };
        let tenant = TenantId::parse("tenant").unwrap();
        let high: Vec<_> = (0..2000)
            .map(|n| ResourceId::parse(format!("item-{n}")).unwrap())
            .filter(|id| crate::assigned_level(&spec, &tenant, id) == 3)
            .take(10)
            .collect();
        assert_eq!(high.len(), 10);
        let shape = VectorMemoryInput {
            point_count: 10,
            tenant_bytes: 60,
            resource_id_bytes: high.iter().map(|id| id.as_str().len() as u64).sum(),
            vector_elements: 40,
        };
        let keys = || high.iter().map(|id| (&tenant, id));
        let exact = build_with_keys(&spec, shape, &mut keys()).unwrap();
        assert_eq!(exact, build(&spec, shape).unwrap());
        assert_eq!(
            exact,
            build_with_keys(&spec, shape, &mut keys().rev()).unwrap()
        );
        assert!(build_with_keys(&spec, shape, &mut keys().take(9)).is_err());
        assert!(build_with_keys(&spec, shape, &mut keys().chain(keys())).is_err());
        for wrong in [
            VectorMemoryInput {
                resource_id_bytes: shape.resource_id_bytes + 1,
                ..shape
            },
            VectorMemoryInput {
                tenant_bytes: 62,
                ..shape
            },
            VectorMemoryInput {
                vector_elements: 41,
                ..shape
            },
            VectorMemoryInput {
                point_count: u64::MAX,
                ..shape
            },
        ] {
            assert!(build_with_keys(&spec, wrong, &mut keys()).is_err());
        }
        assert_eq!(
            build_with_keys(&spec, VectorMemoryInput::default(), &mut std::iter::empty()).unwrap(),
            build(&spec, VectorMemoryInput::default()).unwrap()
        );
    }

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
