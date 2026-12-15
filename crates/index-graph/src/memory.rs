use cognivium_common::Result;
use cognivium_index_api::memory::{
    IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul, contract,
    index_deltas_memory_bytes, to_u64,
};
use cognivium_index_api::{DeltaOperation, IndexDelta};

use crate::config::GraphConfig;
use crate::model::{BaseData, EdgeDocument, EdgeKey, OverlayData, VertexKey};

const INDEX_FIXED_V1: u64 = 4_096;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RowsShape {
    pub edges: u64,
    pub tenant_bytes: u64,
    pub edge_id_bytes: u64,
    pub source_id_bytes: u64,
    pub destinations: u64,
    pub destination_tenant_bytes: u64,
    pub destination_id_bytes: u64,
    pub relationship_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TopologyShape {
    pub vertices: u64,
    pub vertex_tenant_bytes: u64,
    pub vertex_id_bytes: u64,
    pub edges: u64,
    pub edge_tenant_bytes: u64,
    pub edge_id_bytes: u64,
    pub csr_offsets: u64,
    pub csr_adjacency: u64,
    pub csc_offsets: u64,
    pub csc_adjacency: u64,
}

pub(crate) fn base_resident(base: &BaseData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(INDEX_FIXED_V1)?;
    value.add_btree_entries(base.documents.len())?;
    for (key, document) in &base.documents {
        add_edge_key(&mut value, key)?;
        add_document(&mut value, document)?;
    }
    let parts = base.topology.parts();
    value.add_vec_capacity(parts.vertices.capacity(), 48)?;
    for vertex in &parts.vertices {
        add_vertex(&mut value, vertex)?;
    }
    value.add_vec_capacity(parts.edges.capacity(), 48)?;
    for edge in &parts.edges {
        add_edge_key(&mut value, &edge.id)?;
    }
    value.add_vec_capacity(parts.csr_offsets.capacity(), 4)?;
    value.add_vec_capacity(parts.csr_edge_ordinals.capacity(), 4)?;
    value.add_vec_capacity(parts.csc_offsets.capacity(), 4)?;
    value.add_vec_capacity(parts.csc_edge_ordinals.capacity(), 4)?;
    value.add_btree_entries(parts.vertices.len())?;
    for vertex in &parts.vertices {
        add_vertex(&mut value, vertex)?;
    }
    value.add_btree_entries(parts.edges.len())?;
    for edge in &parts.edges {
        add_edge_key(&mut value, &edge.id)?;
    }
    Ok(value.bytes())
}

pub(crate) fn overlay_bytes(overlay: &OverlayData) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add(512)?;
    value.add_btree_entries(overlay.changes.len())?;
    for (key, document) in &overlay.changes {
        add_edge_key(&mut value, key)?;
        if let Some(document) = document {
            add_document(&mut value, document)?;
        }
    }
    add_adjacency_map(&mut value, &overlay.outgoing)?;
    add_adjacency_map(&mut value, &overlay.incoming)?;
    value.add_btree_entries(overlay.vertex_refs.len())?;
    for vertex in overlay.vertex_refs.keys() {
        add_vertex(&mut value, vertex)?;
    }
    Ok(value.bytes())
}

pub(crate) fn resident_from_parts(base: u64, overlay: u64) -> Result<u64> {
    checked_add(base, overlay)
}

fn add_adjacency_map(
    value: &mut MemoryEstimator,
    map: &std::collections::BTreeMap<VertexKey, std::collections::BTreeSet<EdgeKey>>,
) -> Result<()> {
    value.add_btree_entries(map.len())?;
    for (vertex, edges) in map {
        add_vertex(value, vertex)?;
        value.add_btree_entries(edges.len())?;
        for edge in edges {
            add_edge_key(value, edge)?;
        }
    }
    Ok(())
}

fn add_edge_key(value: &mut MemoryEstimator, key: &EdgeKey) -> Result<()> {
    value.add_string_capacity(key.tenant.capacity())?;
    value.add_string_capacity(key.id.capacity())?;
    Ok(())
}

fn add_vertex(value: &mut MemoryEstimator, vertex: &VertexKey) -> Result<()> {
    value.add_string_capacity(vertex.tenant.capacity())?;
    value.add_string_capacity(vertex.id.capacity())?;
    Ok(())
}

fn add_document(value: &mut MemoryEstimator, document: &EdgeDocument) -> Result<()> {
    value.add(96)?;
    add_vertex(value, &document.source)?;
    if let Some(destination) = &document.destination {
        add_vertex(value, destination)?;
    }
    value.add_string_capacity(document.relationship_type.capacity())?;
    Ok(())
}

fn shape_bytes(rows: RowsShape, topology: TopologyShape) -> Result<u64> {
    let mut value = MemoryEstimator::new();
    value.add_btree_entries(to_usize_count(rows.edges)?)?;
    add_string_group(&mut value, rows.tenant_bytes, rows.edges)?;
    add_string_group(&mut value, rows.edge_id_bytes, rows.edges)?;
    add_string_group(&mut value, rows.tenant_bytes, rows.edges)?;
    add_string_group(&mut value, rows.source_id_bytes, rows.edges)?;
    add_string_group(&mut value, rows.destination_tenant_bytes, rows.destinations)?;
    add_string_group(&mut value, rows.destination_id_bytes, rows.destinations)?;
    add_string_group(&mut value, rows.relationship_bytes, rows.edges)?;
    value.add_product(rows.edges, 96)?;

    value.add_allocation(checked_mul(topology.vertices, 48)?)?;
    add_string_group(&mut value, topology.vertex_tenant_bytes, topology.vertices)?;
    add_string_group(&mut value, topology.vertex_id_bytes, topology.vertices)?;
    value.add_allocation(checked_mul(topology.edges, 48)?)?;
    add_string_group(&mut value, topology.edge_tenant_bytes, topology.edges)?;
    add_string_group(&mut value, topology.edge_id_bytes, topology.edges)?;
    // Keep the original conservative admission envelope for both layouts.
    add_decoded_vec_bound(&mut value, topology.csr_offsets, 8)?;
    add_decoded_vec_bound(&mut value, topology.csr_adjacency, 4)?;
    add_decoded_vec_bound(&mut value, topology.csc_offsets, 8)?;
    add_decoded_vec_bound(&mut value, topology.csc_adjacency, 4)?;

    value.add_product(topology.vertices, 192)?;
    add_string_group(&mut value, topology.vertex_tenant_bytes, topology.vertices)?;
    add_string_group(&mut value, topology.vertex_id_bytes, topology.vertices)?;
    value.add_product(topology.edges, 192)?;
    add_string_group(&mut value, topology.edge_tenant_bytes, topology.edges)?;
    add_string_group(&mut value, topology.edge_id_bytes, topology.edges)?;
    Ok(value.bytes())
}

fn add_string_group(value: &mut MemoryEstimator, bytes: u64, count: u64) -> Result<()> {
    value.add_allocation(bytes)?;
    value.add_product(count, 32)?;
    Ok(())
}

fn add_decoded_vec_bound(value: &mut MemoryEstimator, count: u64, element: u64) -> Result<()> {
    // Result-collecting codec iterators do not promise exact Vec capacity.
    // A two-times growth bound is stable across allocator and architecture.
    value.add_allocation(checked_mul(checked_mul(count, 2)?, element)?)?;
    Ok(())
}

fn to_usize_count(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| contract("graph entry count exceeds usize"))
}

fn build_shapes(deltas: &[IndexDelta]) -> Result<(RowsShape, TopologyShape)> {
    let mut rows = RowsShape::default();
    let mut topology = TopologyShape::default();
    for delta in deltas {
        if delta.operation != DeltaOperation::Upsert {
            continue;
        }
        let graph = delta
            .graph
            .as_ref()
            .ok_or_else(|| contract("graph upsert lacks typed edge data"))?;
        let tenant = to_u64(delta.tenant.as_str().len())?;
        let edge_id = to_u64(delta.resource_id.as_str().len())?;
        let source_id = to_u64(graph.source.as_str().len())?;
        rows.edges = checked_add(rows.edges, 1)?;
        rows.tenant_bytes = checked_add(rows.tenant_bytes, tenant)?;
        rows.edge_id_bytes = checked_add(rows.edge_id_bytes, edge_id)?;
        rows.source_id_bytes = checked_add(rows.source_id_bytes, source_id)?;
        rows.relationship_bytes = checked_add(
            rows.relationship_bytes,
            to_u64(graph.relationship_type.len())?,
        )?;

        topology.vertices = checked_add(topology.vertices, 1)?;
        topology.vertex_tenant_bytes = checked_add(topology.vertex_tenant_bytes, tenant)?;
        topology.vertex_id_bytes = checked_add(topology.vertex_id_bytes, source_id)?;
        topology.edges = checked_add(topology.edges, 1)?;
        topology.edge_tenant_bytes = checked_add(topology.edge_tenant_bytes, tenant)?;
        topology.edge_id_bytes = checked_add(topology.edge_id_bytes, edge_id)?;
        topology.csr_adjacency = checked_add(topology.csr_adjacency, 1)?;
        if let Some(destination) = &graph.destination {
            let destination_id = to_u64(destination.as_str().len())?;
            rows.destinations = checked_add(rows.destinations, 1)?;
            rows.destination_tenant_bytes = checked_add(rows.destination_tenant_bytes, tenant)?;
            rows.destination_id_bytes = checked_add(rows.destination_id_bytes, destination_id)?;
            topology.vertices = checked_add(topology.vertices, 1)?;
            topology.vertex_tenant_bytes = checked_add(topology.vertex_tenant_bytes, tenant)?;
            topology.vertex_id_bytes = checked_add(topology.vertex_id_bytes, destination_id)?;
            topology.csc_adjacency = checked_add(topology.csc_adjacency, 1)?;
        }
    }
    topology.csr_offsets = checked_add(topology.vertices, 1)?;
    topology.csc_offsets = checked_add(topology.vertices, 1)?;
    Ok((rows, topology))
}

pub(crate) fn build(deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    let (rows, topology) = build_shapes(deltas)?;
    let retained = checked_add(INDEX_FIXED_V1 + 512, shape_bytes(rows, topology)?)?;
    let input = index_deltas_memory_bytes(deltas)?;
    IndexMemoryEstimate::new(
        checked_add(checked_mul(retained, 4)?, checked_mul(input, 2)?)?,
        retained,
    )
}

pub(crate) fn open(
    artifact: &cognivium_index_api::ArtifactSnapshot,
    config: &GraphConfig,
) -> Result<IndexMemoryEstimate> {
    let rows = crate::codec::inspect_rows(
        artifact
            .files
            .get(crate::EDGE_FILE)
            .ok_or_else(|| contract("graph edge artifact is missing"))?,
        config,
    )?;
    let topology = crate::codec::inspect_topology(
        artifact
            .files
            .get(crate::TOPOLOGY_FILE)
            .ok_or_else(|| contract("graph topology artifact is missing"))?,
        config,
    )?;
    let retained = checked_add(INDEX_FIXED_V1 + 512, shape_bytes(rows, topology)?)?;
    IndexMemoryEstimate::new(checked_add(retained, retained / 2)?, retained)
}

pub(crate) fn apply(current: u64, base: u64, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
    if deltas
        .iter()
        .all(|delta| delta.operation == cognivium_index_api::DeltaOperation::Noop)
    {
        return Ok(IndexMemoryEstimate::retained(current));
    }
    let transient_clone = current.checked_sub(base).ok_or_else(|| {
        cognivium_index_api::memory::contract("graph resident charge is below base")
    })?;
    let input = index_deltas_memory_bytes(deltas)?;
    let growth = checked_mul(input, 24)?;
    let retained = checked_add(current, growth)?;
    IndexMemoryEstimate::new(
        checked_add(
            retained,
            checked_add(transient_clone, checked_mul(input, 8)?)?,
        )?,
        retained,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_shapes_cover_empty_base() {
        let shaped = shape_bytes(RowsShape::default(), TopologyShape::default()).unwrap();
        assert_eq!(shaped, 0);
    }

    #[test]
    fn compact_offsets_charge_the_two_actual_capacities() {
        let mut base = BaseData::build(Default::default()).unwrap();
        let initial = base_resident(&base).unwrap();
        let mut parts = base.topology.into_parts();
        let original = parts.csr_offsets.capacity() + parts.csc_offsets.capacity();
        parts.csr_offsets.reserve_exact(257);
        parts.csc_offsets.reserve_exact(513);
        let added = parts.csr_offsets.capacity() + parts.csc_offsets.capacity() - original;
        base.topology =
            cognivium_graph_topology::compact::CsrCscTopology::from_parts(parts).unwrap();
        assert_eq!(base_resident(&base).unwrap() - initial, added as u64 * 4);
    }
}
