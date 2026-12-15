use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_graph_topology::{
    TopologyEntry,
    compact::{CsrCscTopology, TopologyParts},
};
use cognivium_types::CommitSeq;

use crate::config::GraphConfig;
use crate::memory::{RowsShape, TopologyShape};
use crate::model::{EdgeDocument, EdgeKey, VertexKey};

const ROW_MAGIC_V1: &[u8; 8] = b"CGGEDG01";
const ROW_MAGIC_V2: &[u8; 8] = b"CGGEDG02";
const TOPOLOGY_MAGIC_V1: &[u8; 8] = b"CGGTOP01";
const TOPOLOGY_MAGIC_V2: &[u8; 8] = b"CGGTOP02";
const MAX_ID_BYTES: usize = 4_096;

#[cfg(test)]
mod compact_offsets;

pub(crate) fn encode_rows(documents: &BTreeMap<EdgeKey, EdgeDocument>) -> Result<Vec<u8>> {
    let shape = rows_shape(documents)?;
    let mut output = ROW_MAGIC_V2.to_vec();
    put_rows_shape(&mut output, shape);
    put_u64(&mut output, length(documents.len())?);
    for (key, document) in documents {
        put_string(&mut output, &key.tenant, MAX_ID_BYTES)?;
        put_string(&mut output, &key.id, MAX_ID_BYTES)?;
        put_string(&mut output, &document.source.id, MAX_ID_BYTES)?;
        match &document.destination {
            Some(destination) => {
                output.push(1);
                put_string(&mut output, &destination.id, MAX_ID_BYTES)?;
            }
            None => output.push(0),
        }
        put_string(&mut output, &document.relationship_type, MAX_ID_BYTES)?;
        put_i64(&mut output, document.valid_from);
        match document.valid_to {
            Some(valid_to) => {
                output.push(1);
                put_i64(&mut output, valid_to);
            }
            None => output.push(0),
        }
        put_u64(&mut output, document.source_commit.0);
    }
    Ok(output)
}

pub(crate) fn decode_rows(
    bytes: &[u8],
    config: &GraphConfig,
) -> Result<BTreeMap<EdgeKey, EdgeDocument>> {
    let (mut reader, declared) = row_reader(bytes, config)?;
    let count = reader.count(config.max_edges, 30)?;
    if declared.is_some_and(|shape| shape.edges != count as u64) {
        return Err(corrupt("edge row count differs from shape header"));
    }
    let mut remaining_shape = declared;
    let mut observed = RowsShape {
        edges: count as u64,
        ..RowsShape::default()
    };
    let mut documents = BTreeMap::new();
    let mut previous: Option<EdgeKey> = None;
    for _ in 0..count {
        let tenant = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.tenant_bytes),
        )?;
        observed.tenant_bytes = checked_shape_add(observed.tenant_bytes, tenant.len() as u64)?;
        let id = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.edge_id_bytes),
        )?;
        observed.edge_id_bytes = checked_shape_add(observed.edge_id_bytes, id.len() as u64)?;
        let key = EdgeKey { tenant, id };
        if previous.as_ref().is_some_and(|value| value >= &key) {
            return Err(corrupt("edge rows are not strictly ordered"));
        }
        let source_id = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.source_id_bytes),
        )?;
        observed.source_id_bytes =
            checked_shape_add(observed.source_id_bytes, source_id.len() as u64)?;
        let source = VertexKey {
            tenant: key.tenant.clone(),
            id: source_id,
        };
        let destination = match reader.flag()? {
            true => {
                if let Some(shape) = &mut remaining_shape {
                    consume_shape_bytes(&mut shape.destinations, 1)?;
                    consume_shape_bytes(
                        &mut shape.destination_tenant_bytes,
                        key.tenant.len() as u64,
                    )?;
                }
                let id = reader.string_budgeted(
                    MAX_ID_BYTES,
                    remaining_shape
                        .as_mut()
                        .map(|shape| &mut shape.destination_id_bytes),
                )?;
                observed.destinations = checked_shape_add(observed.destinations, 1)?;
                observed.destination_tenant_bytes =
                    checked_shape_add(observed.destination_tenant_bytes, key.tenant.len() as u64)?;
                observed.destination_id_bytes =
                    checked_shape_add(observed.destination_id_bytes, id.len() as u64)?;
                Some(VertexKey {
                    tenant: key.tenant.clone(),
                    id,
                })
            }
            false => None,
        };
        let relationship_type = reader.string_budgeted(
            usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX),
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.relationship_bytes),
        )?;
        observed.relationship_bytes =
            checked_shape_add(observed.relationship_bytes, relationship_type.len() as u64)?;
        let valid_from = reader.i64()?;
        let valid_to = reader.flag()?.then(|| reader.i64()).transpose()?;
        let document = EdgeDocument {
            source,
            destination,
            relationship_type,
            valid_from,
            valid_to,
            source_commit: CommitSeq(reader.u64()?),
        };
        previous = Some(key.clone());
        if documents.insert(key, document).is_some() {
            return Err(corrupt("duplicate edge row"));
        }
    }
    reader.finish()?;
    if remaining_shape.is_some_and(|shape| {
        shape.destinations != 0
            || shape.tenant_bytes != 0
            || shape.edge_id_bytes != 0
            || shape.source_id_bytes != 0
            || shape.destination_tenant_bytes != 0
            || shape.destination_id_bytes != 0
            || shape.relationship_bytes != 0
    }) {
        return Err(corrupt("edge row shape header is not fully consumed"));
    }
    if declared.is_some_and(|shape| shape != observed) {
        return Err(corrupt("edge row shape header is inconsistent"));
    }
    Ok(documents)
}

pub(crate) fn inspect_rows(bytes: &[u8], config: &GraphConfig) -> Result<RowsShape> {
    let (mut reader, declared) = row_reader(bytes, config)?;
    if let Some(shape) = declared {
        validate_rows_shape(shape, config, reader.remaining())?;
        return Ok(shape);
    }
    let count = reader.count(config.max_edges, 30)?;
    let mut shape = RowsShape {
        edges: u64::try_from(count).map_err(|_| corrupt("edge count overflow"))?,
        ..RowsShape::default()
    };
    for _ in 0..count {
        let tenant = reader.skip_string(MAX_ID_BYTES)?;
        shape.tenant_bytes = checked_shape_add(shape.tenant_bytes, tenant)?;
        shape.edge_id_bytes =
            checked_shape_add(shape.edge_id_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
        shape.source_id_bytes =
            checked_shape_add(shape.source_id_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
        if reader.flag()? {
            shape.destinations = shape
                .destinations
                .checked_add(1)
                .ok_or_else(|| corrupt("destination count overflow"))?;
            shape.destination_tenant_bytes =
                checked_shape_add(shape.destination_tenant_bytes, tenant)?;
            shape.destination_id_bytes = checked_shape_add(
                shape.destination_id_bytes,
                reader.skip_string(MAX_ID_BYTES)?,
            )?;
        }
        shape.relationship_bytes = checked_shape_add(
            shape.relationship_bytes,
            reader.skip_string(
                usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX),
            )?,
        )?;
        reader.i64()?;
        if reader.flag()? {
            reader.i64()?;
        }
        reader.u64()?;
    }
    reader.finish()?;
    Ok(shape)
}

pub(crate) fn encode_topology(topology: &CsrCscTopology<VertexKey, EdgeKey>) -> Result<Vec<u8>> {
    let parts = topology.parts();
    let shape = topology_shape(parts)?;
    let mut output = TOPOLOGY_MAGIC_V2.to_vec();
    put_topology_shape(&mut output, shape);
    put_u64(&mut output, length(parts.vertices.len())?);
    for vertex in &parts.vertices {
        put_string(&mut output, &vertex.tenant, MAX_ID_BYTES)?;
        put_string(&mut output, &vertex.id, MAX_ID_BYTES)?;
    }
    put_u64(&mut output, length(parts.edges.len())?);
    for edge in &parts.edges {
        put_string(&mut output, &edge.id.tenant, MAX_ID_BYTES)?;
        put_string(&mut output, &edge.id.id, MAX_ID_BYTES)?;
        put_u32(&mut output, edge.source_ordinal);
        match edge.destination_ordinal {
            Some(destination) => {
                output.push(1);
                put_u32(&mut output, destination);
            }
            None => output.push(0),
        }
    }
    encode_offsets(&mut output, &parts.csr_offsets)?;
    encode_u32_array(&mut output, &parts.csr_edge_ordinals)?;
    encode_offsets(&mut output, &parts.csc_offsets)?;
    encode_u32_array(&mut output, &parts.csc_edge_ordinals)?;
    Ok(output)
}

pub(crate) fn decode_topology(
    bytes: &[u8],
    config: &GraphConfig,
) -> Result<CsrCscTopology<VertexKey, EdgeKey>> {
    let (mut reader, declared) = topology_reader(bytes, config)?;
    let vertex_count = reader.count(config.max_vertices, 8)?;
    if declared.is_some_and(|shape| shape.vertices != vertex_count as u64) {
        return Err(corrupt("vertex count differs from shape header"));
    }
    let mut remaining_shape = declared;
    let mut observed = TopologyShape {
        vertices: vertex_count as u64,
        ..TopologyShape::default()
    };
    let mut vertices = Vec::with_capacity(vertex_count);
    for _ in 0..vertex_count {
        let tenant = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.vertex_tenant_bytes),
        )?;
        let id = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.vertex_id_bytes),
        )?;
        observed.vertex_tenant_bytes =
            checked_shape_add(observed.vertex_tenant_bytes, tenant.len() as u64)?;
        observed.vertex_id_bytes = checked_shape_add(observed.vertex_id_bytes, id.len() as u64)?;
        vertices.push(VertexKey { tenant, id });
    }
    let edge_count = reader.count(config.max_edges, 13)?;
    observed.edges = edge_count as u64;
    if declared.is_some_and(|shape| shape.edges != observed.edges) {
        return Err(corrupt("topology edge count differs from shape header"));
    }
    let mut edges = Vec::with_capacity(edge_count);
    for _ in 0..edge_count {
        let tenant = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.edge_tenant_bytes),
        )?;
        let id = reader.string_budgeted(
            MAX_ID_BYTES,
            remaining_shape
                .as_mut()
                .map(|shape| &mut shape.edge_id_bytes),
        )?;
        observed.edge_tenant_bytes =
            checked_shape_add(observed.edge_tenant_bytes, tenant.len() as u64)?;
        observed.edge_id_bytes = checked_shape_add(observed.edge_id_bytes, id.len() as u64)?;
        edges.push(TopologyEntry {
            id: EdgeKey { tenant, id },
            source_ordinal: reader.u32()?,
            destination_ordinal: reader.flag()?.then(|| reader.u32()).transpose()?,
        });
    }
    let expected_offsets = vertex_count
        .checked_add(1)
        .ok_or_else(|| corrupt("offset count overflow"))?;
    let csr_offsets = reader.offsets(expected_offsets)?;
    observed.csr_offsets = csr_offsets.len() as u64;
    if let Some(shape) = &mut remaining_shape {
        consume_shape_bytes(&mut shape.csr_offsets, observed.csr_offsets)?;
    }
    let csr_edge_ordinals = match declared {
        Some(shape) => reader.u32_array_exact(shape.csr_adjacency)?,
        None => reader.u32_array(config.max_adjacency_entries)?,
    };
    observed.csr_adjacency = csr_edge_ordinals.len() as u64;
    if let Some(shape) = &mut remaining_shape {
        consume_shape_bytes(&mut shape.csr_adjacency, observed.csr_adjacency)?;
    }
    let csc_offsets = reader.offsets(expected_offsets)?;
    observed.csc_offsets = csc_offsets.len() as u64;
    if let Some(shape) = &mut remaining_shape {
        consume_shape_bytes(&mut shape.csc_offsets, observed.csc_offsets)?;
    }
    let csc_edge_ordinals = match declared {
        Some(shape) => reader.u32_array_exact(shape.csc_adjacency)?,
        None => reader.u32_array(config.max_adjacency_entries)?,
    };
    observed.csc_adjacency = csc_edge_ordinals.len() as u64;
    if let Some(shape) = &mut remaining_shape {
        consume_shape_bytes(&mut shape.csc_adjacency, observed.csc_adjacency)?;
    }
    let adjacency_count = csr_edge_ordinals
        .len()
        .checked_add(csc_edge_ordinals.len())
        .ok_or_else(|| corrupt("adjacency count overflow"))?;
    if adjacency_count > usize::try_from(config.max_adjacency_entries).unwrap_or(usize::MAX) {
        return Err(corrupt("combined adjacency count exceeds configured limit"));
    }
    reader.finish()?;
    if remaining_shape.is_some_and(|shape| {
        shape.vertex_tenant_bytes != 0
            || shape.vertex_id_bytes != 0
            || shape.edge_tenant_bytes != 0
            || shape.edge_id_bytes != 0
            || shape.csr_offsets != 0
            || shape.csr_adjacency != 0
            || shape.csc_offsets != 0
            || shape.csc_adjacency != 0
    }) {
        return Err(corrupt("topology shape header is not fully consumed"));
    }
    if declared.is_some_and(|shape| shape != observed) {
        return Err(corrupt("topology shape header is inconsistent"));
    }
    CsrCscTopology::from_parts(TopologyParts {
        vertices,
        edges,
        csr_offsets,
        csr_edge_ordinals,
        csc_offsets,
        csc_edge_ordinals,
    })
    .map_err(|_| corrupt("topology invariants are invalid"))
}

pub(crate) fn inspect_topology(bytes: &[u8], config: &GraphConfig) -> Result<TopologyShape> {
    let (mut reader, declared) = topology_reader(bytes, config)?;
    if let Some(shape) = declared {
        validate_topology_shape(shape, config, reader.remaining())?;
        return Ok(shape);
    }
    let vertex_count = reader.count(config.max_vertices, 8)?;
    let mut shape = TopologyShape {
        vertices: u64::try_from(vertex_count).map_err(|_| corrupt("vertex count overflow"))?,
        ..TopologyShape::default()
    };
    for _ in 0..vertex_count {
        shape.vertex_tenant_bytes =
            checked_shape_add(shape.vertex_tenant_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
        shape.vertex_id_bytes =
            checked_shape_add(shape.vertex_id_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
    }
    let edge_count = reader.count(config.max_edges, 13)?;
    shape.edges = u64::try_from(edge_count).map_err(|_| corrupt("edge count overflow"))?;
    for _ in 0..edge_count {
        shape.edge_tenant_bytes =
            checked_shape_add(shape.edge_tenant_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
        shape.edge_id_bytes =
            checked_shape_add(shape.edge_id_bytes, reader.skip_string(MAX_ID_BYTES)?)?;
        reader.u32()?;
        if reader.flag()? {
            reader.u32()?;
        }
    }
    let expected_offsets = vertex_count
        .checked_add(1)
        .ok_or_else(|| corrupt("offset count overflow"))?;
    shape.csr_offsets = reader.skip_u64_array_exact(expected_offsets)?;
    shape.csr_adjacency = reader.skip_u32_array(config.max_adjacency_entries)?;
    shape.csc_offsets = reader.skip_u64_array_exact(expected_offsets)?;
    shape.csc_adjacency = reader.skip_u32_array(config.max_adjacency_entries)?;
    if shape
        .csr_adjacency
        .checked_add(shape.csc_adjacency)
        .is_none_or(|value| value > config.max_adjacency_entries)
    {
        return Err(corrupt("combined adjacency count exceeds configured limit"));
    }
    reader.finish()?;
    Ok(shape)
}

fn rows_shape(documents: &BTreeMap<EdgeKey, EdgeDocument>) -> Result<RowsShape> {
    let mut shape = RowsShape {
        edges: length(documents.len())?,
        ..RowsShape::default()
    };
    for (key, document) in documents {
        shape.tenant_bytes = checked_shape_add(shape.tenant_bytes, length(key.tenant.len())?)?;
        shape.edge_id_bytes = checked_shape_add(shape.edge_id_bytes, length(key.id.len())?)?;
        shape.source_id_bytes =
            checked_shape_add(shape.source_id_bytes, length(document.source.id.len())?)?;
        if let Some(destination) = &document.destination {
            shape.destinations = checked_shape_add(shape.destinations, 1)?;
            shape.destination_tenant_bytes =
                checked_shape_add(shape.destination_tenant_bytes, length(key.tenant.len())?)?;
            shape.destination_id_bytes =
                checked_shape_add(shape.destination_id_bytes, length(destination.id.len())?)?;
        }
        shape.relationship_bytes = checked_shape_add(
            shape.relationship_bytes,
            length(document.relationship_type.len())?,
        )?;
    }
    Ok(shape)
}

fn topology_shape(parts: &TopologyParts<VertexKey, EdgeKey>) -> Result<TopologyShape> {
    let mut shape = TopologyShape {
        vertices: length(parts.vertices.len())?,
        edges: length(parts.edges.len())?,
        csr_offsets: length(parts.csr_offsets.len())?,
        csr_adjacency: length(parts.csr_edge_ordinals.len())?,
        csc_offsets: length(parts.csc_offsets.len())?,
        csc_adjacency: length(parts.csc_edge_ordinals.len())?,
        ..TopologyShape::default()
    };
    for vertex in &parts.vertices {
        shape.vertex_tenant_bytes =
            checked_shape_add(shape.vertex_tenant_bytes, length(vertex.tenant.len())?)?;
        shape.vertex_id_bytes = checked_shape_add(shape.vertex_id_bytes, length(vertex.id.len())?)?;
    }
    for edge in &parts.edges {
        shape.edge_tenant_bytes =
            checked_shape_add(shape.edge_tenant_bytes, length(edge.id.tenant.len())?)?;
        shape.edge_id_bytes = checked_shape_add(shape.edge_id_bytes, length(edge.id.id.len())?)?;
    }
    Ok(shape)
}

fn put_rows_shape(output: &mut Vec<u8>, shape: RowsShape) {
    for value in [
        shape.edges,
        shape.tenant_bytes,
        shape.edge_id_bytes,
        shape.source_id_bytes,
        shape.destinations,
        shape.destination_tenant_bytes,
        shape.destination_id_bytes,
        shape.relationship_bytes,
    ] {
        put_u64(output, value);
    }
}

fn put_topology_shape(output: &mut Vec<u8>, shape: TopologyShape) {
    for value in [
        shape.vertices,
        shape.vertex_tenant_bytes,
        shape.vertex_id_bytes,
        shape.edges,
        shape.edge_tenant_bytes,
        shape.edge_id_bytes,
        shape.csr_offsets,
        shape.csr_adjacency,
        shape.csc_offsets,
        shape.csc_adjacency,
    ] {
        put_u64(output, value);
    }
}

fn row_reader<'a>(
    bytes: &'a [u8],
    config: &GraphConfig,
) -> Result<(Reader<'a>, Option<RowsShape>)> {
    if bytes.starts_with(ROW_MAGIC_V2) {
        let mut reader = Reader::new(bytes, ROW_MAGIC_V2)?;
        let shape = RowsShape {
            edges: reader.u64()?,
            tenant_bytes: reader.u64()?,
            edge_id_bytes: reader.u64()?,
            source_id_bytes: reader.u64()?,
            destinations: reader.u64()?,
            destination_tenant_bytes: reader.u64()?,
            destination_id_bytes: reader.u64()?,
            relationship_bytes: reader.u64()?,
        };
        validate_rows_shape(shape, config, reader.remaining())?;
        Ok((reader, Some(shape)))
    } else if bytes.starts_with(ROW_MAGIC_V1) {
        Ok((Reader::new(bytes, ROW_MAGIC_V1)?, None))
    } else {
        Err(corrupt("artifact magic is invalid"))
    }
}

fn topology_reader<'a>(
    bytes: &'a [u8],
    config: &GraphConfig,
) -> Result<(Reader<'a>, Option<TopologyShape>)> {
    if bytes.starts_with(TOPOLOGY_MAGIC_V2) {
        let mut reader = Reader::new(bytes, TOPOLOGY_MAGIC_V2)?;
        let shape = TopologyShape {
            vertices: reader.u64()?,
            vertex_tenant_bytes: reader.u64()?,
            vertex_id_bytes: reader.u64()?,
            edges: reader.u64()?,
            edge_tenant_bytes: reader.u64()?,
            edge_id_bytes: reader.u64()?,
            csr_offsets: reader.u64()?,
            csr_adjacency: reader.u64()?,
            csc_offsets: reader.u64()?,
            csc_adjacency: reader.u64()?,
        };
        validate_topology_shape(shape, config, reader.remaining())?;
        Ok((reader, Some(shape)))
    } else if bytes.starts_with(TOPOLOGY_MAGIC_V1) {
        Ok((Reader::new(bytes, TOPOLOGY_MAGIC_V1)?, None))
    } else {
        Err(corrupt("artifact magic is invalid"))
    }
}

fn validate_rows_shape(shape: RowsShape, config: &GraphConfig, remaining: usize) -> Result<()> {
    if shape.edges > config.max_edges || shape.destinations > shape.edges {
        return Err(corrupt("edge shape count exceeds configured limit"));
    }
    bounded_string_total(shape.tenant_bytes, shape.edges, MAX_ID_BYTES)?;
    bounded_string_total(shape.edge_id_bytes, shape.edges, MAX_ID_BYTES)?;
    bounded_string_total(shape.source_id_bytes, shape.edges, MAX_ID_BYTES)?;
    bounded_string_total(
        shape.destination_tenant_bytes,
        shape.destinations,
        MAX_ID_BYTES,
    )?;
    bounded_string_total(shape.destination_id_bytes, shape.destinations, MAX_ID_BYTES)?;
    bounded_string_total(
        shape.relationship_bytes,
        shape.edges,
        usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX),
    )?;
    let minimum = shape
        .edges
        .checked_mul(30)
        .and_then(|value| value.checked_add(8))
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| corrupt("edge shape minimum size overflow"))?;
    if remaining < minimum {
        return Err(corrupt("edge shape exceeds remaining bytes"));
    }
    Ok(())
}

fn validate_topology_shape(
    shape: TopologyShape,
    config: &GraphConfig,
    remaining: usize,
) -> Result<()> {
    if shape.vertices > config.max_vertices
        || shape.edges > config.max_edges
        || shape
            .csr_adjacency
            .checked_add(shape.csc_adjacency)
            .is_none_or(|value| value > config.max_adjacency_entries)
        || shape.csr_offsets != shape.vertices.saturating_add(1)
        || shape.csc_offsets != shape.vertices.saturating_add(1)
    {
        return Err(corrupt("topology shape count exceeds configured limit"));
    }
    bounded_string_total(shape.vertex_tenant_bytes, shape.vertices, MAX_ID_BYTES)?;
    bounded_string_total(shape.vertex_id_bytes, shape.vertices, MAX_ID_BYTES)?;
    bounded_string_total(shape.edge_tenant_bytes, shape.edges, MAX_ID_BYTES)?;
    bounded_string_total(shape.edge_id_bytes, shape.edges, MAX_ID_BYTES)?;
    let minimum = shape
        .vertices
        .checked_mul(8)
        .and_then(|value| {
            shape
                .edges
                .checked_mul(13)
                .and_then(|edges| value.checked_add(edges))
        })
        .and_then(|value| value.checked_add(8 + 8 + 32))
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| corrupt("topology shape minimum size overflow"))?;
    if remaining < minimum {
        return Err(corrupt("topology shape exceeds remaining bytes"));
    }
    Ok(())
}

fn bounded_string_total(bytes: u64, count: u64, maximum: usize) -> Result<()> {
    let maximum = u64::try_from(maximum).unwrap_or(u64::MAX);
    if bytes > count.saturating_mul(maximum) {
        return Err(corrupt("artifact string shape exceeds configured limit"));
    }
    Ok(())
}

fn encode_u32_array(output: &mut Vec<u8>, values: &[u32]) -> Result<()> {
    put_u64(output, length(values.len())?);
    for value in values {
        put_u32(output, *value);
    }
    Ok(())
}

// CGGTOP01/02 use 64-bit offsets on disk regardless of the resident layout.
fn encode_offsets(output: &mut Vec<u8>, values: &[u32]) -> Result<()> {
    put_u64(output, length(values.len())?);
    for value in values {
        put_u64(output, u64::from(*value));
    }
    Ok(())
}

fn put_string(output: &mut Vec<u8>, value: &str, maximum: usize) -> Result<()> {
    if value.is_empty() || value.len() > maximum {
        return Err(StableError::new(
            "GRAPH_INDEX_LIMIT",
            "graph string exceeds configured limit",
        ));
    }
    put_u32(
        output,
        u32::try_from(value.len()).map_err(|_| corrupt("string length overflow"))?,
    );
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_i64(output: &mut Vec<u8>, value: i64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn length(value: usize) -> Result<u64> {
    u64::try_from(value).map_err(|_| corrupt("collection length overflow"))
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8], magic: &[u8; 8]) -> Result<Self> {
        if !bytes.starts_with(magic) {
            return Err(corrupt("artifact magic is invalid"));
        }
        Ok(Self {
            bytes,
            position: magic.len(),
        })
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn count(&mut self, maximum: u64, minimum_bytes: usize) -> Result<usize> {
        let count = self.u64()?;
        if count > maximum {
            return Err(corrupt("artifact count exceeds configured limit"));
        }
        let count = usize::try_from(count).map_err(|_| corrupt("artifact count overflow"))?;
        let minimum = count
            .checked_mul(minimum_bytes)
            .ok_or_else(|| corrupt("artifact minimum size overflow"))?;
        if minimum > self.remaining() {
            return Err(corrupt("artifact count exceeds remaining bytes"));
        }
        Ok(count)
    }

    fn u32_array(&mut self, maximum: u64) -> Result<Vec<u32>> {
        let count = self.count(maximum, 4)?;
        (0..count).map(|_| self.u32()).collect()
    }

    fn u32_array_exact(&mut self, expected: u64) -> Result<Vec<u32>> {
        let encoded = self.u64()?;
        if encoded != expected {
            return Err(corrupt("adjacency array length differs from shape header"));
        }
        let count = usize::try_from(expected).map_err(|_| corrupt("array count overflow"))?;
        let minimum = count
            .checked_mul(4)
            .ok_or_else(|| corrupt("array size overflow"))?;
        if minimum > self.remaining() {
            return Err(corrupt("adjacency array exceeds remaining bytes"));
        }
        (0..count).map(|_| self.u32()).collect()
    }

    fn offsets(&mut self, expected: usize) -> Result<Vec<u32>> {
        let encoded = self.u64()?;
        if encoded != u64::try_from(expected).map_err(|_| corrupt("array length overflow"))? {
            return Err(corrupt("offset array length is invalid"));
        }
        let minimum = expected
            .checked_mul(8)
            .ok_or_else(|| corrupt("offset array size overflow"))?;
        if minimum > self.remaining() {
            return Err(corrupt("offset array exceeds remaining bytes"));
        }
        let mut offsets = Vec::new();
        offsets
            .try_reserve_exact(expected)
            .map_err(|_| StableError::new("GRAPH_INDEX_LIMIT", "graph offset allocation failed"))?;
        for _ in 0..expected {
            let value = u32::try_from(self.u64()?)
                .map_err(|_| corrupt("topology invariants are invalid"))?;
            offsets.push(value);
        }
        Ok(offsets)
    }

    fn string_budgeted(&mut self, maximum: usize, remaining: Option<&mut u64>) -> Result<String> {
        let bytes = self.string_bytes(maximum)?;
        if let Some(remaining) = remaining {
            consume_shape_bytes(remaining, bytes.len() as u64)?;
        }
        String::from_utf8(bytes.to_vec()).map_err(|_| corrupt("artifact string is not UTF-8"))
    }

    fn string_bytes(&mut self, maximum: usize) -> Result<&'a [u8]> {
        let length = self.u32()? as usize;
        if length == 0 || length > maximum {
            return Err(corrupt("artifact string length is invalid"));
        }
        self.take(length)
    }

    fn skip_string(&mut self, maximum: usize) -> Result<u64> {
        u64::try_from(self.string_bytes(maximum)?.len())
            .map_err(|_| corrupt("artifact string length overflow"))
    }

    fn skip_u64_array_exact(&mut self, expected: usize) -> Result<u64> {
        let encoded = self.u64()?;
        if encoded != u64::try_from(expected).map_err(|_| corrupt("array length overflow"))? {
            return Err(corrupt("offset array length is invalid"));
        }
        self.take(
            expected
                .checked_mul(8)
                .ok_or_else(|| corrupt("offset array size overflow"))?,
        )?;
        Ok(encoded)
    }

    fn skip_u32_array(&mut self, maximum: u64) -> Result<u64> {
        let count = self.u64()?;
        if count > maximum {
            return Err(corrupt("artifact count exceeds configured limit"));
        }
        let count_usize = usize::try_from(count).map_err(|_| corrupt("array count overflow"))?;
        self.take(
            count_usize
                .checked_mul(4)
                .ok_or_else(|| corrupt("array size overflow"))?,
        )?;
        Ok(count)
    }

    fn flag(&mut self) -> Result<bool> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(corrupt("artifact option flag is invalid")),
        }
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| corrupt("u32 is truncated"))?,
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| corrupt("u64 is truncated"))?,
        ))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| corrupt("i64 is truncated"))?,
        ))
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("artifact offset overflow"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("artifact is truncated"))?;
        self.position = end;
        Ok(value)
    }

    fn finish(self) -> Result<()> {
        if self.position != self.bytes.len() {
            return Err(corrupt("artifact contains trailing bytes"));
        }
        Ok(())
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_CORRUPT", message)
}

fn checked_shape_add(current: u64, additional: u64) -> Result<u64> {
    current
        .checked_add(additional)
        .ok_or_else(|| corrupt("artifact shape size overflow"))
}

fn consume_shape_bytes(remaining: &mut u64, consumed: u64) -> Result<()> {
    *remaining = remaining
        .checked_sub(consumed)
        .ok_or_else(|| corrupt("artifact exceeds its declared shape"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::BaseData;

    fn base() -> BaseData {
        let tenant = "tenant-a".to_owned();
        BaseData::build(BTreeMap::from([
            (
                EdgeKey {
                    tenant: tenant.clone(),
                    id: "edge-a".into(),
                },
                EdgeDocument {
                    source: VertexKey {
                        tenant: tenant.clone(),
                        id: "source".into(),
                    },
                    destination: Some(VertexKey {
                        tenant: tenant.clone(),
                        id: "target".into(),
                    }),
                    relationship_type: "related".into(),
                    valid_from: -1,
                    valid_to: Some(10),
                    source_commit: CommitSeq(7),
                },
            ),
            (
                EdgeKey {
                    tenant: tenant.clone(),
                    id: "edge-b".into(),
                },
                EdgeDocument {
                    source: VertexKey {
                        tenant,
                        id: "source".into(),
                    },
                    destination: None,
                    relationship_type: "label".into(),
                    valid_from: i64::MIN,
                    valid_to: None,
                    source_commit: CommitSeq(7),
                },
            ),
        ]))
        .unwrap()
    }

    #[test]
    fn row_and_topology_round_trip_are_exact() {
        let base = base();
        let config = GraphConfig::default();
        let rows = encode_rows(&base.documents).unwrap();
        let topology = encode_topology(&base.topology).unwrap();
        assert_eq!(decode_rows(&rows, &config).unwrap(), base.documents);
        assert_eq!(decode_topology(&topology, &config).unwrap(), base.topology);
        assert_eq!(
            inspect_rows(&rows, &config).unwrap(),
            rows_shape(&base.documents).unwrap()
        );
        assert_eq!(
            inspect_topology(&topology, &config).unwrap(),
            topology_shape(base.topology.parts()).unwrap()
        );

        let mut legacy_rows = ROW_MAGIC_V1.to_vec();
        legacy_rows.extend_from_slice(&rows[8 + 8 * 8..]);
        let mut legacy_topology = TOPOLOGY_MAGIC_V1.to_vec();
        legacy_topology.extend_from_slice(&topology[8 + 10 * 8..]);
        assert_eq!(decode_rows(&legacy_rows, &config).unwrap(), base.documents);
        assert_eq!(
            decode_topology(&legacy_topology, &config).unwrap(),
            base.topology
        );
        assert_eq!(
            inspect_rows(&legacy_rows, &config).unwrap(),
            inspect_rows(&rows, &config).unwrap()
        );
        assert_eq!(
            inspect_topology(&legacy_topology, &config).unwrap(),
            inspect_topology(&topology, &config).unwrap()
        );
    }

    #[test]
    fn truncation_trailing_bytes_and_declared_counts_fail_closed() {
        let base = base();
        let config = GraphConfig::default();
        let mut rows = encode_rows(&base.documents).unwrap();
        assert!(decode_rows(&rows[..rows.len() - 1], &config).is_err());
        rows.push(0);
        assert!(decode_rows(&rows, &config).is_err());

        let mut topology = encode_topology(&base.topology).unwrap();
        topology[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(decode_topology(&topology, &config).is_err());

        let mut understated_rows = encode_rows(&base.documents).unwrap();
        understated_rows[16..24].copy_from_slice(&0_u64.to_le_bytes());
        assert!(decode_rows(&understated_rows, &config).is_err());
        let mut understated_topology = encode_topology(&base.topology).unwrap();
        understated_topology[16..24].copy_from_slice(&0_u64.to_le_bytes());
        assert!(decode_topology(&understated_topology, &config).is_err());
    }
}
