use std::collections::BTreeMap;

use cognivium_common::{Result, StableError};
use cognivium_graph_topology::{CsrCscTopology, TopologyEntry, TopologyParts};
use cognivium_types::CommitSeq;

use crate::config::GraphConfig;
use crate::memory::{RowsShape, TopologyShape};
use crate::model::{EdgeDocument, EdgeKey, VertexKey};

const ROW_MAGIC: &[u8; 8] = b"CGGEDG01";
const TOPOLOGY_MAGIC: &[u8; 8] = b"CGGTOP01";
const MAX_ID_BYTES: usize = 4_096;

pub(crate) fn encode_rows(documents: &BTreeMap<EdgeKey, EdgeDocument>) -> Result<Vec<u8>> {
    let mut output = ROW_MAGIC.to_vec();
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
    let mut reader = Reader::new(bytes, ROW_MAGIC)?;
    let count = reader.count(config.max_edges, 30)?;
    let mut documents = BTreeMap::new();
    let mut previous: Option<EdgeKey> = None;
    for _ in 0..count {
        let key = EdgeKey {
            tenant: reader.string(MAX_ID_BYTES)?,
            id: reader.string(MAX_ID_BYTES)?,
        };
        if previous.as_ref().is_some_and(|value| value >= &key) {
            return Err(corrupt("edge rows are not strictly ordered"));
        }
        let source = VertexKey {
            tenant: key.tenant.clone(),
            id: reader.string(MAX_ID_BYTES)?,
        };
        let destination = match reader.flag()? {
            true => Some(VertexKey {
                tenant: key.tenant.clone(),
                id: reader.string(MAX_ID_BYTES)?,
            }),
            false => None,
        };
        let relationship_type = reader
            .string(usize::try_from(config.max_relationship_type_bytes).unwrap_or(usize::MAX))?;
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
    Ok(documents)
}

pub(crate) fn inspect_rows(bytes: &[u8], config: &GraphConfig) -> Result<RowsShape> {
    let mut reader = Reader::new(bytes, ROW_MAGIC)?;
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
    let mut output = TOPOLOGY_MAGIC.to_vec();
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
    encode_u64_array(&mut output, &parts.csr_offsets)?;
    encode_u32_array(&mut output, &parts.csr_edge_ordinals)?;
    encode_u64_array(&mut output, &parts.csc_offsets)?;
    encode_u32_array(&mut output, &parts.csc_edge_ordinals)?;
    Ok(output)
}

pub(crate) fn decode_topology(
    bytes: &[u8],
    config: &GraphConfig,
) -> Result<CsrCscTopology<VertexKey, EdgeKey>> {
    let mut reader = Reader::new(bytes, TOPOLOGY_MAGIC)?;
    let vertex_count = reader.count(config.max_vertices, 8)?;
    let mut vertices = Vec::with_capacity(vertex_count);
    for _ in 0..vertex_count {
        vertices.push(VertexKey {
            tenant: reader.string(MAX_ID_BYTES)?,
            id: reader.string(MAX_ID_BYTES)?,
        });
    }
    let edge_count = reader.count(config.max_edges, 13)?;
    let mut edges = Vec::with_capacity(edge_count);
    for _ in 0..edge_count {
        edges.push(TopologyEntry {
            id: EdgeKey {
                tenant: reader.string(MAX_ID_BYTES)?,
                id: reader.string(MAX_ID_BYTES)?,
            },
            source_ordinal: reader.u32()?,
            destination_ordinal: reader.flag()?.then(|| reader.u32()).transpose()?,
        });
    }
    let expected_offsets = vertex_count
        .checked_add(1)
        .ok_or_else(|| corrupt("offset count overflow"))?;
    let csr_offsets = reader.u64_array_exact(expected_offsets)?;
    let csr_edge_ordinals = reader.u32_array(config.max_adjacency_entries)?;
    let csc_offsets = reader.u64_array_exact(expected_offsets)?;
    let csc_edge_ordinals = reader.u32_array(config.max_adjacency_entries)?;
    let adjacency_count = csr_edge_ordinals
        .len()
        .checked_add(csc_edge_ordinals.len())
        .ok_or_else(|| corrupt("adjacency count overflow"))?;
    if adjacency_count > usize::try_from(config.max_adjacency_entries).unwrap_or(usize::MAX) {
        return Err(corrupt("combined adjacency count exceeds configured limit"));
    }
    reader.finish()?;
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
    let mut reader = Reader::new(bytes, TOPOLOGY_MAGIC)?;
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

fn encode_u32_array(output: &mut Vec<u8>, values: &[u32]) -> Result<()> {
    put_u64(output, length(values.len())?);
    for value in values {
        put_u32(output, *value);
    }
    Ok(())
}

fn encode_u64_array(output: &mut Vec<u8>, values: &[u64]) -> Result<()> {
    put_u64(output, length(values.len())?);
    for value in values {
        put_u64(output, *value);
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

    fn u64_array_exact(&mut self, expected: usize) -> Result<Vec<u64>> {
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
        (0..expected).map(|_| self.u64()).collect()
    }

    fn string(&mut self, maximum: usize) -> Result<String> {
        String::from_utf8(self.string_bytes(maximum)?.to_vec())
            .map_err(|_| corrupt("artifact string is not UTF-8"))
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
        assert_eq!(
            decode_rows(&encode_rows(&base.documents).unwrap(), &config).unwrap(),
            base.documents
        );
        assert_eq!(
            decode_topology(&encode_topology(&base.topology).unwrap(), &config).unwrap(),
            base.topology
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
    }
}
