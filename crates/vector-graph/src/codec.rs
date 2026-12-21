use cognivium_common::Result;
use cognivium_index_api::{VectorBuildSpec, VectorMetric, VectorNormalization};
use cognivium_types::{ResourceId, TenantId};

use crate::memory::GraphShape;
use crate::{Graph, Node, corrupt, entries, invalid_spec, lookup, validate_spec};

const MAGIC_V1: &[u8; 8] = b"CGVGRPH1";
const MAGIC_V2: &[u8; 8] = b"CGVGRPH2";
const MAGIC_V3: &[u8; 8] = b"CGVGRPH3";
const MAX_STRING_BYTES: usize = 4_096;

pub(crate) fn encode(graph: &Graph) -> Result<Vec<u8>> {
    let mut output = MAGIC_V3.to_vec();
    put_u32(&mut output, graph.spec.dimension);
    output.push(encode_metric(graph.spec.metric));
    put_u64(&mut output, graph.spec.curvature.to_bits());
    output.push(encode_normalization(graph.spec.normalization));
    put_u16(&mut output, graph.spec.max_neighbors);
    output.push(graph.spec.max_layers);
    put_u64(&mut output, graph.spec.build_seed);
    put_u32(
        &mut output,
        u32::try_from(graph.nodes.len()).map_err(|_| invalid_spec())?,
    );
    for node in &graph.nodes {
        put_string(&mut output, node.tenant.as_str())?;
        put_string(&mut output, node.resource_id.as_str())?;
        output.push(node.level);
        for value in &node.vector {
            put_u32(&mut output, value.to_bits());
        }
        for neighbors in &node.neighbors {
            put_u16(
                &mut output,
                u16::try_from(neighbors.len()).map_err(|_| invalid_spec())?,
            );
            for neighbor in neighbors {
                put_u32(&mut output, *neighbor);
            }
        }
    }
    Ok(output)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<Graph> {
    let (mut reader, version) = Reader::new(bytes)?;
    let dimension = reader.u32()?;
    let metric = decode_metric(reader.u8()?, version)?;
    let curvature = if version == 1 {
        1.0
    } else {
        f64::from_bits(reader.u64()?)
    };
    let normalization = if version >= 3 {
        decode_normalization(reader.u8()?)?
    } else {
        VectorNormalization::None
    };
    let spec = VectorBuildSpec {
        dimension,
        metric,
        curvature,
        normalization,
        max_neighbors: reader.u16()?,
        max_layers: reader.u8()?,
        build_seed: reader.u64()?,
    };
    validate_spec(&spec).map_err(|_| corrupt())?;
    let node_count = usize::try_from(reader.u32()?).map_err(|_| corrupt())?;
    validate_minimum_size(reader.remaining(), node_count, &spec)?;
    let dimension = usize::try_from(dimension).map_err(|_| corrupt())?;
    let mut nodes = Vec::new();
    for _ in 0..node_count {
        let tenant = TenantId::parse(reader.string()?).map_err(|_| corrupt())?;
        let resource_id = ResourceId::parse(reader.string()?).map_err(|_| corrupt())?;
        let level = reader.u8()?;
        if level >= spec.max_layers {
            return Err(corrupt());
        }
        let mut vector = Vec::new();
        for _ in 0..dimension {
            vector.push(f32::from_bits(reader.u32()?));
        }
        spec.validate_stored_vector(&vector)
            .map_err(|_| corrupt())?;
        let mut neighbors = Vec::new();
        for _ in 0..=level {
            let count = usize::from(reader.u16()?);
            if count > usize::from(spec.max_neighbors) {
                return Err(corrupt());
            }
            let mut layer = Vec::new();
            for _ in 0..count {
                layer.push(reader.u32()?);
            }
            neighbors.push(layer);
        }
        nodes.push(Node {
            tenant,
            resource_id,
            vector,
            level,
            neighbors,
        });
    }
    reader.finish()?;
    Ok(Graph {
        stratified: false,
        spec,
        entries: entries(&nodes)?,
        lookup: lookup(&nodes)?,
        nodes,
    })
}

pub(crate) fn inspect(bytes: &[u8]) -> Result<(VectorBuildSpec, GraphShape)> {
    let (mut reader, version) = Reader::new(bytes)?;
    let dimension = reader.u32()?;
    let metric = decode_metric(reader.u8()?, version)?;
    let curvature = if version == 1 {
        1.0
    } else {
        f64::from_bits(reader.u64()?)
    };
    let normalization = if version >= 3 {
        decode_normalization(reader.u8()?)?
    } else {
        VectorNormalization::None
    };
    let spec = VectorBuildSpec {
        dimension,
        metric,
        curvature,
        normalization,
        max_neighbors: reader.u16()?,
        max_layers: reader.u8()?,
        build_seed: reader.u64()?,
    };
    validate_spec(&spec).map_err(|_| corrupt())?;
    let node_count = usize::try_from(reader.u32()?).map_err(|_| corrupt())?;
    validate_minimum_size(reader.remaining(), node_count, &spec)?;
    let vector_bytes = usize::try_from(dimension)
        .ok()
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(corrupt)?;
    let mut shape = GraphShape {
        nodes: u64::try_from(node_count).map_err(|_| corrupt())?,
        vector_elements: u64::try_from(node_count)
            .ok()
            .and_then(|count| count.checked_mul(u64::from(dimension)))
            .ok_or_else(corrupt)?,
        ..GraphShape::default()
    };
    for _ in 0..node_count {
        shape.tenant_bytes = shape
            .tenant_bytes
            .checked_add(u64::try_from(reader.skip_string()?).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        shape.resource_bytes = shape
            .resource_bytes
            .checked_add(u64::try_from(reader.skip_string()?).map_err(|_| corrupt())?)
            .ok_or_else(corrupt)?;
        let level = reader.u8()?;
        if level >= spec.max_layers {
            return Err(corrupt());
        }
        reader.take(vector_bytes)?;
        for _ in 0..=level {
            let count = usize::from(reader.u16()?);
            if count > usize::from(spec.max_neighbors) {
                return Err(corrupt());
            }
            shape.layers = shape.layers.checked_add(1).ok_or_else(corrupt)?;
            shape.neighbors = shape
                .neighbors
                .checked_add(u64::try_from(count).map_err(|_| corrupt())?)
                .ok_or_else(corrupt)?;
            reader.take(count.checked_mul(4).ok_or_else(corrupt)?)?;
        }
    }
    reader.finish()?;
    Ok((spec, shape))
}

fn validate_minimum_size(
    remaining: usize,
    node_count: usize,
    spec: &VectorBuildSpec,
) -> Result<()> {
    let vector_bytes = usize::try_from(spec.dimension)
        .ok()
        .and_then(|dimension| dimension.checked_mul(4))
        .ok_or_else(corrupt)?;
    let minimum_per_node = vector_bytes
        .checked_add(2 + 1 + 2 + 1)
        .ok_or_else(corrupt)?;
    if node_count
        .checked_mul(minimum_per_node)
        .is_none_or(|minimum| minimum > remaining)
    {
        Err(corrupt())
    } else {
        Ok(())
    }
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        return Err(invalid_spec());
    }
    put_u16(
        output,
        u16::try_from(value.len()).map_err(|_| invalid_spec())?,
    );
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn encode_metric(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::Cosine => 0,
        VectorMetric::L2 => 1,
        VectorMetric::Poincare => 2,
        VectorMetric::Lorentz => 3,
        VectorMetric::L2Squared => 4,
        VectorMetric::InnerProduct => 5,
    }
}

fn decode_metric(value: u8, version: u8) -> Result<VectorMetric> {
    match (value, version) {
        (0, _) => Ok(VectorMetric::Cosine),
        (1, _) => Ok(VectorMetric::L2),
        (2, 2 | 3) => Ok(VectorMetric::Poincare),
        (3, 2 | 3) => Ok(VectorMetric::Lorentz),
        (4, 3) => Ok(VectorMetric::L2Squared),
        (5, 3) => Ok(VectorMetric::InnerProduct),
        _ => Err(corrupt()),
    }
}

fn encode_normalization(value: VectorNormalization) -> u8 {
    match value {
        VectorNormalization::None => 0,
        VectorNormalization::OnWrite => 1,
        VectorNormalization::QueryTime => 2,
        VectorNormalization::OnWriteAndQuery => 3,
    }
}

fn decode_normalization(value: u8) -> Result<VectorNormalization> {
    match value {
        0 => Ok(VectorNormalization::None),
        1 => Ok(VectorNormalization::OnWrite),
        2 => Ok(VectorNormalization::QueryTime),
        3 => Ok(VectorNormalization::OnWriteAndQuery),
        _ => Err(corrupt()),
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Result<(Self, u8)> {
        let version = if bytes.starts_with(MAGIC_V1) {
            1
        } else if bytes.starts_with(MAGIC_V2) {
            2
        } else if bytes.starts_with(MAGIC_V3) {
            3
        } else {
            return Err(corrupt());
        };
        Ok((
            Self {
                bytes,
                position: MAGIC_V1.len(),
            },
            version,
        ))
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.position)
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self.position.checked_add(length).ok_or_else(corrupt)?;
        let value = self.bytes.get(self.position..end).ok_or_else(corrupt)?;
        self.position = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8> {
        self.take(1)?.first().copied().ok_or_else(corrupt)
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().map_err(|_| corrupt())?,
        ))
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.string_bytes()?.to_vec()).map_err(|_| corrupt())
    }

    fn string_bytes(&mut self) -> Result<&'a [u8]> {
        let length = usize::from(self.u16()?);
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt());
        }
        self.take(length)
    }

    fn skip_string(&mut self) -> Result<usize> {
        self.string_bytes().map(<[u8]>::len)
    }

    fn finish(self) -> Result<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn impossible_count_is_rejected_before_allocation() {
        let mut bytes = MAGIC_V2.to_vec();
        put_u32(&mut bytes, 2);
        bytes.push(1);
        put_u64(&mut bytes, 1.0_f64.to_bits());
        put_u16(&mut bytes, 4);
        bytes.push(3);
        put_u64(&mut bytes, 7);
        put_u32(&mut bytes, u32::MAX);
        assert_eq!(decode(&bytes).unwrap_err().code, "VECTOR_INDEX_CORRUPT");
    }

    #[test]
    fn legacy_graph_header_defaults_to_canonical_curvature() {
        let mut bytes = MAGIC_V1.to_vec();
        put_u32(&mut bytes, 2);
        bytes.push(0);
        put_u16(&mut bytes, 4);
        bytes.push(3);
        put_u64(&mut bytes, 7);
        put_u32(&mut bytes, 0);
        let graph = decode(&bytes).unwrap();
        assert_eq!(graph.spec.metric, VectorMetric::Cosine);
        assert_eq!(graph.spec.curvature.to_bits(), 1.0_f64.to_bits());
        assert_eq!(graph.spec.normalization, VectorNormalization::None);
        assert!(encode(&graph).unwrap().starts_with(MAGIC_V3));
    }

    #[test]
    fn version_two_graph_defaults_to_no_normalization() {
        let mut bytes = MAGIC_V2.to_vec();
        put_u32(&mut bytes, 2);
        bytes.push(2);
        put_u64(&mut bytes, 4.0_f64.to_bits());
        put_u16(&mut bytes, 4);
        bytes.push(3);
        put_u64(&mut bytes, 7);
        put_u32(&mut bytes, 0);
        let graph = decode(&bytes).unwrap();
        assert_eq!(graph.spec.metric, VectorMetric::Poincare);
        assert_eq!(graph.spec.curvature.to_bits(), 4.0_f64.to_bits());
        assert_eq!(graph.spec.normalization, VectorNormalization::None);
    }
}
