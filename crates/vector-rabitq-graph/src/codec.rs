use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::quantization::VectorQuantizerIdentity;
use cognivium_index_api::{VectorBuildSpec, VectorMetric, VectorNormalization};
use cognivium_types::{ResourceId, TenantId};

use crate::{Node, invalid};

const MAGIC: &[u8; 8] = b"CGQGRP01";
const HEADER_BYTES: usize = 152;
const HEADER_CRC_OFFSET: usize = 144;
const MAX_STRING_BYTES: usize = 4_096;

#[derive(Debug, Clone)]
pub(crate) struct Decoded {
    pub spec: VectorBuildSpec,
    pub nodes: Vec<Node>,
    pub quantized: Vec<u8>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Shape {
    pub nodes: u64,
    pub tenant_bytes: u64,
    pub resource_bytes: u64,
    pub neighbor_ids: u64,
    pub topology_bytes: u64,
    pub quantized_bytes: u64,
}

pub(crate) fn encode(
    spec: VectorBuildSpec,
    identity: &VectorQuantizerIdentity,
    nodes: &[Node],
    quantized: &[u8],
) -> Result<Vec<u8>> {
    let topology = encode_topology(nodes)?;
    let total = HEADER_BYTES
        .checked_add(topology.len())
        .and_then(|value| value.checked_add(quantized.len()))
        .ok_or_else(limit)?;
    let mut output = Vec::with_capacity(total);
    output.resize(HEADER_BYTES, 0);
    output.extend_from_slice(&topology);
    output.extend_from_slice(quantized);
    output[..8].copy_from_slice(MAGIC);
    put_u32(&mut output, 8, spec.dimension);
    output[12] = metric_byte(spec.metric);
    output[13] = spec.max_layers;
    put_u16(&mut output, 14, spec.max_neighbors);
    put_u64(&mut output, 16, spec.build_seed);
    put_u64(
        &mut output,
        24,
        u64::try_from(nodes.len()).map_err(|_| limit())?,
    );
    put_u64(
        &mut output,
        32,
        u64::try_from(topology.len()).map_err(|_| limit())?,
    );
    put_u64(
        &mut output,
        40,
        u64::try_from(quantized.len()).map_err(|_| limit())?,
    );
    output[48..80].copy_from_slice(&binding_digest(identity, spec)?);
    output[80..112].copy_from_slice(blake3::hash(&topology).as_bytes());
    output[112..144].copy_from_slice(blake3::hash(quantized).as_bytes());
    let crc = checksum::hash(&output[..HEADER_CRC_OFFSET]);
    put_u32(&mut output, HEADER_CRC_OFFSET, crc);
    Ok(output)
}

pub(crate) fn decode(
    expected: VectorBuildSpec,
    identity: &VectorQuantizerIdentity,
    bytes: &[u8],
) -> Result<Decoded> {
    inspect(expected, identity, bytes)?;
    let (spec, topology, quantized, _) = sections(expected, identity, bytes)?;
    let nodes = decode_topology(topology, u64_at(bytes, 24)?)?;
    Ok(Decoded {
        spec,
        nodes,
        quantized: quantized.to_vec(),
    })
}

pub(crate) fn inspect(
    expected: VectorBuildSpec,
    identity: &VectorQuantizerIdentity,
    bytes: &[u8],
) -> Result<Shape> {
    let (_, topology, quantized, count) = sections(expected, identity, bytes)?;
    let mut reader = Reader::plain(topology);
    let mut shape = Shape {
        nodes: count,
        topology_bytes: topology.len() as u64,
        quantized_bytes: quantized.len() as u64,
        ..Shape::default()
    };
    for _ in 0..count {
        shape.tenant_bytes = shape
            .tenant_bytes
            .checked_add(reader.skip_string()? as u64)
            .ok_or_else(limit)?;
        shape.resource_bytes = shape
            .resource_bytes
            .checked_add(reader.skip_string()? as u64)
            .ok_or_else(limit)?;
        reader.take(32)?;
        let level = reader.u8()?;
        if level >= expected.max_layers {
            return Err(corrupt("node level exceeds the build spec"));
        }
        for _ in 0..=level {
            let neighbors = u64::from(reader.u16()?);
            if neighbors > u64::from(expected.max_neighbors) {
                return Err(corrupt("neighbor count exceeds the build spec"));
            }
            shape.neighbor_ids = shape
                .neighbor_ids
                .checked_add(neighbors)
                .ok_or_else(limit)?;
            reader.take(
                usize::try_from(neighbors.checked_mul(4).ok_or_else(limit)?)
                    .map_err(|_| limit())?,
            )?;
        }
    }
    reader.finish()?;
    Ok(shape)
}

pub(crate) fn quantized_section<'a>(
    expected: VectorBuildSpec,
    identity: &VectorQuantizerIdentity,
    bytes: &'a [u8],
) -> Result<&'a [u8]> {
    sections(expected, identity, bytes).map(|(_, _, quantized, _)| quantized)
}

fn sections<'a>(
    expected: VectorBuildSpec,
    identity: &VectorQuantizerIdentity,
    bytes: &'a [u8],
) -> Result<(VectorBuildSpec, &'a [u8], &'a [u8], u64)> {
    if bytes.len() < HEADER_BYTES
        || &bytes[..8] != MAGIC
        || bytes[148..152] != [0; 4]
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != u32_at(bytes, HEADER_CRC_OFFSET)?
    {
        return Err(corrupt("quantized graph header or CRC is invalid"));
    }
    let spec = VectorBuildSpec {
        dimension: u32_at(bytes, 8)?,
        metric: parse_metric(bytes[12])?,
        curvature: 1.0,
        normalization: VectorNormalization::None,
        max_neighbors: u16_at(bytes, 14)?,
        max_layers: bytes[13],
        build_seed: u64_at(bytes, 16)?,
    };
    if spec != expected || bytes[48..80] != binding_digest(identity, spec)? {
        return Err(corrupt(
            "quantized graph identity does not match its build spec",
        ));
    }
    let count = u64_at(bytes, 24)?;
    if count > u64::from(u32::MAX) {
        return Err(limit());
    }
    let topology_len = to_usize(u64_at(bytes, 32)?)?;
    let quantized_len = to_usize(u64_at(bytes, 40)?)?;
    let topology_end = HEADER_BYTES.checked_add(topology_len).ok_or_else(limit)?;
    let end = topology_end.checked_add(quantized_len).ok_or_else(limit)?;
    if end != bytes.len() {
        return Err(corrupt(
            "quantized graph sections are truncated or have trailing bytes",
        ));
    }
    let topology = &bytes[HEADER_BYTES..topology_end];
    let quantized = &bytes[topology_end..end];
    if bytes[80..112] != *blake3::hash(topology).as_bytes()
        || bytes[112..144] != *blake3::hash(quantized).as_bytes()
    {
        return Err(corrupt("quantized graph section digest is invalid"));
    }
    Ok((spec, topology, quantized, count))
}

fn encode_topology(nodes: &[Node]) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    for node in nodes {
        put_string(&mut output, node.tenant.as_str())?;
        put_string(&mut output, node.resource_id.as_str())?;
        output.extend_from_slice(&node.vector_digest);
        output.push(node.level);
        for layer in &node.neighbors {
            output.extend_from_slice(
                &u16::try_from(layer.len())
                    .map_err(|_| invalid("neighbor count exceeds the format"))?
                    .to_le_bytes(),
            );
            for neighbor in layer {
                output.extend_from_slice(&neighbor.to_le_bytes());
            }
        }
    }
    Ok(output)
}

fn decode_topology(bytes: &[u8], count: u64) -> Result<Vec<Node>> {
    let mut reader = Reader::plain(bytes);
    let mut nodes = Vec::with_capacity(usize::try_from(count).map_err(|_| limit())?);
    for _ in 0..count {
        let tenant = TenantId::parse(reader.string()?).map_err(|_| corrupt("invalid tenant"))?;
        let resource_id =
            ResourceId::parse(reader.string()?).map_err(|_| corrupt("invalid resource ID"))?;
        let vector_digest = reader.take(32)?.try_into().map_err(|_| limit())?;
        let level = reader.u8()?;
        let mut neighbors = Vec::with_capacity(usize::from(level) + 1);
        for _ in 0..=level {
            let count = usize::from(reader.u16()?);
            let mut layer = Vec::with_capacity(count);
            for _ in 0..count {
                layer.push(reader.u32()?);
            }
            neighbors.push(layer);
        }
        nodes.push(Node {
            tenant,
            resource_id,
            vector_digest,
            level,
            neighbors,
        });
    }
    reader.finish()?;
    Ok(nodes)
}

fn binding_digest(identity: &VectorQuantizerIdentity, spec: VectorBuildSpec) -> Result<[u8; 32]> {
    let quantization = cognivium_index_api::quantization::VectorQuantizationSpec {
        dimension: spec.dimension,
        metric: spec.metric,
        curvature_bits: spec.curvature.to_bits(),
        build_seed: spec.build_seed,
    };
    let bytes = serde_json::to_vec(&(identity, quantization))
        .map_err(|error| corrupt(error.to_string()))?;
    Ok(*blake3::hash(&bytes).as_bytes())
}

pub(crate) fn digest(vector: &[f32]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for value in vector {
        hasher.update(&value.to_bits().to_le_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(crate) fn public_digest(value: [u8; 32]) -> Digest {
    Digest::from_blake3_bytes(value)
}

fn put_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        return Err(invalid("topology string is invalid"));
    }
    output.extend_from_slice(
        &u16::try_from(value.len())
            .map_err(|_| invalid("topology string exceeds the format"))?
            .to_le_bytes(),
    );
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn plain(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self.offset.checked_add(length).ok_or_else(limit)?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| corrupt("topology is truncated"))?;
        self.offset = end;
        Ok(value)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| limit())?,
        ))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| limit())?,
        ))
    }

    fn skip_string(&mut self) -> Result<usize> {
        let length = usize::from(self.u16()?);
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt("topology string length is invalid"));
        }
        let bytes = self.take(length)?;
        std::str::from_utf8(bytes).map_err(|_| corrupt("topology string is not UTF-8"))?;
        Ok(length)
    }

    fn string(&mut self) -> Result<String> {
        let length = usize::from(self.u16()?);
        if length == 0 || length > MAX_STRING_BYTES {
            return Err(corrupt("topology string length is invalid"));
        }
        std::str::from_utf8(self.take(length)?)
            .map(str::to_owned)
            .map_err(|_| corrupt("topology string is not UTF-8"))
    }

    fn finish(self) -> Result<()> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("topology has trailing bytes"))
        }
    }
}

fn metric_byte(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::Cosine => 1,
        VectorMetric::L2 => 2,
        VectorMetric::L2Squared => 3,
        VectorMetric::InnerProduct => 4,
        VectorMetric::Poincare | VectorMetric::Lorentz => 0,
    }
}

fn parse_metric(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::Cosine),
        2 => Ok(VectorMetric::L2),
        3 => Ok(VectorMetric::L2Squared),
        4 => Ok(VectorMetric::InnerProduct),
        _ => Err(corrupt("quantized graph metric is unknown")),
    }
}

fn put_u16(bytes: &mut [u8], offset: usize, value: u16) {
    bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}
fn put_u32(bytes: &mut [u8], offset: usize, value: u32) {
    bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}
fn put_u64(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}
fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(
        take(bytes, offset, 2)?.try_into().map_err(|_| limit())?,
    ))
}
fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        take(bytes, offset, 4)?.try_into().map_err(|_| limit())?,
    ))
}
fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(
        take(bytes, offset, 8)?.try_into().map_err(|_| limit())?,
    ))
}
fn take(bytes: &[u8], offset: usize, length: usize) -> Result<&[u8]> {
    bytes
        .get(offset..offset.checked_add(length).ok_or_else(limit)?)
        .ok_or_else(|| corrupt("quantized graph header is truncated"))
}
fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .filter(|value| *value <= isize::MAX as usize)
        .ok_or_else(limit)
}
fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_GRAPH_CORRUPT", message)
}
fn limit() -> StableError {
    StableError::new(
        "RABITQ_GRAPH_LIMIT",
        "quantized graph size exceeds supported limits",
    )
}
