//! Architecture-neutral container for scalar quantized vectors.

use std::ops::Range;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::{QuantizedArtifactShape, VectorQuantizationSpec};

const MAGIC: &[u8; 8] = b"CVQNT101";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 120;
const PAYLOAD_DIGEST_OFFSET: usize = 72;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QuantizerKind {
    Fp16,
    Bf16,
    Sq8,
}

impl QuantizerKind {
    pub(crate) const fn tag(self) -> u8 {
        match self {
            Self::Fp16 => 1,
            Self::Bf16 => 2,
            Self::Sq8 => 3,
        }
    }

    pub(crate) const fn bits(self) -> u8 {
        match self {
            Self::Fp16 | Self::Bf16 => 16,
            Self::Sq8 => 8,
        }
    }

    pub(crate) const fn code_bytes(self, dimension: u32) -> Option<u32> {
        match self {
            Self::Fp16 | Self::Bf16 => dimension.checked_mul(2),
            Self::Sq8 => Some(dimension),
        }
    }

    pub(crate) const fn metadata_bytes(self, dimension: u32) -> Option<u64> {
        match self {
            Self::Fp16 | Self::Bf16 => Some(0),
            Self::Sq8 => (dimension as u64).checked_mul(8),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Layout {
    pub(crate) shape: QuantizedArtifactShape,
    pub(crate) metadata: Range<usize>,
    pub(crate) records: Range<usize>,
}

pub(crate) fn encode(
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    metadata: &[u8],
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    let code_bytes = kind.code_bytes(spec.dimension).ok_or_else(limit)?;
    let expected_metadata = kind.metadata_bytes(spec.dimension).ok_or_else(limit)?;
    let expected_records = vector_count
        .checked_mul(u64::from(code_bytes))
        .ok_or_else(limit)?;
    if metadata.len() as u64 != expected_metadata || records.len() as u64 != expected_records {
        return Err(corrupt(
            "quantized sections disagree with their declared shape",
        ));
    }
    let payload_bytes = metadata
        .len()
        .checked_add(records.len())
        .ok_or_else(limit)?;
    HEADER_BYTES.checked_add(payload_bytes).ok_or_else(limit)?;
    let mut output = vec![0_u8; HEADER_BYTES];
    output
        .try_reserve_exact(payload_bytes)
        .map_err(|_| limit())?;
    output.extend_from_slice(metadata);
    output.extend_from_slice(records);
    output[..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, FORMAT_MAJOR);
    put_u16(&mut output, 10, FORMAT_MINOR);
    put_u32(&mut output, 12, HEADER_BYTES as u32);
    output[16] = kind.tag();
    output[17] = metric_tag(spec.metric)?;
    output[18] = kind.bits();
    put_u32(&mut output, 20, spec.dimension);
    put_u64(&mut output, 24, vector_count);
    put_u64(&mut output, 32, spec.build_seed);
    put_u64(&mut output, 40, metadata.len() as u64);
    put_u64(&mut output, 48, records.len() as u64);
    put_u32(&mut output, 56, code_bytes);
    put_u32(&mut output, 64, checksum::hash(metadata));
    put_u32(&mut output, 68, checksum::hash(records));
    let payload_digest = blake3::hash(&output[HEADER_BYTES..]);
    output[PAYLOAD_DIGEST_OFFSET..PAYLOAD_DIGEST_OFFSET + 32]
        .copy_from_slice(payload_digest.as_bytes());
    let header_crc = checksum::hash(&output[..HEADER_CRC_OFFSET]);
    put_u32(&mut output, HEADER_CRC_OFFSET, header_crc);
    Ok(output)
}

pub(crate) fn inspect(
    expected_kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    bytes: &[u8],
) -> Result<Layout> {
    if bytes.len() < HEADER_BYTES
        || &bytes[..8] != MAGIC
        || u16_at(bytes, 8)? != FORMAT_MAJOR
        || u16_at(bytes, 10)? != FORMAT_MINOR
        || u32_at(bytes, 12)? != HEADER_BYTES as u32
        || bytes[16] != expected_kind.tag()
        || bytes[18] != expected_kind.bits()
        || bytes[19] != 0
        || bytes[60..64] != [0; 4]
        || bytes[104..120] != [0; 16]
        || bytes[124..128] != [0; 4]
        || checksum::hash(&bytes[..HEADER_CRC_OFFSET]) != u32_at(bytes, HEADER_CRC_OFFSET)?
    {
        return Err(corrupt(
            "quantized artifact header, version or CRC is invalid",
        ));
    }
    if metric_from_tag(bytes[17])? != spec.metric
        || u32_at(bytes, 20)? != spec.dimension
        || u64_at(bytes, 32)? != spec.build_seed
    {
        return Err(corrupt(
            "quantized artifact does not match the requested spec",
        ));
    }
    let count = u64_at(bytes, 24)?;
    let metadata_len = to_usize(u64_at(bytes, 40)?)?;
    let records_len = to_usize(u64_at(bytes, 48)?)?;
    let code_bytes = expected_kind.code_bytes(spec.dimension).ok_or_else(limit)?;
    if u32_at(bytes, 56)? != code_bytes
        || metadata_len as u64
            != expected_kind
                .metadata_bytes(spec.dimension)
                .ok_or_else(limit)?
        || records_len as u64 != count.checked_mul(u64::from(code_bytes)).ok_or_else(limit)?
    {
        return Err(corrupt("quantized artifact section shape is invalid"));
    }
    let metadata_start = HEADER_BYTES;
    let records_start = metadata_start.checked_add(metadata_len).ok_or_else(limit)?;
    let end = records_start.checked_add(records_len).ok_or_else(limit)?;
    if end != bytes.len() {
        return Err(corrupt(
            "quantized artifact is truncated or has trailing bytes",
        ));
    }
    let metadata = metadata_start..records_start;
    let records = records_start..end;
    if checksum::hash(&bytes[metadata.clone()]) != u32_at(bytes, 64)?
        || checksum::hash(&bytes[records.clone()]) != u32_at(bytes, 68)?
        || blake3::hash(&bytes[HEADER_BYTES..]).as_bytes()
            != &bytes[PAYLOAD_DIGEST_OFFSET..PAYLOAD_DIGEST_OFFSET + 32]
    {
        return Err(corrupt("quantized artifact integrity evidence is invalid"));
    }
    let shape = QuantizedArtifactShape {
        vector_count: count,
        dimension: spec.dimension,
        padded_dimension: spec.dimension,
        code_bytes_per_vector: code_bytes,
        artifact_bytes: bytes.len() as u64,
    };
    shape.validate(spec)?;
    Ok(Layout {
        shape,
        metadata,
        records,
    })
}

pub(crate) fn record<'a>(bytes: &'a [u8], layout: &Layout, index: u64) -> Result<&'a [u8]> {
    if index >= layout.shape.vector_count {
        return Err(StableError::new(
            "VECTOR_QUANTIZED_INDEX",
            "quantized vector index is out of bounds",
        ));
    }
    let record_bytes = layout.shape.code_bytes_per_vector as usize;
    let start = layout
        .records
        .start
        .checked_add(
            usize::try_from(index)
                .map_err(|_| limit())?
                .checked_mul(record_bytes)
                .ok_or_else(limit)?,
        )
        .ok_or_else(limit)?;
    bytes
        .get(start..start.checked_add(record_bytes).ok_or_else(limit)?)
        .ok_or_else(|| corrupt("quantized record is truncated"))
}

fn metric_tag(metric: VectorMetric) -> Result<u8> {
    match metric {
        VectorMetric::L2 => Ok(1),
        VectorMetric::Cosine => Ok(2),
        VectorMetric::L2Squared => Ok(3),
        VectorMetric::InnerProduct => Ok(4),
        VectorMetric::Poincare | VectorMetric::Lorentz => Err(corrupt(
            "hyperbolic metric is not supported by scalar quantization",
        )),
    }
}

fn metric_from_tag(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::Cosine),
        3 => Ok(VectorMetric::L2Squared),
        4 => Ok(VectorMetric::InnerProduct),
        _ => Err(corrupt("quantized artifact metric is unknown")),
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
        .ok_or_else(|| corrupt("quantized artifact is truncated"))
}
fn to_usize(value: u64) -> Result<usize> {
    usize::try_from(value)
        .ok()
        .filter(|value| *value <= isize::MAX as usize)
        .ok_or_else(limit)
}
fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_ARTIFACT_CORRUPT", message)
}
fn limit() -> StableError {
    StableError::new(
        "VECTOR_QUANTIZED_ARTIFACT_LIMIT",
        "quantized artifact size exceeds supported limits",
    )
}
