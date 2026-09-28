use std::ops::Range;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::{
    QuantizedVectorPageShape, SegmentedQuantizationModelShape,
};

const MODEL_MAGIC: &[u8; 8] = b"CGVEXM01";
const PAGE_MAGIC: &[u8; 8] = b"CGVEXP01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const MODEL_HEADER_BYTES: usize = 128;
pub(crate) const PAGE_HEADER_BYTES: usize = 160;
const MODEL_BINDING_OFFSET: usize = 56;
const MODEL_CRC_OFFSET: usize = 88;
const PAGE_CRC_OFFSET: usize = 132;

#[derive(Debug, Clone)]
pub(crate) struct PageLayout {
    pub(crate) shape: QuantizedVectorPageShape,
    pub(crate) records: Range<usize>,
    pub(crate) record_bytes: usize,
}

pub(crate) fn encode_model(spec: VectorQuantizationSpec, training_count: u64) -> Result<Vec<u8>> {
    spec.validate()?;
    let mut output = vec![0_u8; MODEL_HEADER_BYTES];
    output[..8].copy_from_slice(MODEL_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, MODEL_HEADER_BYTES as u32);
    put_u32(&mut output, 16, spec.dimension);
    output[20] = metric_tag(spec.metric);
    output[21] = 32;
    put_u64(&mut output, 24, spec.curvature_bits);
    put_u64(&mut output, 32, spec.build_seed);
    put_u64(&mut output, 40, training_count);
    put_u32(&mut output, 48, code_bytes(spec)?);
    let binding = blake3::hash(&output[..MODEL_BINDING_OFFSET]);
    output[MODEL_BINDING_OFFSET..MODEL_BINDING_OFFSET + 32].copy_from_slice(binding.as_bytes());
    let crc = header_crc(&output, MODEL_CRC_OFFSET);
    put_u32(&mut output, MODEL_CRC_OFFSET, crc);
    Ok(output)
}

pub(crate) fn inspect_model(
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<SegmentedQuantizationModelShape> {
    spec.validate()?;
    if artifact.len() != MODEL_HEADER_BYTES
        || artifact[..8] != MODEL_MAGIC[..]
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != MODEL_HEADER_BYTES as u32
        || u32_at(artifact, 16)? != spec.dimension
        || decode_metric(artifact[20])? != spec.metric
        || artifact[21] != 32
        || artifact[22..24] != [0; 2]
        || u64_at(artifact, 24)? != spec.curvature_bits
        || u64_at(artifact, 32)? != spec.build_seed
        || u32_at(artifact, 48)? != code_bytes(spec)?
        || artifact[52..56] != [0; 4]
        || artifact[92..].iter().any(|byte| *byte != 0)
        || u32_at(artifact, MODEL_CRC_OFFSET)? != header_crc(artifact, MODEL_CRC_OFFSET)
        || artifact[MODEL_BINDING_OFFSET..MODEL_BINDING_OFFSET + 32]
            != blake3::hash(&artifact[..MODEL_BINDING_OFFSET]).as_bytes()[..]
    {
        return Err(corrupt("exact FP32 model header or binding is invalid"));
    }
    SegmentedQuantizationModelShape {
        training_vector_count: u64_at(artifact, 40)?,
        dimension: spec.dimension,
        padded_dimension: spec.dimension,
        artifact_bytes: MODEL_HEADER_BYTES as u64,
        model_digest: Digest::blake3(artifact),
    }
    .validate(spec)
}

pub(crate) fn encode_page(
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    spec.validate()?;
    let record_bytes = code_bytes(spec)? as usize;
    let count = usize::try_from(vector_count).map_err(|_| limit("vector count exceeds usize"))?;
    if records.len() != record_bytes.checked_mul(count).ok_or_else(limit_overflow)? {
        return Err(corrupt("exact FP32 page record shape is invalid"));
    }
    let digest = digest_bytes(model_digest)?;
    let total = PAGE_HEADER_BYTES
        .checked_add(records.len())
        .ok_or_else(limit_overflow)?;
    let mut output = vec![0_u8; PAGE_HEADER_BYTES];
    output
        .try_reserve_exact(records.len())
        .map_err(|_| limit("exact FP32 page allocation failed"))?;
    output.extend_from_slice(records);
    output[..8].copy_from_slice(PAGE_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, PAGE_HEADER_BYTES as u32);
    put_u32(&mut output, 16, spec.dimension);
    output[20] = metric_tag(spec.metric);
    output[21] = 32;
    put_u64(&mut output, 24, spec.curvature_bits);
    put_u64(&mut output, 32, spec.build_seed);
    put_u64(&mut output, 40, vector_count);
    put_u32(&mut output, 48, record_bytes as u32);
    put_u32(&mut output, 52, spec.dimension);
    put_u64(&mut output, 56, records.len() as u64);
    output[64..96].copy_from_slice(&digest);
    put_u32(&mut output, 96, checksum::hash(records));
    output[100..132].copy_from_slice(blake3::hash(records).as_bytes());
    let crc = header_crc(&output[..PAGE_HEADER_BYTES], PAGE_CRC_OFFSET);
    put_u32(&mut output, PAGE_CRC_OFFSET, crc);
    if output.len() != total {
        return Err(limit("exact FP32 page length changed during encoding"));
    }
    Ok(output)
}

pub(crate) fn inspect_page(
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    artifact: &[u8],
) -> Result<PageLayout> {
    spec.validate()?;
    let expected_digest = digest_bytes(model_digest)?;
    if artifact.len() < PAGE_HEADER_BYTES
        || artifact[..8] != PAGE_MAGIC[..]
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != PAGE_HEADER_BYTES as u32
        || u32_at(artifact, 16)? != spec.dimension
        || decode_metric(artifact[20])? != spec.metric
        || artifact[21] != 32
        || artifact[22..24] != [0; 2]
        || u64_at(artifact, 24)? != spec.curvature_bits
        || u64_at(artifact, 32)? != spec.build_seed
        || u32_at(artifact, 48)? != code_bytes(spec)?
        || u32_at(artifact, 52)? != spec.dimension
        || artifact[64..96] != expected_digest
        || artifact[136..PAGE_HEADER_BYTES]
            .iter()
            .any(|byte| *byte != 0)
        || u32_at(artifact, PAGE_CRC_OFFSET)?
            != header_crc(&artifact[..PAGE_HEADER_BYTES], PAGE_CRC_OFFSET)
    {
        return Err(corrupt("exact FP32 page header or binding is invalid"));
    }
    let vector_count = u64_at(artifact, 40)?;
    let payload_bytes = usize::try_from(u64_at(artifact, 56)?)
        .map_err(|_| limit("exact FP32 payload exceeds address space"))?;
    let record_bytes = code_bytes(spec)? as usize;
    let expected_payload = usize::try_from(vector_count)
        .ok()
        .and_then(|count| count.checked_mul(record_bytes))
        .ok_or_else(limit_overflow)?;
    let records_end = PAGE_HEADER_BYTES
        .checked_add(payload_bytes)
        .ok_or_else(limit_overflow)?;
    let records = PAGE_HEADER_BYTES..records_end;
    if payload_bytes != expected_payload
        || records.end != artifact.len()
        || u32_at(artifact, 96)? != checksum::hash(&artifact[records.clone()])
        || artifact[100..132] != blake3::hash(&artifact[records.clone()]).as_bytes()[..]
    {
        return Err(corrupt("exact FP32 page payload integrity is invalid"));
    }
    let shape = QuantizedVectorPageShape {
        vector_count,
        dimension: spec.dimension,
        padded_dimension: spec.dimension,
        code_bytes_per_vector: record_bytes as u32,
        artifact_bytes: artifact.len() as u64,
        model_digest: model_digest.clone(),
    }
    .validate(spec, model_digest)?;
    Ok(PageLayout {
        shape,
        records,
        record_bytes,
    })
}

pub(crate) fn code_bytes(spec: VectorQuantizationSpec) -> Result<u32> {
    spec.dimension
        .checked_mul(4)
        .ok_or_else(|| limit("exact FP32 code bytes overflow"))
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("model digest is not canonical BLAKE3"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|value| *value.as_bytes())
        .map_err(|_| corrupt("model digest cannot be decoded"))
}

fn metric_tag(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::L2 => 1,
        VectorMetric::Cosine => 2,
        VectorMetric::L2Squared => 3,
        VectorMetric::InnerProduct => 4,
        VectorMetric::Poincare => 5,
        VectorMetric::Lorentz => 6,
    }
}

fn decode_metric(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::Cosine),
        3 => Ok(VectorMetric::L2Squared),
        4 => Ok(VectorMetric::InnerProduct),
        5 => Ok(VectorMetric::Poincare),
        6 => Ok(VectorMetric::Lorentz),
        _ => Err(corrupt("exact FP32 metric tag is invalid")),
    }
}

fn header_crc(bytes: &[u8], offset: usize) -> u32 {
    let mut copy = bytes.to_vec();
    copy[offset..offset + 4].fill(0);
    checksum::hash(&copy)
}

fn take<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("exact FP32 artifact header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("exact FP32 artifact field is invalid"))
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(take(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(take(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(take(bytes, offset)?))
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

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_ARTIFACT_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_MEMORY_LIMIT", message)
}

fn limit_overflow() -> StableError {
    limit("exact FP32 artifact size overflows")
}
