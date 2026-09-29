use std::ops::Range;

use cognivium_common::{Digest, Result, checksum};
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::{
    QuantizedVectorPageShape, SegmentedQuantizationModelShape,
};

use crate::binary::{code_bytes, padded_dimension};
use crate::config::{corrupt, limit, metric_from_tag, metric_tag, validate_metric_identity};

const MODEL_MAGIC: &[u8; 8] = b"CGVBQM01";
const PAGE_MAGIC: &[u8; 8] = b"CGVBQP01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const MODEL_HEADER_BYTES: usize = 256;
pub(crate) const PAGE_HEADER_BYTES: usize = 160;
const MODEL_PAYLOAD_CRC_OFFSET: usize = 156;
const MODEL_HEADER_CRC_OFFSET: usize = 160;
const PAGE_PAYLOAD_CRC_OFFSET: usize = 120;
const PAGE_HEADER_CRC_OFFSET: usize = 124;

#[derive(Debug, Clone)]
pub(crate) struct ModelLayout {
    pub(crate) shape: SegmentedQuantizationModelShape,
    pub(crate) training_vector_count: u64,
    pub(crate) authority_digest: [u8; 32],
    pub(crate) center: Range<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct PageLayout {
    pub(crate) shape: QuantizedVectorPageShape,
    pub(crate) records: Range<usize>,
    pub(crate) record_bytes: usize,
}

pub(crate) fn encode_model(
    spec: VectorQuantizationSpec,
    training_vector_count: u64,
    authority_digest: [u8; 32],
    center: &[f32],
) -> Result<Vec<u8>> {
    let padded = padded_dimension(spec.dimension)? as usize;
    if center.len() != padded || center.iter().any(|value| !value.is_finite()) {
        return Err(corrupt("binary center shape or value is invalid"));
    }
    let center_bytes = padded
        .checked_mul(4)
        .ok_or_else(|| limit("binary center byte length overflows"))?;
    let artifact_bytes = MODEL_HEADER_BYTES
        .checked_add(center_bytes)
        .ok_or_else(|| limit("binary model artifact length overflows"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| limit("binary model artifact allocation failed"))?;
    output.resize(MODEL_HEADER_BYTES, 0);
    for value in center {
        output.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    output[..8].copy_from_slice(MODEL_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, MODEL_HEADER_BYTES as u32);
    output[16] = 3;
    output[17] = metric_tag(spec.metric);
    output[18] = 1;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(&mut output, 24, padded as u32);
    put_u64(&mut output, 32, spec.curvature_bits);
    put_u64(&mut output, 40, spec.build_seed);
    put_u64(&mut output, 48, training_vector_count);
    put_u32(&mut output, 56, code_bytes(spec)?);
    put_u64(&mut output, 64, MODEL_HEADER_BYTES as u64);
    put_u64(&mut output, 72, center_bytes as u64);
    output[80..112].copy_from_slice(&authority_digest);
    let payload_digest = blake3::hash(&output[MODEL_HEADER_BYTES..]);
    let payload_crc = checksum::hash(&output[MODEL_HEADER_BYTES..]);
    output[112..144].copy_from_slice(payload_digest.as_bytes());
    put_u64(&mut output, 144, center_bytes as u64);
    put_u32(&mut output, MODEL_PAYLOAD_CRC_OFFSET, payload_crc);
    let header_crc = header_crc(&output[..MODEL_HEADER_BYTES], MODEL_HEADER_CRC_OFFSET);
    put_u32(&mut output, MODEL_HEADER_CRC_OFFSET, header_crc);
    Ok(output)
}

pub(crate) fn inspect_model(spec: VectorQuantizationSpec, artifact: &[u8]) -> Result<ModelLayout> {
    if artifact.len() < MODEL_HEADER_BYTES
        || artifact.get(..8) != Some(MODEL_MAGIC)
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != MODEL_HEADER_BYTES as u32
    {
        return Err(corrupt("binary model header is missing or unsupported"));
    }
    let metric = metric_from_tag(artifact[17])?;
    validate_metric_identity(metric, u64_at(artifact, 32)?)?;
    let padded = padded_dimension(spec.dimension)?;
    let center_offset = usize_at(artifact, 64)?;
    let center_bytes = usize_at(artifact, 72)?;
    let expected_center_bytes = usize::try_from(padded)
        .ok()
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(|| limit("binary center byte length overflows"))?;
    if artifact[16] != 3
        || metric != spec.metric
        || artifact[18] != 1
        || artifact[19] != 0
        || u32_at(artifact, 20)? != spec.dimension
        || u32_at(artifact, 24)? != padded
        || artifact[28..32].iter().any(|byte| *byte != 0)
        || u64_at(artifact, 32)? != spec.curvature_bits
        || u64_at(artifact, 40)? != spec.build_seed
        || u32_at(artifact, 56)? != code_bytes(spec)?
        || u32_at(artifact, 60)? != 0
        || center_offset != MODEL_HEADER_BYTES
        || center_bytes != expected_center_bytes
        || usize_at(artifact, 144)? != center_bytes
        || artifact[152..156].iter().any(|byte| *byte != 0)
        || artifact[164..MODEL_HEADER_BYTES]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("binary model does not match its specification"));
    }
    let end = center_offset
        .checked_add(center_bytes)
        .ok_or_else(|| limit("binary model length overflows"))?;
    if artifact.len() != end {
        return Err(corrupt("binary model length is invalid"));
    }
    if header_crc(&artifact[..MODEL_HEADER_BYTES], MODEL_HEADER_CRC_OFFSET)
        != u32_at(artifact, MODEL_HEADER_CRC_OFFSET)?
    {
        return Err(corrupt("binary model header checksum is invalid"));
    }
    let payload = &artifact[center_offset..end];
    if checksum::hash(payload) != u32_at(artifact, MODEL_PAYLOAD_CRC_OFFSET)?
        || blake3::hash(payload).as_bytes() != &artifact[112..144]
    {
        return Err(corrupt("binary model payload integrity is invalid"));
    }
    for value in payload.as_chunks::<4>().0 {
        if !f32::from_bits(u32::from_le_bytes(*value)).is_finite() {
            return Err(corrupt("binary model center contains a non-finite value"));
        }
    }
    let training_vector_count = u64_at(artifact, 48)?;
    let shape = SegmentedQuantizationModelShape {
        training_vector_count,
        dimension: spec.dimension,
        padded_dimension: padded,
        artifact_bytes: artifact.len() as u64,
        model_digest: Digest::blake3(artifact),
    }
    .validate(spec)?;
    Ok(ModelLayout {
        shape,
        training_vector_count,
        authority_digest: take(artifact, 80)?,
        center: center_offset..end,
    })
}

pub(crate) fn decode_center(artifact: &[u8], range: Range<usize>) -> Result<Vec<f32>> {
    let bytes = artifact
        .get(range)
        .ok_or_else(|| corrupt("binary center is truncated"))?;
    if !bytes.len().is_multiple_of(4) {
        return Err(corrupt("binary center is not f32 aligned"));
    }
    let mut center = Vec::new();
    center
        .try_reserve_exact(bytes.len() / 4)
        .map_err(|_| limit("binary center allocation failed"))?;
    for value in bytes.as_chunks::<4>().0 {
        let value = f32::from_bits(u32::from_le_bytes(*value));
        if !value.is_finite() {
            return Err(corrupt("binary center contains a non-finite value"));
        }
        center.push(value);
    }
    Ok(center)
}

pub(crate) fn encode_page(
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    let record_bytes = code_bytes(spec)? as usize;
    let expected_records = usize::try_from(vector_count)
        .ok()
        .and_then(|count| count.checked_mul(record_bytes))
        .ok_or_else(|| limit("binary page record length overflows"))?;
    if records.len() != expected_records {
        return Err(corrupt("binary page record shape is invalid"));
    }
    let artifact_bytes = PAGE_HEADER_BYTES
        .checked_add(records.len())
        .ok_or_else(|| limit("binary page length overflows"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| limit("binary page allocation failed"))?;
    output.resize(PAGE_HEADER_BYTES, 0);
    output.extend_from_slice(records);
    output[..8].copy_from_slice(PAGE_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, PAGE_HEADER_BYTES as u32);
    output[16] = 3;
    output[17] = metric_tag(spec.metric);
    output[18] = 1;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(&mut output, 24, padded_dimension(spec.dimension)?);
    put_u32(&mut output, 28, record_bytes as u32);
    put_u64(&mut output, 32, vector_count);
    put_u64(&mut output, 40, PAGE_HEADER_BYTES as u64);
    put_u64(&mut output, 48, records.len() as u64);
    output[56..88].copy_from_slice(&digest_bytes(model_digest)?);
    output[88..120].copy_from_slice(blake3::hash(records).as_bytes());
    put_u32(
        &mut output,
        PAGE_PAYLOAD_CRC_OFFSET,
        checksum::hash(records),
    );
    let header_crc = header_crc(&output[..PAGE_HEADER_BYTES], PAGE_HEADER_CRC_OFFSET);
    put_u32(&mut output, PAGE_HEADER_CRC_OFFSET, header_crc);
    Ok(output)
}

pub(crate) fn inspect_page(
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    artifact: &[u8],
) -> Result<PageLayout> {
    if artifact.len() < PAGE_HEADER_BYTES
        || artifact.get(..8) != Some(PAGE_MAGIC)
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != PAGE_HEADER_BYTES as u32
    {
        return Err(corrupt("binary page header is missing or unsupported"));
    }
    let metric = metric_from_tag(artifact[17])?;
    let record_bytes = usize::try_from(u32_at(artifact, 28)?)
        .map_err(|_| limit("binary record width exceeds address space"))?;
    let vector_count = u64_at(artifact, 32)?;
    let records_offset = usize_at(artifact, 40)?;
    let records_bytes = usize_at(artifact, 48)?;
    let expected_records = usize::try_from(vector_count)
        .ok()
        .and_then(|count| count.checked_mul(record_bytes))
        .ok_or_else(|| limit("binary page record length overflows"))?;
    if artifact[16] != 3
        || metric != spec.metric
        || artifact[18] != 1
        || artifact[19] != 0
        || u32_at(artifact, 20)? != spec.dimension
        || u32_at(artifact, 24)? != padded_dimension(spec.dimension)?
        || record_bytes != code_bytes(spec)? as usize
        || records_offset != PAGE_HEADER_BYTES
        || records_bytes != expected_records
        || take::<32>(artifact, 56)? != digest_bytes(model_digest)?
        || artifact[128..PAGE_HEADER_BYTES]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt(
            "binary page does not match its model or specification",
        ));
    }
    let end = records_offset
        .checked_add(records_bytes)
        .ok_or_else(|| limit("binary page length overflows"))?;
    if artifact.len() != end {
        return Err(corrupt("binary page length is invalid"));
    }
    if header_crc(&artifact[..PAGE_HEADER_BYTES], PAGE_HEADER_CRC_OFFSET)
        != u32_at(artifact, PAGE_HEADER_CRC_OFFSET)?
    {
        return Err(corrupt("binary page header checksum is invalid"));
    }
    let records = records_offset..end;
    let payload = &artifact[records.clone()];
    if checksum::hash(payload) != u32_at(artifact, PAGE_PAYLOAD_CRC_OFFSET)?
        || blake3::hash(payload).as_bytes() != &artifact[88..120]
    {
        return Err(corrupt("binary page payload integrity is invalid"));
    }
    for record in payload.chunks_exact(record_bytes) {
        crate::binary::validate_code(spec, record)?;
    }
    let shape = QuantizedVectorPageShape {
        vector_count,
        dimension: spec.dimension,
        padded_dimension: padded_dimension(spec.dimension)?,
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

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("binary model digest is not canonical BLAKE3"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|value| *value.as_bytes())
        .map_err(|_| corrupt("binary model digest cannot be decoded"))
}

fn header_crc(bytes: &[u8], offset: usize) -> u32 {
    let mut copy = bytes.to_vec();
    copy[offset..offset + 4].fill(0);
    checksum::hash(&copy)
}

fn take<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("binary artifact header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("binary artifact field is invalid"))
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

fn usize_at(bytes: &[u8], offset: usize) -> Result<usize> {
    usize::try_from(u64_at(bytes, offset)?)
        .map_err(|_| limit("binary artifact offset exceeds address space"))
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
