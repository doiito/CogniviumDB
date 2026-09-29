use std::ops::Range;

use cognivium_common::{Digest, Result, checksum};
use cognivium_index_api::quantization::VectorQuantizationSpec;
use cognivium_index_api::segmented_quantization::{
    QuantizedVectorPageShape, SegmentedQuantizationModelShape,
};

use crate::config::{
    Algorithm, CENTROID_COUNT, MAX_TRAINING_ELEMENTS, MAX_TRAINING_VECTORS, OPQ_BLOCK_DIMENSIONS,
    OPQ_ITERATIONS, SUBVECTOR_DIMENSIONS, TRAINING_ITERATIONS, code_bytes_for,
    codebook_elements_for, corrupt, limit, metric_from_tag, metric_tag, padded_dimension_for,
    validate_metric_identity,
};

const MODEL_MAGIC: &[u8; 8] = b"CGVPQM01";
const PAGE_MAGIC: &[u8; 8] = b"CGVQPG01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const MODEL_HEADER_BYTES: usize = 256;
pub(crate) const PAGE_HEADER_BYTES: usize = 160;
const MODEL_PAYLOAD_CRC_OFFSET: usize = 200;
const MODEL_HEADER_CRC_OFFSET: usize = 204;
const PAGE_PAYLOAD_CRC_OFFSET: usize = 120;
const PAGE_HEADER_CRC_OFFSET: usize = 124;

#[derive(Debug, Clone)]
pub(crate) struct ModelLayout {
    pub(crate) shape: SegmentedQuantizationModelShape,
    pub(crate) algorithm: Algorithm,
    pub(crate) training_vector_count: u64,
    pub(crate) sampled_vector_count: u64,
    pub(crate) sample_digest: [u8; 32],
    pub(crate) codebooks: Range<usize>,
    pub(crate) rotation: Range<usize>,
}

#[derive(Debug, Clone)]
pub(crate) struct PageLayout {
    pub(crate) shape: QuantizedVectorPageShape,
    pub(crate) algorithm: Algorithm,
    pub(crate) records: Range<usize>,
    pub(crate) record_bytes: usize,
}

pub(crate) struct ModelEncoding<'a> {
    pub(crate) algorithm: Algorithm,
    pub(crate) training_vector_count: u64,
    pub(crate) sampled_vector_count: u64,
    pub(crate) sample_digest: [u8; 32],
    pub(crate) codebooks: &'a [f32],
    pub(crate) rotation: &'a [f32],
}

pub(crate) fn encode_model(
    spec: VectorQuantizationSpec,
    encoding: ModelEncoding<'_>,
) -> Result<Vec<u8>> {
    if !matches!(encoding.algorithm, Algorithm::Pq8 | Algorithm::Opq8) {
        return Err(corrupt("model encoder does not support this algorithm"));
    }
    let expected_codebook_elements =
        usize::try_from(codebook_elements_for(encoding.algorithm, spec)?)
            .map_err(|_| limit("codebook exceeds address space"))?;
    let expected_rotation_elements = match encoding.algorithm {
        Algorithm::Pq8 => 0,
        Algorithm::Opq8 => crate::opq::expected_rotation_elements(spec)?,
        Algorithm::Binary => 0,
    };
    if encoding.codebooks.len() != expected_codebook_elements
        || encoding.codebooks.iter().any(|value| !value.is_finite())
        || encoding.rotation.len() != expected_rotation_elements
        || encoding.rotation.iter().any(|value| !value.is_finite())
        || encoding.sampled_vector_count > encoding.training_vector_count
        || encoding.sampled_vector_count > MAX_TRAINING_VECTORS
    {
        return Err(corrupt("model encoding shape or value is invalid"));
    }
    let codebook_bytes = encoding
        .codebooks
        .len()
        .checked_mul(4)
        .ok_or_else(|| limit("codebook byte length overflows"))?;
    let rotation_bytes = encoding
        .rotation
        .len()
        .checked_mul(4)
        .ok_or_else(|| limit("rotation byte length overflows"))?;
    let payload_bytes = rotation_bytes
        .checked_add(codebook_bytes)
        .ok_or_else(|| limit("model payload byte length overflows"))?;
    let artifact_bytes = MODEL_HEADER_BYTES
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("model artifact length overflows"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| limit("model artifact allocation failed"))?;
    output.resize(MODEL_HEADER_BYTES, 0);
    for value in encoding.rotation {
        output.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    for value in encoding.codebooks {
        output.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    output[..8].copy_from_slice(MODEL_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, MODEL_HEADER_BYTES as u32);
    output[16] = encoding.algorithm as u8;
    output[17] = metric_tag(spec.metric);
    output[18] = 8;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(
        &mut output,
        24,
        padded_dimension_for(encoding.algorithm, spec.dimension)?,
    );
    put_u16(&mut output, 28, SUBVECTOR_DIMENSIONS as u16);
    put_u16(&mut output, 30, CENTROID_COUNT as u16);
    put_u16(&mut output, 32, TRAINING_ITERATIONS);
    put_u16(
        &mut output,
        34,
        if encoding.algorithm == Algorithm::Opq8 {
            OPQ_ITERATIONS
        } else {
            0
        },
    );
    put_u16(
        &mut output,
        36,
        if encoding.algorithm == Algorithm::Opq8 {
            OPQ_BLOCK_DIMENSIONS as u16
        } else {
            0
        },
    );
    put_u64(&mut output, 40, spec.curvature_bits);
    put_u64(&mut output, 48, spec.build_seed);
    put_u64(&mut output, 56, encoding.training_vector_count);
    put_u64(&mut output, 64, encoding.sampled_vector_count);
    put_u64(&mut output, 72, MAX_TRAINING_VECTORS);
    put_u32(&mut output, 80, code_bytes_for(encoding.algorithm, spec)?);
    put_u32(&mut output, 84, MAX_TRAINING_ELEMENTS as u32);
    put_u64(&mut output, 88, MODEL_HEADER_BYTES as u64);
    put_u64(&mut output, 96, payload_bytes as u64);
    put_u64(&mut output, 104, rotation_bytes as u64);
    put_u64(&mut output, 112, codebook_bytes as u64);
    put_u64(&mut output, 120, 0);
    put_u64(&mut output, 128, rotation_bytes as u64);
    output[136..168].copy_from_slice(&encoding.sample_digest);
    let payload_digest = blake3::hash(&output[MODEL_HEADER_BYTES..]);
    output[168..200].copy_from_slice(payload_digest.as_bytes());
    let payload_crc = checksum::hash(&output[MODEL_HEADER_BYTES..]);
    put_u32(&mut output, MODEL_PAYLOAD_CRC_OFFSET, payload_crc);
    let header_crc = header_crc(&output[..MODEL_HEADER_BYTES], MODEL_HEADER_CRC_OFFSET);
    put_u32(&mut output, MODEL_HEADER_CRC_OFFSET, header_crc);
    Ok(output)
}

pub(crate) fn inspect_model(
    spec: VectorQuantizationSpec,
    expected_algorithm: Algorithm,
    artifact: &[u8],
) -> Result<ModelLayout> {
    if artifact.len() < MODEL_HEADER_BYTES
        || artifact.get(..8) != Some(MODEL_MAGIC)
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != MODEL_HEADER_BYTES as u32
    {
        return Err(corrupt("PQ model header is missing or unsupported"));
    }
    let algorithm = Algorithm::from_tag(artifact[16])?;
    let metric = metric_from_tag(artifact[17])?;
    validate_metric_identity(metric, u64_at(artifact, 40)?)?;
    let dimension = u32_at(artifact, 20)?;
    let padded = u32_at(artifact, 24)?;
    let training_count = u64_at(artifact, 56)?;
    let sampled_count = u64_at(artifact, 64)?;
    let payload_offset = usize_at(artifact, 88)?;
    let payload_bytes = usize_at(artifact, 96)?;
    let codebook_offset = usize_at(artifact, 104)?;
    let codebook_bytes = usize_at(artifact, 112)?;
    let rotation_offset = usize_at(artifact, 120)?;
    let rotation_bytes = usize_at(artifact, 128)?;
    let expected_codebook_bytes = usize::try_from(codebook_elements_for(algorithm, spec)?)
        .ok()
        .and_then(|value| value.checked_mul(4))
        .ok_or_else(|| limit("expected codebook byte length overflows"))?;
    let expected_payload_bytes = rotation_bytes
        .checked_add(codebook_bytes)
        .ok_or_else(|| limit("model section lengths overflow"))?;
    if algorithm != expected_algorithm
        || !matches!(algorithm, Algorithm::Pq8 | Algorithm::Opq8)
        || metric != spec.metric
        || dimension != spec.dimension
        || padded != padded_dimension_for(algorithm, spec.dimension)?
        || artifact[18] != 8
        || artifact[19] != 0
        || u16_at(artifact, 28)? != SUBVECTOR_DIMENSIONS as u16
        || u16_at(artifact, 30)? != CENTROID_COUNT as u16
        || u16_at(artifact, 32)? != TRAINING_ITERATIONS
        || u16_at(artifact, 34)?
            != if algorithm == Algorithm::Opq8 {
                OPQ_ITERATIONS
            } else {
                0
            }
        || u16_at(artifact, 36)?
            != if algorithm == Algorithm::Opq8 {
                OPQ_BLOCK_DIMENSIONS as u16
            } else {
                0
            }
        || u16_at(artifact, 38)? != 0
        || u64_at(artifact, 40)? != spec.curvature_bits
        || u64_at(artifact, 48)? != spec.build_seed
        || sampled_count > training_count
        || sampled_count > MAX_TRAINING_VECTORS
        || u64_at(artifact, 72)? != MAX_TRAINING_VECTORS
        || u32_at(artifact, 80)? != code_bytes_for(algorithm, spec)?
        || u32_at(artifact, 84)? != MAX_TRAINING_ELEMENTS as u32
        || payload_offset != MODEL_HEADER_BYTES
        || codebook_offset != rotation_bytes
        || codebook_bytes != expected_codebook_bytes
        || rotation_offset != 0
        || rotation_bytes
            != match algorithm {
                Algorithm::Pq8 => 0,
                Algorithm::Opq8 => crate::opq::expected_rotation_elements(spec)?
                    .checked_mul(4)
                    .ok_or_else(|| limit("expected rotation byte length overflows"))?,
                Algorithm::Binary => 0,
            }
        || payload_bytes != expected_payload_bytes
        || artifact[208..MODEL_HEADER_BYTES]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("PQ model does not match its specification"));
    }
    let expected_len = payload_offset
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("model artifact length overflows"))?;
    if artifact.len() != expected_len {
        return Err(corrupt("PQ model length is invalid"));
    }
    if header_crc(&artifact[..MODEL_HEADER_BYTES], MODEL_HEADER_CRC_OFFSET)
        != u32_at(artifact, MODEL_HEADER_CRC_OFFSET)?
    {
        return Err(corrupt("PQ model header checksum is invalid"));
    }
    let payload = &artifact[payload_offset..];
    if checksum::hash(payload) != u32_at(artifact, MODEL_PAYLOAD_CRC_OFFSET)?
        || blake3::hash(payload).as_bytes() != &artifact[168..200]
    {
        return Err(corrupt("PQ model payload integrity is invalid"));
    }
    for value in payload.as_chunks::<4>().0 {
        let value = f32::from_bits(u32::from_le_bytes(*value));
        if !value.is_finite() {
            return Err(corrupt("PQ model contains a non-finite codebook value"));
        }
    }
    let sample_digest = take::<32>(artifact, 136)?;
    let codebooks = payload_offset + codebook_offset
        ..payload_offset
            .checked_add(codebook_offset)
            .and_then(|value| value.checked_add(codebook_bytes))
            .ok_or_else(|| limit("codebook range overflows"))?;
    let rotation = payload_offset + rotation_offset
        ..payload_offset
            .checked_add(rotation_offset)
            .and_then(|value| value.checked_add(rotation_bytes))
            .ok_or_else(|| limit("rotation range overflows"))?;
    let shape = SegmentedQuantizationModelShape {
        training_vector_count: training_count,
        dimension,
        padded_dimension: padded,
        artifact_bytes: artifact.len() as u64,
        model_digest: Digest::blake3(artifact),
    }
    .validate(spec)?;
    Ok(ModelLayout {
        shape,
        algorithm,
        training_vector_count: training_count,
        sampled_vector_count: sampled_count,
        sample_digest,
        codebooks,
        rotation,
    })
}

pub(crate) fn decode_f32_section(artifact: &[u8], range: Range<usize>) -> Result<Vec<f32>> {
    if !range.len().is_multiple_of(4) {
        return Err(corrupt("f32 model section is not aligned"));
    }
    let bytes = artifact
        .get(range)
        .ok_or_else(|| corrupt("f32 model section is truncated"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(bytes.len() / 4)
        .map_err(|_| limit("f32 model section allocation failed"))?;
    for value in bytes.as_chunks::<4>().0 {
        let value = f32::from_bits(u32::from_le_bytes(*value));
        if !value.is_finite() {
            return Err(corrupt("f32 model section contains a non-finite value"));
        }
        output.push(value);
    }
    Ok(output)
}

pub(crate) fn encode_page(
    spec: VectorQuantizationSpec,
    algorithm: Algorithm,
    model_digest: &Digest,
    records: &[u8],
    vector_count: u64,
) -> Result<Vec<u8>> {
    let record_bytes = code_bytes_for(algorithm, spec)? as usize;
    let expected_records = usize::try_from(vector_count)
        .ok()
        .and_then(|count| count.checked_mul(record_bytes))
        .ok_or_else(|| limit("PQ page record length overflows"))?;
    if !matches!(algorithm, Algorithm::Pq8 | Algorithm::Opq8) || records.len() != expected_records {
        return Err(corrupt("PQ page record shape is invalid"));
    }
    let model_digest_bytes = digest_bytes(model_digest)?;
    let artifact_bytes = PAGE_HEADER_BYTES
        .checked_add(records.len())
        .ok_or_else(|| limit("PQ page artifact length overflows"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| limit("PQ page artifact allocation failed"))?;
    output.resize(PAGE_HEADER_BYTES, 0);
    output.extend_from_slice(records);
    output[..8].copy_from_slice(PAGE_MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, PAGE_HEADER_BYTES as u32);
    output[16] = algorithm as u8;
    output[17] = metric_tag(spec.metric);
    output[18] = 8;
    put_u32(&mut output, 20, spec.dimension);
    put_u32(
        &mut output,
        24,
        padded_dimension_for(algorithm, spec.dimension)?,
    );
    put_u32(&mut output, 28, record_bytes as u32);
    put_u64(&mut output, 32, vector_count);
    put_u64(&mut output, 40, PAGE_HEADER_BYTES as u64);
    put_u64(&mut output, 48, records.len() as u64);
    output[56..88].copy_from_slice(&model_digest_bytes);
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
    expected_algorithm: Algorithm,
    model_digest: &Digest,
    artifact: &[u8],
) -> Result<PageLayout> {
    if artifact.len() < PAGE_HEADER_BYTES
        || artifact.get(..8) != Some(PAGE_MAGIC)
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != PAGE_HEADER_BYTES as u32
    {
        return Err(corrupt("PQ page header is missing or unsupported"));
    }
    let algorithm = Algorithm::from_tag(artifact[16])?;
    let metric = metric_from_tag(artifact[17])?;
    let record_bytes = usize::try_from(u32_at(artifact, 28)?)
        .map_err(|_| limit("PQ page record width exceeds address space"))?;
    let vector_count = u64_at(artifact, 32)?;
    let records_offset = usize_at(artifact, 40)?;
    let records_bytes = usize_at(artifact, 48)?;
    let expected_records = usize::try_from(vector_count)
        .ok()
        .and_then(|count| count.checked_mul(record_bytes))
        .ok_or_else(|| limit("PQ page record length overflows"))?;
    if algorithm != expected_algorithm
        || !matches!(algorithm, Algorithm::Pq8 | Algorithm::Opq8)
        || metric != spec.metric
        || artifact[18] != 8
        || artifact[19] != 0
        || u32_at(artifact, 20)? != spec.dimension
        || u32_at(artifact, 24)? != padded_dimension_for(algorithm, spec.dimension)?
        || record_bytes != code_bytes_for(algorithm, spec)? as usize
        || records_offset != PAGE_HEADER_BYTES
        || records_bytes != expected_records
        || take::<32>(artifact, 56)? != digest_bytes(model_digest)?
        || artifact[128..PAGE_HEADER_BYTES]
            .iter()
            .any(|byte| *byte != 0)
    {
        return Err(corrupt("PQ page does not match its model or specification"));
    }
    let end = records_offset
        .checked_add(records_bytes)
        .ok_or_else(|| limit("PQ page length overflows"))?;
    if artifact.len() != end {
        return Err(corrupt("PQ page length is invalid"));
    }
    if header_crc(&artifact[..PAGE_HEADER_BYTES], PAGE_HEADER_CRC_OFFSET)
        != u32_at(artifact, PAGE_HEADER_CRC_OFFSET)?
    {
        return Err(corrupt("PQ page header checksum is invalid"));
    }
    let records = records_offset..end;
    let payload = &artifact[records.clone()];
    if checksum::hash(payload) != u32_at(artifact, PAGE_PAYLOAD_CRC_OFFSET)?
        || blake3::hash(payload).as_bytes() != &artifact[88..120]
    {
        return Err(corrupt("PQ page payload integrity is invalid"));
    }
    let shape = QuantizedVectorPageShape {
        vector_count,
        dimension: spec.dimension,
        padded_dimension: padded_dimension_for(algorithm, spec.dimension)?,
        code_bytes_per_vector: record_bytes as u32,
        artifact_bytes: artifact.len() as u64,
        model_digest: model_digest.clone(),
    }
    .validate(spec, model_digest)?;
    Ok(PageLayout {
        shape,
        algorithm,
        records,
        record_bytes,
    })
}

fn digest_bytes(digest: &Digest) -> Result<[u8; 32]> {
    if digest.algorithm != "blake3" || digest.value.len() != 64 {
        return Err(corrupt("model digest is not canonical BLAKE3"));
    }
    blake3::Hash::from_hex(&digest.value)
        .map(|value| *value.as_bytes())
        .map_err(|_| corrupt("model digest cannot be decoded"))
}

fn header_crc(bytes: &[u8], offset: usize) -> u32 {
    let mut copy = bytes.to_vec();
    copy[offset..offset + 4].fill(0);
    checksum::hash(&copy)
}

fn take<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("quantization artifact header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("quantization artifact field is invalid"))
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
        .map_err(|_| limit("quantization artifact offset exceeds address space"))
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
