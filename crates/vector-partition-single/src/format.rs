use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::{VectorPartitionModelShape, VectorPartitioningSpec};

const MAGIC: &[u8; 8] = b"CGVPSG01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub(crate) const ARTIFACT_BYTES: usize = 128;
const BINDING_DIGEST_OFFSET: usize = 64;
const HEADER_CRC_OFFSET: usize = 96;

pub(crate) fn encode(spec: &VectorPartitioningSpec, training_count: u64) -> Result<Vec<u8>> {
    validate_spec(spec)?;
    let mut output = vec![0_u8; ARTIFACT_BYTES];
    output[..8].copy_from_slice(MAGIC);
    put_u16(&mut output, 8, MAJOR);
    put_u16(&mut output, 10, MINOR);
    put_u32(&mut output, 12, ARTIFACT_BYTES as u32);
    put_u32(&mut output, 16, spec.dimension);
    output[20] = metric_tag(spec.metric);
    output[21] = 16;
    put_u16(&mut output, 22, spec.training_iterations);
    put_u32(&mut output, 24, spec.partition_count);
    put_u64(&mut output, 32, spec.curvature_bits);
    put_u64(&mut output, 40, spec.build_seed);
    put_u64(&mut output, 48, spec.max_training_vectors);
    put_u64(&mut output, 56, training_count);
    let binding = blake3::hash(&output[..BINDING_DIGEST_OFFSET]);
    output[BINDING_DIGEST_OFFSET..BINDING_DIGEST_OFFSET + 32].copy_from_slice(binding.as_bytes());
    let crc = header_crc(&output);
    put_u32(&mut output, HEADER_CRC_OFFSET, crc);
    Ok(output)
}

pub(crate) fn inspect(
    spec: &VectorPartitioningSpec,
    artifact: &[u8],
) -> Result<VectorPartitionModelShape> {
    validate_spec(spec)?;
    if artifact.len() != ARTIFACT_BYTES
        || artifact[..8] != MAGIC[..]
        || u16_at(artifact, 8)? != MAJOR
        || u16_at(artifact, 10)? != MINOR
        || u32_at(artifact, 12)? != ARTIFACT_BYTES as u32
        || u32_at(artifact, 16)? != spec.dimension
        || decode_metric(artifact[20])? != spec.metric
        || artifact[21] != 16
        || u16_at(artifact, 22)? != spec.training_iterations
        || u32_at(artifact, 24)? != spec.partition_count
        || artifact[28..32] != [0; 4]
        || u64_at(artifact, 32)? != spec.curvature_bits
        || u64_at(artifact, 40)? != spec.build_seed
        || u64_at(artifact, 48)? != spec.max_training_vectors
        || artifact[100..].iter().any(|byte| *byte != 0)
        || u32_at(artifact, HEADER_CRC_OFFSET)? != header_crc(artifact)
        || artifact[BINDING_DIGEST_OFFSET..BINDING_DIGEST_OFFSET + 32]
            != blake3::hash(&artifact[..BINDING_DIGEST_OFFSET]).as_bytes()[..]
    {
        return Err(corrupt(
            "single-partition artifact does not match its specification",
        ));
    }
    VectorPartitionModelShape {
        training_vector_count: u64_at(artifact, 56)?,
        sampled_vector_count: 0,
        dimension: spec.dimension,
        partition_count: 1,
        locality_key_bytes: 16,
        artifact_bytes: ARTIFACT_BYTES as u64,
        model_digest: Digest::blake3(artifact),
    }
    .validate(spec)
}

fn validate_spec(spec: &VectorPartitioningSpec) -> Result<()> {
    spec.clone().validate()?;
    if spec.partition_count != 1 {
        return Err(contract(
            "single-partition provider requires partition_count equal to one",
        ));
    }
    Ok(())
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
        _ => Err(corrupt("single-partition metric tag is invalid")),
    }
}

fn header_crc(bytes: &[u8]) -> u32 {
    let mut copy = bytes.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    checksum::hash(&copy)
}

fn take<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("single-partition artifact header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("single-partition artifact field is invalid"))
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

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_SINGLE_PARTITION_MODEL_CORRUPT", message)
}
