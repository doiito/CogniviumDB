use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::{VectorPartitionModelShape, VectorPartitioningSpec};

const MAGIC: &[u8; 8] = b"CGVPCM01";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
const HEADER_BYTES: usize = 128;
const HEADER_CRC_OFFSET: usize = 76;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Header {
    pub(crate) training_vector_count: u64,
    pub(crate) sampled_vector_count: u64,
    pub(crate) payload_bytes: usize,
}

pub(crate) fn encode(
    spec: &VectorPartitioningSpec,
    training_vector_count: u64,
    sampled_vector_count: u64,
    centroids: &[f32],
) -> Result<Vec<u8>> {
    let expected = centroid_elements(spec)?;
    if centroids.len() != expected || centroids.iter().any(|value| !value.is_finite()) {
        return Err(corrupt("centroid payload shape or value is invalid"));
    }
    let payload_bytes = expected
        .checked_mul(4)
        .ok_or_else(|| limit("centroid payload bytes overflow"))?;
    let total = HEADER_BYTES
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("centroid artifact bytes overflow"))?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(total)
        .map_err(|_| limit("centroid artifact allocation failed"))?;
    output.extend_from_slice(MAGIC);
    put_u16(&mut output, MAJOR);
    put_u16(&mut output, MINOR);
    put_u32(&mut output, HEADER_BYTES as u32);
    put_u32(&mut output, spec.dimension);
    put_u16(&mut output, metric_tag(spec.metric)?);
    put_u16(&mut output, spec.training_iterations);
    put_u32(&mut output, spec.partition_count);
    put_u32(&mut output, 16);
    put_u64(&mut output, training_vector_count);
    put_u64(&mut output, sampled_vector_count);
    put_u64(&mut output, spec.max_training_vectors);
    put_u64(&mut output, spec.build_seed);
    put_u64(&mut output, payload_bytes as u64);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    output.resize(HEADER_BYTES, 0);
    for value in centroids {
        output.extend_from_slice(&value.to_bits().to_le_bytes());
    }
    let payload_crc = checksum::hash(&output[HEADER_BYTES..]);
    output[72..76].copy_from_slice(&payload_crc.to_le_bytes());
    output[80..88].copy_from_slice(&spec.curvature_bits.to_le_bytes());
    let header_crc = header_crc(&output[..HEADER_BYTES]);
    output[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].copy_from_slice(&header_crc.to_le_bytes());
    Ok(output)
}

pub(crate) fn inspect(
    spec: &VectorPartitioningSpec,
    artifact: &[u8],
) -> Result<(Header, VectorPartitionModelShape)> {
    spec.clone().validate()?;
    if artifact.len() < HEADER_BYTES || artifact[..8] != MAGIC[..] {
        return Err(corrupt("centroid artifact header is missing or invalid"));
    }
    let mut reader = Reader::new(&artifact[8..HEADER_BYTES]);
    if reader.u16()? != MAJOR || reader.u16()? != MINOR {
        return Err(StableError::new(
            "VECTOR_PARTITION_MODEL_INCOMPATIBLE",
            "centroid artifact version is unsupported",
        ));
    }
    let header_bytes = reader.u32()? as usize;
    let dimension = reader.u32()?;
    let metric = decode_metric(reader.u16()?)?;
    let iterations = reader.u16()?;
    let partition_count = reader.u32()?;
    let locality_key_bytes = reader.u32()?;
    let training_vector_count = reader.u64()?;
    let sampled_vector_count = reader.u64()?;
    let max_training_vectors = reader.u64()?;
    let build_seed = reader.u64()?;
    let payload_bytes = usize::try_from(reader.u64()?)
        .map_err(|_| limit("centroid payload exceeds address space"))?;
    let payload_crc = reader.u32()?;
    let stored_header_crc = reader.u32()?;
    let curvature_bits = reader.u64()?;
    if reader.remaining().iter().any(|byte| *byte != 0) {
        return Err(corrupt("centroid artifact reserved bytes are nonzero"));
    }
    let expected_payload = centroid_elements(spec)?
        .checked_mul(4)
        .ok_or_else(|| limit("centroid payload bytes overflow"))?;
    if header_bytes != HEADER_BYTES
        || dimension != spec.dimension
        || metric != spec.metric
        || iterations != spec.training_iterations
        || partition_count != spec.partition_count
        || locality_key_bytes != 16
        || max_training_vectors != spec.max_training_vectors
        || build_seed != spec.build_seed
        || curvature_bits != spec.curvature_bits
        || sampled_vector_count > training_vector_count
        || sampled_vector_count > spec.max_training_vectors
        || payload_bytes != expected_payload
        || artifact.len() != HEADER_BYTES + payload_bytes
    {
        return Err(corrupt(
            "centroid artifact does not match its specification",
        ));
    }
    if stored_header_crc != header_crc(&artifact[..HEADER_BYTES]) {
        return Err(corrupt("centroid artifact header checksum is invalid"));
    }
    if checksum::hash(&artifact[HEADER_BYTES..]) != payload_crc {
        return Err(corrupt("centroid artifact payload checksum is invalid"));
    }
    for chunk in artifact[HEADER_BYTES..].as_chunks::<4>().0 {
        let value = f32::from_bits(u32::from_le_bytes(*chunk));
        if !value.is_finite() {
            return Err(corrupt("centroid artifact contains a non-finite value"));
        }
    }
    let shape = VectorPartitionModelShape {
        training_vector_count,
        sampled_vector_count,
        dimension,
        partition_count,
        locality_key_bytes: 16,
        artifact_bytes: artifact.len() as u64,
        model_digest: Digest::blake3(artifact),
    }
    .validate(spec)?;
    Ok((
        Header {
            training_vector_count,
            sampled_vector_count,
            payload_bytes,
        },
        shape,
    ))
}

pub(crate) fn decode_centroids(artifact: &[u8], payload_bytes: usize) -> Result<Vec<f32>> {
    let payload = artifact
        .get(HEADER_BYTES..HEADER_BYTES + payload_bytes)
        .ok_or_else(|| corrupt("centroid payload is truncated"))?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(payload.len() / 4)
        .map_err(|_| limit("centroid resident allocation failed"))?;
    for chunk in payload.as_chunks::<4>().0 {
        values.push(f32::from_bits(u32::from_le_bytes(*chunk)));
    }
    Ok(values)
}

pub(crate) fn artifact_bytes(spec: &VectorPartitioningSpec) -> Result<u64> {
    u64::try_from(HEADER_BYTES)
        .ok()
        .and_then(|header| {
            u64::from(spec.partition_count)
                .checked_mul(u64::from(spec.dimension))?
                .checked_mul(4)?
                .checked_add(header)
        })
        .ok_or_else(|| limit("centroid artifact size overflows"))
}

fn centroid_elements(spec: &VectorPartitioningSpec) -> Result<usize> {
    usize::try_from(spec.partition_count)
        .ok()
        .and_then(|count| count.checked_mul(spec.dimension as usize))
        .ok_or_else(|| limit("centroid element count overflows"))
}

fn metric_tag(metric: VectorMetric) -> Result<u16> {
    match metric {
        VectorMetric::L2 => Ok(1),
        VectorMetric::Cosine => Ok(2),
        _ => Err(corrupt("centroid metric is unsupported")),
    }
}

fn decode_metric(value: u16) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::Cosine),
        _ => Err(corrupt("centroid metric tag is invalid")),
    }
}

fn header_crc(header: &[u8]) -> u32 {
    let mut copy = header.to_vec();
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    checksum::hash(&copy)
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

struct Reader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let end = self
            .offset
            .checked_add(N)
            .ok_or_else(|| corrupt("centroid header offset overflows"))?;
        let value = self
            .bytes
            .get(self.offset..end)
            .ok_or_else(|| corrupt("centroid header is truncated"))?;
        self.offset = end;
        Ok(value.try_into().unwrap())
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn remaining(&self) -> &[u8] {
        &self.bytes[self.offset..]
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MODEL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MEMORY_LIMIT", message)
}
