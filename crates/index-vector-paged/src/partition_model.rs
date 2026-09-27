//! Canonical provider-neutral envelope for persisted vector partition models.

use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::partitioning::{
    LocalityKey, VectorPartitionModelShape, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::{ArtifactFileEmitter, FormatVersion, VectorMetric};
use cognivium_types::ProviderId;

const MAGIC: &[u8; 8] = b"CGVPMOD1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub const PARTITION_MODEL_FILE_HEADER_BYTES: usize = 256;
const HEADER_CRC_OFFSET: usize = 248;
const MAX_PROVIDER_ID_BYTES: usize = 4_096;
const MAX_IMPLEMENTATION_BYTES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionModelFileSummary {
    pub file_bytes: u64,
    pub artifact_offset: u64,
    pub artifact_bytes: u64,
    pub artifact_digest: [u8; 32],
    pub body_digest: [u8; 32],
    pub file_digest: [u8; 32],
}

#[derive(Debug)]
pub struct PartitionModelFileView<'a> {
    pub identity: VectorPartitionerIdentity,
    pub spec: VectorPartitioningSpec,
    pub shape: VectorPartitionModelShape,
    pub artifact: &'a [u8],
    pub summary: PartitionModelFileSummary,
}

#[derive(Debug)]
pub struct PartitionModelFileEmitter {
    identity: VectorPartitionerIdentity,
    artifact: Arc<Vec<u8>>,
    header: [u8; PARTITION_MODEL_FILE_HEADER_BYTES],
    summary: PartitionModelFileSummary,
    consumed: bool,
}

impl PartitionModelFileEmitter {
    pub fn new(
        identity: VectorPartitionerIdentity,
        spec: VectorPartitioningSpec,
        shape: VectorPartitionModelShape,
        artifact: Arc<Vec<u8>>,
    ) -> Result<Self> {
        let encoded = encode_header(&identity, &spec, &shape, artifact.as_slice())?;
        Ok(Self {
            identity,
            artifact,
            header: encoded.header,
            summary: encoded.summary,
            consumed: false,
        })
    }

    pub fn summary(&self) -> &PartitionModelFileSummary {
        &self.summary
    }
}

impl ArtifactFileEmitter for PartitionModelFileEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.summary.file_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.consumed {
            return Err(contract(
                "partition model file emitter cannot be consumed twice",
            ));
        }
        self.consumed = true;
        output.write_all(&self.header).map_err(stream_io)?;
        output
            .write_all(self.identity.provider_id.as_str().as_bytes())
            .map_err(stream_io)?;
        output
            .write_all(self.identity.implementation.as_bytes())
            .map_err(stream_io)?;
        output
            .write_all(self.artifact.as_slice())
            .map_err(stream_io)
    }
}

pub fn inspect_partition_model_file(bytes: &[u8]) -> Result<PartitionModelFileView<'_>> {
    if bytes.len() < PARTITION_MODEL_FILE_HEADER_BYTES || bytes[..8] != MAGIC[..] {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition model file envelope is unsupported",
        ));
    }
    let header: &[u8; PARTITION_MODEL_FILE_HEADER_BYTES] = bytes
        [..PARTITION_MODEL_FILE_HEADER_BYTES]
        .try_into()
        .expect("header length was checked");
    if u16_at(header, 8)? != MAJOR || u16_at(header, 10)? != MINOR {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "partition model file version is unsupported",
        ));
    }
    let header_bytes = u32_at(header, 12)? as usize;
    let file_bytes = u64_at(header, 16)?;
    let provider_bytes = u32_at(header, 24)? as usize;
    let implementation_bytes = u32_at(header, 28)? as usize;
    let provider_format = FormatVersion {
        major: u16_at(header, 32)?,
        minor: u16_at(header, 34)?,
    };
    let dimension = u32_at(header, 36)?;
    let metric = decode_metric(header[40])?;
    let locality_key_bytes = header[41];
    let training_iterations = u16_at(header, 42)?;
    let partition_count = u32_at(header, 44)?;
    let build_seed = u64_at(header, 48)?;
    let max_training_vectors = u64_at(header, 56)?;
    let training_vector_count = u64_at(header, 64)?;
    let sampled_vector_count = u64_at(header, 72)?;
    let artifact_bytes = u64_at(header, 80)?;
    let artifact_digest = array_at::<32>(header, 88)?;
    let body_digest = array_at::<32>(header, 120)?;
    let stored_crc = u32_at(header, HEADER_CRC_OFFSET)?;
    if header_bytes != PARTITION_MODEL_FILE_HEADER_BYTES
        || file_bytes != bytes.len() as u64
        || provider_bytes == 0
        || provider_bytes > MAX_PROVIDER_ID_BYTES
        || implementation_bytes == 0
        || implementation_bytes > MAX_IMPLEMENTATION_BYTES
        || header[152..HEADER_CRC_OFFSET]
            .iter()
            .chain(header[252..].iter())
            .any(|byte| *byte != 0)
        || stored_crc != header_crc(header)
    {
        return Err(corrupt(
            "partition model file header shape or checksum is invalid",
        ));
    }
    let artifact_offset = PARTITION_MODEL_FILE_HEADER_BYTES
        .checked_add(provider_bytes)
        .and_then(|value| value.checked_add(implementation_bytes))
        .ok_or_else(|| corrupt("partition model body offsets overflow"))?;
    let artifact_end = artifact_offset
        .checked_add(
            usize::try_from(artifact_bytes)
                .map_err(|_| corrupt("partition model artifact exceeds address space"))?,
        )
        .ok_or_else(|| corrupt("partition model artifact end overflows"))?;
    if artifact_end != bytes.len()
        || *blake3::hash(&bytes[PARTITION_MODEL_FILE_HEADER_BYTES..]).as_bytes() != body_digest
    {
        return Err(corrupt("partition model body length or digest is invalid"));
    }
    let provider_end = PARTITION_MODEL_FILE_HEADER_BYTES + provider_bytes;
    let implementation_end = provider_end + implementation_bytes;
    let provider = std::str::from_utf8(&bytes[PARTITION_MODEL_FILE_HEADER_BYTES..provider_end])
        .map_err(|_| corrupt("partition model provider ID is not UTF-8"))?;
    let implementation = std::str::from_utf8(&bytes[provider_end..implementation_end])
        .map_err(|_| corrupt("partition model implementation is not UTF-8"))?;
    let artifact = &bytes[artifact_offset..artifact_end];
    if *blake3::hash(artifact).as_bytes() != artifact_digest {
        return Err(corrupt("partition model artifact digest is invalid"));
    }
    let identity = VectorPartitionerIdentity {
        provider_id: ProviderId::parse(provider)
            .map_err(|_| corrupt("partition model provider ID is invalid"))?,
        format: provider_format,
        implementation: implementation.to_owned(),
    };
    identity
        .validate()
        .map_err(|_| corrupt("partition model provider identity is invalid"))?;
    let spec = VectorPartitioningSpec {
        dimension,
        metric,
        build_seed,
        partition_count,
        max_training_vectors,
        training_iterations,
    }
    .validate()
    .map_err(|_| corrupt("partition model specification is invalid"))?;
    let shape = VectorPartitionModelShape {
        training_vector_count,
        sampled_vector_count,
        dimension,
        partition_count,
        locality_key_bytes,
        artifact_bytes,
        model_digest: Digest::from_blake3_bytes(artifact_digest),
    }
    .validate(&spec)
    .map_err(|_| corrupt("partition model shape is invalid"))?;
    let file_digest = *blake3::hash(bytes).as_bytes();
    Ok(PartitionModelFileView {
        identity,
        spec,
        shape,
        artifact,
        summary: PartitionModelFileSummary {
            file_bytes,
            artifact_offset: artifact_offset as u64,
            artifact_bytes,
            artifact_digest,
            body_digest,
            file_digest,
        },
    })
}

struct EncodedHeader {
    header: [u8; PARTITION_MODEL_FILE_HEADER_BYTES],
    summary: PartitionModelFileSummary,
}

fn encode_header(
    identity: &VectorPartitionerIdentity,
    spec: &VectorPartitioningSpec,
    shape: &VectorPartitionModelShape,
    artifact: &[u8],
) -> Result<EncodedHeader> {
    identity.validate()?;
    let spec = spec.clone().validate()?;
    let shape = shape.clone().validate(&spec)?;
    let provider = identity.provider_id.as_str().as_bytes();
    let implementation = identity.implementation.as_bytes();
    if provider.len() > MAX_PROVIDER_ID_BYTES
        || implementation.len() > MAX_IMPLEMENTATION_BYTES
        || shape.artifact_bytes != artifact.len() as u64
    {
        return Err(contract(
            "partition model identity or artifact length is invalid",
        ));
    }
    let artifact_digest = *blake3::hash(artifact).as_bytes();
    if shape.model_digest != Digest::from_blake3_bytes(artifact_digest) {
        return Err(contract(
            "partition model artifact disagrees with its declared digest",
        ));
    }
    let body_bytes = provider
        .len()
        .checked_add(implementation.len())
        .and_then(|value| value.checked_add(artifact.len()))
        .ok_or_else(|| limit("partition model body length overflows"))?;
    let file_bytes = PARTITION_MODEL_FILE_HEADER_BYTES
        .checked_add(body_bytes)
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| limit("partition model file length overflows"))?;
    let mut body_hasher = blake3::Hasher::new();
    body_hasher.update(provider);
    body_hasher.update(implementation);
    body_hasher.update(artifact);
    let body_digest = *body_hasher.finalize().as_bytes();
    let mut header = [0_u8; PARTITION_MODEL_FILE_HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u32(&mut header, 12, PARTITION_MODEL_FILE_HEADER_BYTES as u32);
    put_u64(&mut header, 16, file_bytes);
    put_u32(
        &mut header,
        24,
        u32::try_from(provider.len()).map_err(|_| limit("provider ID exceeds u32"))?,
    );
    put_u32(
        &mut header,
        28,
        u32::try_from(implementation.len()).map_err(|_| limit("implementation exceeds u32"))?,
    );
    put_u16(&mut header, 32, identity.format.major);
    put_u16(&mut header, 34, identity.format.minor);
    put_u32(&mut header, 36, spec.dimension);
    header[40] = encode_metric(spec.metric)?;
    header[41] = LocalityKey::BYTES as u8;
    put_u16(&mut header, 42, spec.training_iterations);
    put_u32(&mut header, 44, spec.partition_count);
    put_u64(&mut header, 48, spec.build_seed);
    put_u64(&mut header, 56, spec.max_training_vectors);
    put_u64(&mut header, 64, shape.training_vector_count);
    put_u64(&mut header, 72, shape.sampled_vector_count);
    put_u64(&mut header, 80, shape.artifact_bytes);
    header[88..120].copy_from_slice(&artifact_digest);
    header[120..152].copy_from_slice(&body_digest);
    let crc = header_crc(&header);
    put_u32(&mut header, HEADER_CRC_OFFSET, crc);
    let mut file_hasher = blake3::Hasher::new();
    file_hasher.update(&header);
    file_hasher.update(provider);
    file_hasher.update(implementation);
    file_hasher.update(artifact);
    Ok(EncodedHeader {
        header,
        summary: PartitionModelFileSummary {
            file_bytes,
            artifact_offset: (PARTITION_MODEL_FILE_HEADER_BYTES
                + provider.len()
                + implementation.len()) as u64,
            artifact_bytes: shape.artifact_bytes,
            artifact_digest,
            body_digest,
            file_digest: *file_hasher.finalize().as_bytes(),
        },
    })
}

fn encode_metric(metric: VectorMetric) -> Result<u8> {
    match metric {
        VectorMetric::L2 => Ok(1),
        VectorMetric::Cosine => Ok(2),
        _ => Err(contract(
            "partition model metric is not supported by the envelope",
        )),
    }
}

fn decode_metric(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::Cosine),
        _ => Err(corrupt("partition model metric code is invalid")),
    }
}

fn header_crc(header: &[u8; PARTITION_MODEL_FILE_HEADER_BYTES]) -> u32 {
    let mut copy = *header;
    copy[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    checksum::hash(&copy)
}

fn array_at<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset + N)
        .ok_or_else(|| corrupt("partition model header is truncated"))?
        .try_into()
        .map_err(|_| corrupt("partition model header field is invalid"))
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(array_at(bytes, offset)?))
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(array_at(bytes, offset)?))
}

fn u64_at(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(array_at(bytes, offset)?))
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

fn stream_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_STREAM_IO", error.to_string())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_MODEL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_MODEL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_PARTITION_MODEL_LIMIT", message)
}

#[cfg(test)]
mod tests;
