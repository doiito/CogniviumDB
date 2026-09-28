//! Canonical provider-neutral envelope for persisted vector partition models.

use std::io::Write;
use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add};
use cognivium_index_api::partitioning::{
    LocalityKey, VectorPartitionModelShape, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactWorkspacePlan, FormatVersion, VectorMetric,
};
use cognivium_types::ProviderId;

const MAGIC: &[u8; 8] = b"CGVPMOD1";
const MAJOR: u16 = 1;
const MINOR: u16 = 0;
pub const PARTITION_MODEL_FILE_HEADER_BYTES: usize = 256;
pub const PARTITION_MODEL_FILE_NAME: &str = "vector.partition-model.bin";
const HEADER_CRC_OFFSET: usize = 248;
const MAX_PROVIDER_ID_BYTES: usize = 4_096;
const MAX_IMPLEMENTATION_BYTES: usize = 256;
const VERIFY_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionModelFileSummary {
    pub file_bytes: u64,
    pub artifact_offset: u64,
    pub artifact_bytes: u64,
    pub artifact_digest: [u8; 32],
    pub body_digest: [u8; 32],
    pub file_digest: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionModelFilePlan {
    pub identity: VectorPartitionerIdentity,
    pub spec: VectorPartitioningSpec,
    pub shape: VectorPartitionModelShape,
    pub summary: PartitionModelFileSummary,
    pub memory: IndexMemoryEstimate,
}

impl PartitionModelFilePlan {
    pub fn new(
        identity: VectorPartitionerIdentity,
        spec: VectorPartitioningSpec,
        shape: VectorPartitionModelShape,
        summary: PartitionModelFileSummary,
    ) -> Result<Self> {
        validate_expected_summary(&identity, &spec, &shape, &summary)?;
        let retained = summary.artifact_bytes;
        let memory =
            IndexMemoryEstimate::new(checked_add(retained, VERIFY_BUFFER_BYTES as u64)?, retained)?;
        Ok(Self {
            identity,
            spec,
            shape,
            summary,
            memory,
        })
    }

    pub fn validate(&self) -> Result<()> {
        let rebuilt = Self::new(
            self.identity.clone(),
            self.spec.clone(),
            self.shape.clone(),
            self.summary.clone(),
        )?;
        if *self != rebuilt {
            return Err(contract("partition model file plan is not canonical"));
        }
        Ok(())
    }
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
    spec: VectorPartitioningSpec,
    shape: VectorPartitionModelShape,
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
            spec,
            shape,
            artifact,
            header: encoded.header,
            summary: encoded.summary,
            consumed: false,
        })
    }

    pub fn summary(&self) -> &PartitionModelFileSummary {
        &self.summary
    }

    pub fn identity(&self) -> &VectorPartitionerIdentity {
        &self.identity
    }

    pub fn spec(&self) -> &VectorPartitioningSpec {
        &self.spec
    }

    pub fn shape(&self) -> &VectorPartitionModelShape {
        &self.shape
    }

    pub fn plan(&self) -> Result<PartitionModelFilePlan> {
        PartitionModelFilePlan::new(
            self.identity.clone(),
            self.spec.clone(),
            self.shape.clone(),
            self.summary.clone(),
        )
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionModelFinalReceipt {
    pub file: ArtifactFile,
    pub summary: PartitionModelFileSummary,
    pub checked_bytes: u64,
}

pub fn partition_model_workspace_plan(
    summary: &PartitionModelFileSummary,
) -> Result<ArtifactWorkspacePlan> {
    if summary.file_bytes == 0 {
        return Err(contract("partition model workspace file is empty"));
    }
    ArtifactWorkspacePlan {
        maximum_scratch_bytes: 0,
        maximum_workspace_bytes: summary.file_bytes,
        maximum_scratch_entries: 0,
        maximum_final_bytes: summary.file_bytes,
        final_file_count: 1,
    }
    .validate()
}

pub fn write_partition_model_final(
    workspace: &mut dyn ArtifactBuildWorkspace,
    name: &str,
    emitter: &mut PartitionModelFileEmitter,
) -> Result<PartitionModelFinalReceipt> {
    if name.is_empty() || name.len() > 255 || name.contains('/') || name.contains('\\') {
        return Err(contract("partition model final file name is invalid"));
    }
    partition_model_workspace_plan(emitter.summary())?;
    let file = workspace.write_final(name, emitter)?;
    let expected_file = ArtifactFile {
        bytes: emitter.summary.file_bytes,
        digest: Digest::from_blake3_bytes(emitter.summary.file_digest),
    };
    if file != expected_file {
        return Err(corrupt(
            "partition model final metadata disagrees with its canonical bytes",
        ));
    }
    let reopened = workspace.open_final(name)?;
    if reopened.metadata != file || reopened.source.len() != file.bytes {
        return Err(corrupt(
            "partition model reopened final metadata changed after write",
        ));
    }
    let summary = verify_partition_model_source(
        reopened.source.as_ref(),
        &emitter.identity,
        &emitter.spec,
        &emitter.shape,
        &emitter.summary,
    )?;
    Ok(PartitionModelFinalReceipt {
        file,
        summary,
        checked_bytes: expected_file.bytes,
    })
}

pub fn verify_partition_model_source(
    source: &dyn ArtifactByteSource,
    identity: &VectorPartitionerIdentity,
    spec: &VectorPartitioningSpec,
    shape: &VectorPartitionModelShape,
    expected: &PartitionModelFileSummary,
) -> Result<PartitionModelFileSummary> {
    validate_expected_summary(identity, spec, shape, expected)?;
    if source.len() != expected.file_bytes {
        return Err(corrupt("partition model source length changed"));
    }
    let mut header = [0_u8; PARTITION_MODEL_FILE_HEADER_BYTES];
    source.read_exact_at(0, &mut header).map_err(source_io)?;
    let expected_header = build_header(
        identity,
        spec,
        shape,
        expected.file_bytes,
        expected.artifact_digest,
        expected.body_digest,
    )?;
    if header != expected_header {
        return Err(corrupt(
            "partition model source header disagrees with its frozen declaration",
        ));
    }
    let identity_bytes = identity
        .provider_id
        .as_str()
        .len()
        .checked_add(identity.implementation.len())
        .ok_or_else(|| limit("partition model identity bytes overflow"))?;
    let mut declared_identity = Vec::new();
    declared_identity
        .try_reserve_exact(identity_bytes)
        .map_err(|_| limit("partition model identity allocation failed"))?;
    declared_identity.extend_from_slice(identity.provider_id.as_str().as_bytes());
    declared_identity.extend_from_slice(identity.implementation.as_bytes());
    let mut read_identity = vec![0_u8; identity_bytes];
    source
        .read_exact_at(PARTITION_MODEL_FILE_HEADER_BYTES as u64, &mut read_identity)
        .map_err(source_io)?;
    if read_identity != declared_identity {
        return Err(corrupt(
            "partition model source provider identity bytes changed",
        ));
    }
    let mut body_hasher = blake3::Hasher::new();
    body_hasher.update(&read_identity);
    let mut file_hasher = blake3::Hasher::new();
    file_hasher.update(&header);
    file_hasher.update(&read_identity);
    let mut artifact_hasher = blake3::Hasher::new();
    let mut offset = expected.artifact_offset;
    let mut buffer = vec![0_u8; VERIFY_BUFFER_BYTES];
    while offset < expected.file_bytes {
        let count = usize::try_from(
            expected
                .file_bytes
                .checked_sub(offset)
                .ok_or_else(|| corrupt("partition model verify offset exceeds EOF"))?
                .min(VERIFY_BUFFER_BYTES as u64),
        )
        .map_err(|_| limit("partition model verify read exceeds address space"))?;
        source
            .read_exact_at(offset, &mut buffer[..count])
            .map_err(source_io)?;
        artifact_hasher.update(&buffer[..count]);
        body_hasher.update(&buffer[..count]);
        file_hasher.update(&buffer[..count]);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| limit("partition model verify offset overflows"))?;
    }
    if *artifact_hasher.finalize().as_bytes() != expected.artifact_digest
        || *body_hasher.finalize().as_bytes() != expected.body_digest
        || *file_hasher.finalize().as_bytes() != expected.file_digest
    {
        return Err(corrupt(
            "partition model source digest changed after publication",
        ));
    }
    Ok(expected.clone())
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
    let curvature_bits = u64_at(header, 152)?;
    let stored_crc = u32_at(header, HEADER_CRC_OFFSET)?;
    if header_bytes != PARTITION_MODEL_FILE_HEADER_BYTES
        || file_bytes != bytes.len() as u64
        || provider_bytes == 0
        || provider_bytes > MAX_PROVIDER_ID_BYTES
        || implementation_bytes == 0
        || implementation_bytes > MAX_IMPLEMENTATION_BYTES
        || header[160..HEADER_CRC_OFFSET]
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
        curvature_bits,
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
    let header = build_header(
        identity,
        &spec,
        &shape,
        file_bytes,
        artifact_digest,
        body_digest,
    )?;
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

fn validate_expected_summary(
    identity: &VectorPartitionerIdentity,
    spec: &VectorPartitioningSpec,
    shape: &VectorPartitionModelShape,
    summary: &PartitionModelFileSummary,
) -> Result<()> {
    identity.validate()?;
    let spec = spec.clone().validate()?;
    let shape = shape.clone().validate(&spec)?;
    let identity_bytes = identity
        .provider_id
        .as_str()
        .len()
        .checked_add(identity.implementation.len())
        .ok_or_else(|| limit("partition model identity bytes overflow"))?;
    let artifact_offset = PARTITION_MODEL_FILE_HEADER_BYTES
        .checked_add(identity_bytes)
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| limit("partition model artifact offset overflows"))?;
    let file_bytes = artifact_offset
        .checked_add(shape.artifact_bytes)
        .ok_or_else(|| limit("partition model file bytes overflow"))?;
    if identity.provider_id.as_str().len() > MAX_PROVIDER_ID_BYTES
        || identity.implementation.len() > MAX_IMPLEMENTATION_BYTES
        || summary.artifact_offset != artifact_offset
        || summary.artifact_bytes != shape.artifact_bytes
        || summary.file_bytes != file_bytes
        || shape.model_digest != Digest::from_blake3_bytes(summary.artifact_digest)
    {
        return Err(contract(
            "partition model verification summary is inconsistent",
        ));
    }
    Ok(())
}

fn build_header(
    identity: &VectorPartitionerIdentity,
    spec: &VectorPartitioningSpec,
    shape: &VectorPartitionModelShape,
    file_bytes: u64,
    artifact_digest: [u8; 32],
    body_digest: [u8; 32],
) -> Result<[u8; PARTITION_MODEL_FILE_HEADER_BYTES]> {
    identity.validate()?;
    let spec = spec.clone().validate()?;
    let shape = shape.clone().validate(&spec)?;
    let provider_bytes = identity.provider_id.as_str().len();
    let implementation_bytes = identity.implementation.len();
    if provider_bytes == 0
        || provider_bytes > MAX_PROVIDER_ID_BYTES
        || implementation_bytes == 0
        || implementation_bytes > MAX_IMPLEMENTATION_BYTES
        || shape.model_digest != Digest::from_blake3_bytes(artifact_digest)
    {
        return Err(contract("partition model header declaration is invalid"));
    }
    let mut header = [0_u8; PARTITION_MODEL_FILE_HEADER_BYTES];
    header[..8].copy_from_slice(MAGIC);
    put_u16(&mut header, 8, MAJOR);
    put_u16(&mut header, 10, MINOR);
    put_u32(&mut header, 12, PARTITION_MODEL_FILE_HEADER_BYTES as u32);
    put_u64(&mut header, 16, file_bytes);
    put_u32(
        &mut header,
        24,
        u32::try_from(provider_bytes).map_err(|_| limit("provider ID exceeds u32"))?,
    );
    put_u32(
        &mut header,
        28,
        u32::try_from(implementation_bytes).map_err(|_| limit("implementation exceeds u32"))?,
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
    put_u64(&mut header, 152, spec.curvature_bits);
    let crc = header_crc(&header);
    put_u32(&mut header, HEADER_CRC_OFFSET, crc);
    Ok(header)
}

fn encode_metric(metric: VectorMetric) -> Result<u8> {
    match metric {
        VectorMetric::L2 => Ok(1),
        VectorMetric::Cosine => Ok(2),
        VectorMetric::L2Squared => Ok(3),
        VectorMetric::InnerProduct => Ok(4),
        VectorMetric::Poincare => Ok(5),
        VectorMetric::Lorentz => Ok(6),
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

fn source_io(error: std::io::Error) -> StableError {
    StableError::new("ARTIFACT_SOURCE_IO", error.to_string())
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
