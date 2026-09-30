use std::ops::Range;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::quantization::{
    QuantizedArtifactShape, VectorQuantizationSpec, VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizer;
use cognivium_index_api::{FormatVersion, VectorMetric};

pub(crate) const HEADER_BYTES: usize = 256;
const MAGIC: [u8; 8] = *b"CVWHOLE1";
const FORMAT: FormatVersion = FormatVersion { major: 1, minor: 0 };
const BODY_CRC_OFFSET: usize = 232;
const HEADER_CRC_OFFSET: usize = 236;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Layout {
    pub(crate) shape: QuantizedArtifactShape,
    pub(crate) model: Range<usize>,
    pub(crate) codes: Range<usize>,
    pub(crate) model_digest: Digest,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Encoding<'a> {
    pub(crate) vector_count: u64,
    pub(crate) padded_dimension: u32,
    pub(crate) code_bytes_per_vector: u32,
    pub(crate) model: &'a [u8],
    pub(crate) codes: &'a [u8],
}

pub(crate) fn encode(
    identity: &VectorQuantizerIdentity,
    segmented: &dyn SegmentedVectorQuantizer,
    spec: VectorQuantizationSpec,
    encoding: Encoding<'_>,
) -> Result<Vec<u8>> {
    validate_identities(identity, segmented, spec)?;
    let code_bytes = encoding
        .vector_count
        .checked_mul(u64::from(encoding.code_bytes_per_vector))
        .ok_or_else(memory_limit)?;
    if code_bytes != encoding.codes.len() as u64 || encoding.code_bytes_per_vector == 0 {
        return Err(contract("whole quantizer code section shape is invalid"));
    }
    let model_shape = segmented.inspect_model(spec, encoding.model)?;
    let model_digest = digest_bytes(encoding.model);
    if model_shape.training_vector_count != encoding.vector_count
        || model_shape.padded_dimension != encoding.padded_dimension
        || model_shape.artifact_bytes != encoding.model.len() as u64
        || model_shape.model_digest != digest_public(model_digest)
    {
        return Err(contract(
            "whole quantizer nested model shape or digest is inconsistent",
        ));
    }
    if encoding.code_bytes_per_vector > segmented.fixed_width_code_bytes_bound(spec)? {
        return Err(contract(
            "whole quantizer code width exceeds provider bound",
        ));
    }
    let body_bytes = encoding
        .model
        .len()
        .checked_add(encoding.codes.len())
        .ok_or_else(memory_limit)?;
    let artifact_bytes = HEADER_BYTES
        .checked_add(body_bytes)
        .ok_or_else(memory_limit)?;
    let mut artifact = Vec::new();
    artifact
        .try_reserve_exact(artifact_bytes)
        .map_err(|_| memory_limit())?;
    artifact.resize(artifact_bytes, 0);
    artifact[..8].copy_from_slice(&MAGIC);
    put_u16(&mut artifact, 8, FORMAT.major);
    put_u16(&mut artifact, 10, FORMAT.minor);
    put_u32(&mut artifact, 12, HEADER_BYTES as u32);
    artifact[16..48].copy_from_slice(&identity_digest(identity));
    artifact[48..80].copy_from_slice(&identity_digest(segmented.identity()));
    artifact[80..112].copy_from_slice(&spec_digest(spec));
    artifact[112..144].copy_from_slice(&model_digest);
    put_u32(&mut artifact, 176, spec.dimension);
    put_u32(&mut artifact, 180, encoding.padded_dimension);
    put_u32(&mut artifact, 184, encoding.code_bytes_per_vector);
    artifact[188] = metric_tag(spec.metric);
    put_u64(&mut artifact, 192, spec.curvature_bits);
    put_u64(&mut artifact, 200, spec.build_seed);
    put_u64(&mut artifact, 208, encoding.vector_count);
    put_u64(&mut artifact, 216, encoding.model.len() as u64);
    put_u64(&mut artifact, 224, encoding.codes.len() as u64);
    let model_start = HEADER_BYTES;
    let model_end = model_start + encoding.model.len();
    artifact[model_start..model_end].copy_from_slice(encoding.model);
    artifact[model_end..].copy_from_slice(encoding.codes);
    let body_digest = digest_bytes(&artifact[HEADER_BYTES..]);
    artifact[144..176].copy_from_slice(&body_digest);
    let body_crc = crc32fast::hash(&artifact[HEADER_BYTES..]);
    put_u32(&mut artifact, BODY_CRC_OFFSET, body_crc);
    let header_crc = header_crc(&artifact)?;
    put_u32(&mut artifact, HEADER_CRC_OFFSET, header_crc);
    inspect(identity, segmented, spec, &artifact)?;
    Ok(artifact)
}

pub(crate) fn inspect(
    identity: &VectorQuantizerIdentity,
    segmented: &dyn SegmentedVectorQuantizer,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<Layout> {
    validate_identities(identity, segmented, spec)?;
    let header = artifact
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("whole quantizer header is truncated"))?;
    if header[..8] != MAGIC
        || read_u16(header, 8)? != FORMAT.major
        || read_u16(header, 10)? != FORMAT.minor
        || read_u32(header, 12)? != HEADER_BYTES as u32
    {
        return Err(corrupt("whole quantizer magic or format is invalid"));
    }
    if header[189..192].iter().any(|value| *value != 0)
        || header[240..HEADER_BYTES].iter().any(|value| *value != 0)
    {
        return Err(corrupt("whole quantizer reserved bytes are nonzero"));
    }
    if header[16..48] != identity_digest(identity)
        || header[48..80] != identity_digest(segmented.identity())
        || header[80..112] != spec_digest(spec)
    {
        return Err(corrupt(
            "whole quantizer identity or spec digest is invalid",
        ));
    }
    if read_u32(header, HEADER_CRC_OFFSET)? != header_crc(header)? {
        return Err(corrupt("whole quantizer header CRC is invalid"));
    }
    let dimension = read_u32(header, 176)?;
    let padded_dimension = read_u32(header, 180)?;
    let code_bytes_per_vector = read_u32(header, 184)?;
    let metric = metric_from_tag(header[188])?;
    let curvature_bits = read_u64(header, 192)?;
    let build_seed = read_u64(header, 200)?;
    let vector_count = read_u64(header, 208)?;
    if dimension != spec.dimension
        || padded_dimension < dimension
        || code_bytes_per_vector == 0
        || metric != spec.metric
        || curvature_bits != spec.curvature_bits
        || build_seed != spec.build_seed
        || code_bytes_per_vector > segmented.fixed_width_code_bytes_bound(spec)?
    {
        return Err(corrupt("whole quantizer shape or spec fields are invalid"));
    }
    let model_bytes = read_u64(header, 216)?;
    let codes_bytes = read_u64(header, 224)?;
    let expected_codes = vector_count
        .checked_mul(u64::from(code_bytes_per_vector))
        .ok_or_else(|| corrupt("whole quantizer code length overflows"))?;
    if codes_bytes != expected_codes {
        return Err(corrupt("whole quantizer code section length is invalid"));
    }
    let expected = (HEADER_BYTES as u64)
        .checked_add(model_bytes)
        .and_then(|value| value.checked_add(codes_bytes))
        .ok_or_else(|| corrupt("whole quantizer artifact length overflows"))?;
    if expected != artifact.len() as u64 {
        return Err(corrupt("whole quantizer artifact length is not exact"));
    }
    if read_u32(header, BODY_CRC_OFFSET)? != crc32fast::hash(&artifact[HEADER_BYTES..])
        || header[144..176] != digest_bytes(&artifact[HEADER_BYTES..])
    {
        return Err(corrupt("whole quantizer body integrity is invalid"));
    }
    let model_end_u64 = (HEADER_BYTES as u64)
        .checked_add(model_bytes)
        .ok_or_else(|| corrupt("whole quantizer model end overflows"))?;
    let model_end = usize::try_from(model_end_u64)
        .map_err(|_| corrupt("whole quantizer model exceeds address space"))?;
    let model = HEADER_BYTES..model_end;
    let codes = model_end..artifact.len();
    let stored_model_digest: [u8; 32] = header[112..144]
        .try_into()
        .map_err(|_| corrupt("whole quantizer model digest is truncated"))?;
    if stored_model_digest != digest_bytes(&artifact[model.clone()]) {
        return Err(corrupt("whole quantizer model digest is invalid"));
    }
    let nested = segmented.inspect_model(spec, &artifact[model.clone()])?;
    if nested.training_vector_count != vector_count
        || nested.dimension != dimension
        || nested.padded_dimension != padded_dimension
        || nested.artifact_bytes != model_bytes
        || nested.model_digest != digest_public(stored_model_digest)
    {
        return Err(corrupt(
            "whole quantizer nested model does not match header",
        ));
    }
    let shape = QuantizedArtifactShape {
        vector_count,
        dimension,
        padded_dimension,
        code_bytes_per_vector,
        artifact_bytes: expected,
    }
    .validate(spec)?;
    Ok(Layout {
        shape,
        model,
        codes,
        model_digest: digest_public(stored_model_digest),
    })
}

pub(crate) fn validate_identities(
    identity: &VectorQuantizerIdentity,
    segmented: &dyn SegmentedVectorQuantizer,
    spec: VectorQuantizationSpec,
) -> Result<()> {
    identity.validate()?;
    segmented.identity().validate()?;
    segmented.validate(spec)?;
    if identity.format != FORMAT || identity.provider_id == segmented.identity().provider_id {
        return Err(contract(
            "whole and segmented quantizer identities are invalid or ambiguous",
        ));
    }
    Ok(())
}

fn identity_digest(identity: &VectorQuantizerIdentity) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-whole-quantizer-identity-v1");
    hash_field(&mut hasher, identity.provider_id.as_str().as_bytes());
    hasher.update(&identity.format.major.to_le_bytes());
    hasher.update(&identity.format.minor.to_le_bytes());
    hash_field(&mut hasher, identity.implementation.as_bytes());
    *hasher.finalize().as_bytes()
}

fn spec_digest(spec: VectorQuantizationSpec) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium-whole-quantizer-spec-v1");
    hasher.update(&spec.dimension.to_le_bytes());
    hasher.update(&[metric_tag(spec.metric)]);
    hasher.update(&spec.curvature_bits.to_le_bytes());
    hasher.update(&spec.build_seed.to_le_bytes());
    *hasher.finalize().as_bytes()
}

fn hash_field(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_le_bytes());
    hasher.update(bytes);
}

fn digest_bytes(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

fn digest_public(bytes: [u8; 32]) -> Digest {
    Digest {
        algorithm: "blake3".into(),
        value: blake3::Hash::from_bytes(bytes).to_hex().to_string(),
    }
}

fn header_crc(header: &[u8]) -> Result<u32> {
    let source = header
        .get(..HEADER_BYTES)
        .ok_or_else(|| corrupt("whole quantizer header is truncated"))?;
    let mut canonical = [0_u8; HEADER_BYTES];
    canonical.copy_from_slice(source);
    canonical[HEADER_CRC_OFFSET..HEADER_CRC_OFFSET + 4].fill(0);
    Ok(crc32fast::hash(&canonical))
}

fn metric_tag(metric: VectorMetric) -> u8 {
    match metric {
        VectorMetric::L2 => 1,
        VectorMetric::L2Squared => 2,
        VectorMetric::Cosine => 3,
        VectorMetric::InnerProduct => 4,
        VectorMetric::Poincare => 5,
        VectorMetric::Lorentz => 6,
    }
}

fn metric_from_tag(value: u8) -> Result<VectorMetric> {
    match value {
        1 => Ok(VectorMetric::L2),
        2 => Ok(VectorMetric::L2Squared),
        3 => Ok(VectorMetric::Cosine),
        4 => Ok(VectorMetric::InnerProduct),
        5 => Ok(VectorMetric::Poincare),
        6 => Ok(VectorMetric::Lorentz),
        _ => Err(corrupt("whole quantizer metric tag is invalid")),
    }
}

fn put_u16(output: &mut [u8], offset: usize, value: u16) {
    output[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut [u8], offset: usize, value: u32) {
    output[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut [u8], offset: usize, value: u64) {
    output[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn read_u16(input: &[u8], offset: usize) -> Result<u16> {
    input
        .get(offset..offset + 2)
        .and_then(|value| value.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("whole quantizer u16 field is truncated"))
}

fn read_u32(input: &[u8], offset: usize) -> Result<u32> {
    input
        .get(offset..offset + 4)
        .and_then(|value| value.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("whole quantizer u32 field is truncated"))
}

fn read_u64(input: &[u8], offset: usize) -> Result<u64> {
    input
        .get(offset..offset + 8)
        .and_then(|value| value.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("whole quantizer u64 field is truncated"))
}

pub(crate) fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZER_ADAPTER_CONTRACT", message)
}

pub(crate) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZER_ADAPTER_CORRUPT", message)
}

pub(crate) fn memory_limit() -> StableError {
    StableError::new(
        "VECTOR_QUANTIZER_ADAPTER_MEMORY_LIMIT",
        "whole quantizer size exceeds supported limits",
    )
}
