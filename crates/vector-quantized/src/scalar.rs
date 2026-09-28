use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::quantization::{
    PreparedQuantizedQuery, QuantizedArtifactShape, QuantizedDistanceEstimate, QuantizedVectorSet,
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerCapabilities,
    VectorQuantizerIdentity,
};
use cognivium_index_api::{FormatVersion, VectorMetric, vector_distance};
use cognivium_types::ProviderId;

use crate::codec::{self, QuantizerKind};
use crate::float16::{decode_bf16, decode_fp16, encode_bf16, encode_fp16};

const FORMAT: FormatVersion = FormatVersion { major: 1, minor: 0 };

macro_rules! define_quantizer {
    ($name:ident, $kind:expr, $id:literal, $implementation:literal) => {
        #[derive(Debug)]
        pub struct $name {
            identity: VectorQuantizerIdentity,
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $name {
            #[must_use]
            pub fn new() -> Self {
                Self {
                    identity: VectorQuantizerIdentity {
                        provider_id: ProviderId::parse($id).expect("static provider ID is valid"),
                        format: FORMAT,
                        implementation: $implementation.into(),
                    },
                }
            }
        }

        impl VectorQuantizer for $name {
            fn identity(&self) -> &VectorQuantizerIdentity {
                &self.identity
            }
            fn capabilities(&self) -> VectorQuantizerCapabilities {
                capabilities($kind)
            }
            fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
                validate_spec(&self.identity, $kind, spec)
            }
            fn build_memory(
                &self,
                spec: VectorQuantizationSpec,
                input: VectorQuantizationInput,
            ) -> Result<IndexMemoryEstimate> {
                build_memory(&self.identity, $kind, spec, input)
            }
            fn build(&self, spec: VectorQuantizationSpec, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
                build(&self.identity, $kind, spec, vectors)
            }
            fn inspect(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<QuantizedArtifactShape> {
                inspect(&self.identity, $kind, spec, artifact).map(|layout| layout.shape)
            }
            fn open_memory(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<IndexMemoryEstimate> {
                open_memory(&self.identity, $kind, spec, artifact)
            }
            fn open(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<Box<dyn QuantizedVectorSet>> {
                open(self.identity.clone(), $kind, spec, artifact)
            }
        }
    };
}

define_quantizer!(
    PortableFp16,
    QuantizerKind::Fp16,
    "builtin.vector.fp16",
    "portable-ieee-binary16-v1"
);
define_quantizer!(
    PortableBf16,
    QuantizerKind::Bf16,
    "builtin.vector.bf16",
    "portable-bfloat16-rne-v1"
);
define_quantizer!(
    PortableSq8,
    QuantizerKind::Sq8,
    "builtin.vector.sq8",
    "portable-segment-per-dimension-sq8-v1"
);

fn capabilities(kind: QuantizerKind) -> VectorQuantizerCapabilities {
    VectorQuantizerCapabilities {
        bits_per_dimension: kind.bits(),
        supports_l2: true,
        supports_l2_squared: true,
        supports_cosine: true,
        supports_inner_product: true,
        supports_poincare: false,
        supports_lorentz: false,
        reports_error_estimate: false,
        portable_artifact: true,
    }
}

fn validate_spec(
    identity: &VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
) -> Result<()> {
    spec.validate()?;
    identity.validate()?;
    if !capabilities(kind).validate()?.supports(spec.metric) {
        return Err(contract("quantizer does not support the requested metric"));
    }
    kind.code_bytes(spec.dimension).ok_or_else(memory_limit)?;
    kind.metadata_bytes(spec.dimension)
        .ok_or_else(memory_limit)?;
    Ok(())
}

fn build_memory(
    identity: &VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    input: VectorQuantizationInput,
) -> Result<IndexMemoryEstimate> {
    validate_spec(identity, kind, spec)?;
    let expected = input
        .vector_count
        .checked_mul(u64::from(spec.dimension))
        .ok_or_else(memory_limit)?;
    if input.vector_elements != expected {
        return Err(contract(
            "quantization input shape does not match its dimension",
        ));
    }
    let artifact = artifact_bytes(kind, spec.dimension, input.vector_count)?;
    let payload = artifact.checked_sub(128).ok_or_else(memory_limit)?;
    let opened_metadata = if kind == QuantizerKind::Sq8 {
        u64::from(spec.dimension)
            .checked_mul(8)
            .ok_or_else(memory_limit)?
    } else {
        0
    };
    let retained = artifact
        .checked_add(opened_metadata)
        .ok_or_else(memory_limit)?;
    let scratch = if kind == QuantizerKind::Sq8 {
        u64::from(spec.dimension)
            .checked_mul(16)
            .ok_or_else(memory_limit)?
    } else {
        0
    };
    IndexMemoryEstimate::new(
        retained
            .checked_add(payload)
            .and_then(|value| value.checked_add(scratch))
            .ok_or_else(memory_limit)?,
        retained,
    )
}

fn build(
    identity: &VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    vectors: &[Vec<f32>],
) -> Result<Vec<u8>> {
    validate_spec(identity, kind, spec)?;
    let dimension = spec.dimension as usize;
    for vector in vectors {
        validate_input_vector(spec.metric, dimension, vector)?;
    }
    let (metadata, records) = match kind {
        QuantizerKind::Fp16 | QuantizerKind::Bf16 => {
            (Vec::new(), encode_float_records(kind, vectors, dimension)?)
        }
        QuantizerKind::Sq8 => encode_sq8(vectors, dimension)?,
    };
    let artifact = codec::encode(kind, spec, &metadata, &records, vectors.len() as u64)?;
    inspect(identity, kind, spec, &artifact)?;
    Ok(artifact)
}

fn encode_float_records(
    kind: QuantizerKind,
    vectors: &[Vec<f32>],
    dimension: usize,
) -> Result<Vec<u8>> {
    let bytes = vectors
        .len()
        .checked_mul(dimension)
        .and_then(|value| value.checked_mul(2))
        .ok_or_else(memory_limit)?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(bytes)
        .map_err(|_| memory_limit())?;
    for vector in vectors {
        for value in vector {
            let encoded = match kind {
                QuantizerKind::Fp16 => encode_fp16(*value)?,
                QuantizerKind::Bf16 => encode_bf16(*value)?,
                QuantizerKind::Sq8 => unreachable!("SQ8 uses its own encoder"),
            };
            output.extend_from_slice(&encoded.to_le_bytes());
        }
    }
    Ok(output)
}

fn encode_sq8(vectors: &[Vec<f32>], dimension: usize) -> Result<(Vec<u8>, Vec<u8>)> {
    let mut minima = vec![f32::INFINITY; dimension];
    let mut maxima = vec![f32::NEG_INFINITY; dimension];
    for vector in vectors {
        for (index, value) in vector.iter().copied().enumerate() {
            minima[index] = minima[index].min(value);
            maxima[index] = maxima[index].max(value);
        }
    }
    if vectors.is_empty() {
        minima.fill(0.0);
        maxima.fill(0.0);
    }
    let mut parameters = Vec::new();
    parameters
        .try_reserve_exact(dimension.checked_mul(8).ok_or_else(memory_limit)?)
        .map_err(|_| memory_limit())?;
    let mut scales = Vec::new();
    scales
        .try_reserve_exact(dimension)
        .map_err(|_| memory_limit())?;
    for (minimum, maximum) in minima.iter().copied().zip(maxima) {
        let scale = ((f64::from(maximum) - f64::from(minimum)) / 255.0) as f32;
        if !minimum.is_finite() || !scale.is_finite() || scale < 0.0 {
            return Err(numeric("SQ8 parameters are not finite"));
        }
        parameters.extend_from_slice(&minimum.to_bits().to_le_bytes());
        parameters.extend_from_slice(&scale.to_bits().to_le_bytes());
        scales.push(scale);
    }
    let record_bytes = vectors
        .len()
        .checked_mul(dimension)
        .ok_or_else(memory_limit)?;
    let mut records = Vec::new();
    records
        .try_reserve_exact(record_bytes)
        .map_err(|_| memory_limit())?;
    for vector in vectors {
        for (index, value) in vector.iter().copied().enumerate() {
            let scale = scales[index];
            let code = if scale == 0.0 {
                0
            } else {
                ((f64::from(value) - f64::from(minima[index])) / f64::from(scale))
                    .round()
                    .clamp(0.0, 255.0) as u8
            };
            records.push(code);
        }
    }
    Ok((parameters, records))
}

fn inspect(
    identity: &VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<codec::Layout> {
    validate_spec(identity, kind, spec)?;
    let layout = codec::inspect(kind, spec, artifact)?;
    let metadata = &artifact[layout.metadata.clone()];
    validate_parameters(kind, spec.dimension as usize, metadata)?;
    validate_records(kind, spec, artifact, &layout, metadata)?;
    Ok(layout)
}

fn open_memory(
    identity: &VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<IndexMemoryEstimate> {
    let layout = inspect(identity, kind, spec, artifact)?;
    let metadata = if kind == QuantizerKind::Sq8 {
        u64::from(layout.shape.dimension)
            .checked_mul(8)
            .ok_or_else(memory_limit)?
    } else {
        0
    };
    let retained = (artifact.len() as u64)
        .checked_add(metadata)
        .ok_or_else(memory_limit)?;
    IndexMemoryEstimate::new(retained, retained)
}

fn open(
    identity: VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
) -> Result<Box<dyn QuantizedVectorSet>> {
    let layout = inspect(&identity, kind, spec, artifact)?;
    let parameters = decode_parameters(
        kind,
        spec.dimension as usize,
        &artifact[layout.metadata.clone()],
    )?;
    let set = ScalarSet {
        identity,
        kind,
        spec,
        artifact: artifact.to_vec(),
        layout,
        parameters,
    };
    set.verify()?;
    Ok(Box::new(set))
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Sq8Parameter {
    minimum: f32,
    scale: f32,
}

#[derive(Debug)]
struct ScalarSet {
    identity: VectorQuantizerIdentity,
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: codec::Layout,
    parameters: Vec<Sq8Parameter>,
}

impl QuantizedVectorSet for ScalarSet {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }
    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }
    fn shape(&self) -> QuantizedArtifactShape {
        self.layout.shape
    }
    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedQuantizedQuery> {
        budget.check_deadline()?;
        validate_input_vector(self.spec.metric, self.spec.dimension as usize, query)?;
        PreparedQuantizedQuery::new(
            &self.identity,
            self.spec.dimension,
            crate::math::encode_query(query)?,
        )
    }
    fn estimate(
        &self,
        query: &PreparedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        validate_prepared(&self.identity, self.spec, query)?;
        budget.consume_candidates(1)?;
        let record = codec::record(&self.artifact, &self.layout, vector_index)?;
        let estimate = crate::math::distance(
            self.spec.metric,
            query.state(),
            self.spec.dimension as usize,
            |index| decode_value(self.kind, record, &self.parameters, index),
        )?;
        QuantizedDistanceEstimate {
            estimate,
            estimated_absolute_error: None,
            proven_lower_bound: None,
        }
        .validate()
    }
    fn verify(&self) -> Result<()> {
        let layout = inspect(&self.identity, self.kind, self.spec, &self.artifact)?;
        let parameters = decode_parameters(
            self.kind,
            self.spec.dimension as usize,
            &self.artifact[layout.metadata.clone()],
        )?;
        if layout.shape != self.layout.shape || parameters != self.parameters {
            return Err(corrupt(
                "opened quantized state disagrees with its artifact",
            ));
        }
        Ok(())
    }
    fn resident_memory_bytes(&self) -> Result<u64> {
        (self.artifact.capacity() as u64)
            .checked_add(
                (self.parameters.capacity() as u64)
                    .checked_mul(8)
                    .ok_or_else(memory_limit)?,
            )
            .ok_or_else(memory_limit)
    }
}

fn decode_parameters(
    kind: QuantizerKind,
    dimension: usize,
    bytes: &[u8],
) -> Result<Vec<Sq8Parameter>> {
    if kind != QuantizerKind::Sq8 {
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        return Err(corrupt("floating quantizer contains unexpected metadata"));
    }
    if bytes.len() != dimension.checked_mul(8).ok_or_else(memory_limit)? {
        return Err(corrupt("SQ8 parameter section has the wrong length"));
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(dimension)
        .map_err(|_| memory_limit())?;
    for value in bytes.as_chunks::<8>().0 {
        let minimum = f32::from_bits(u32::from_le_bytes(
            value[..4]
                .try_into()
                .map_err(|_| corrupt("SQ8 minimum is truncated"))?,
        ));
        let scale = f32::from_bits(u32::from_le_bytes(
            value[4..]
                .try_into()
                .map_err(|_| corrupt("SQ8 scale is truncated"))?,
        ));
        if !minimum.is_finite() || !scale.is_finite() || scale < 0.0 {
            return Err(corrupt("SQ8 parameters are invalid"));
        }
        output.push(Sq8Parameter { minimum, scale });
    }
    Ok(output)
}

fn validate_parameters(kind: QuantizerKind, dimension: usize, bytes: &[u8]) -> Result<()> {
    if kind != QuantizerKind::Sq8 {
        return if bytes.is_empty() {
            Ok(())
        } else {
            Err(corrupt("floating quantizer contains unexpected metadata"))
        };
    }
    if bytes.len() != dimension.checked_mul(8).ok_or_else(memory_limit)? {
        return Err(corrupt("SQ8 parameter section has the wrong length"));
    }
    for value in bytes.as_chunks::<8>().0 {
        let minimum = f32::from_bits(u32::from_le_bytes(
            value[..4]
                .try_into()
                .map_err(|_| corrupt("SQ8 minimum is truncated"))?,
        ));
        let scale = f32::from_bits(u32::from_le_bytes(
            value[4..]
                .try_into()
                .map_err(|_| corrupt("SQ8 scale is truncated"))?,
        ));
        if !minimum.is_finite() || !scale.is_finite() || scale < 0.0 {
            return Err(corrupt("SQ8 parameters are invalid"));
        }
    }
    Ok(())
}

fn validate_records(
    kind: QuantizerKind,
    spec: VectorQuantizationSpec,
    artifact: &[u8],
    layout: &codec::Layout,
    metadata: &[u8],
) -> Result<()> {
    for index in 0..layout.shape.vector_count {
        let record = codec::record(artifact, layout, index)?;
        crate::math::validate_decoded_vector(spec.metric, spec.dimension as usize, |dimension| {
            decode_value_raw(kind, record, metadata, dimension)
        })?;
    }
    Ok(())
}

fn decode_value_raw(
    kind: QuantizerKind,
    record: &[u8],
    metadata: &[u8],
    index: usize,
) -> Result<f32> {
    if kind != QuantizerKind::Sq8 {
        return decode_value(kind, record, &[], index);
    }
    let offset = index.checked_mul(8).ok_or_else(memory_limit)?;
    let parameter = metadata
        .get(offset..offset.checked_add(8).ok_or_else(memory_limit)?)
        .ok_or_else(|| corrupt("SQ8 parameter is missing"))?;
    let minimum = f32::from_bits(u32::from_le_bytes(
        parameter[..4]
            .try_into()
            .map_err(|_| corrupt("SQ8 minimum is truncated"))?,
    ));
    let scale = f32::from_bits(u32::from_le_bytes(
        parameter[4..]
            .try_into()
            .map_err(|_| corrupt("SQ8 scale is truncated"))?,
    ));
    let code = f32::from(
        *record
            .get(index)
            .ok_or_else(|| corrupt("SQ8 record is truncated"))?,
    );
    let value = f64::from(minimum) + f64::from(scale) * f64::from(code);
    let output = value as f32;
    if output.is_finite() {
        Ok(output)
    } else {
        Err(corrupt("SQ8 value is not finite"))
    }
}

fn decode_value(
    kind: QuantizerKind,
    record: &[u8],
    parameters: &[Sq8Parameter],
    index: usize,
) -> Result<f32> {
    match kind {
        QuantizerKind::Fp16 | QuantizerKind::Bf16 => {
            let offset = index.checked_mul(2).ok_or_else(memory_limit)?;
            let bits = u16::from_le_bytes(
                record
                    .get(offset..offset + 2)
                    .ok_or_else(|| corrupt("floating quantized record is truncated"))?
                    .try_into()
                    .map_err(|_| corrupt("floating quantized value is truncated"))?,
            );
            match kind {
                QuantizerKind::Fp16 => decode_fp16(bits),
                QuantizerKind::Bf16 => decode_bf16(bits),
                QuantizerKind::Sq8 => unreachable!(),
            }
        }
        QuantizerKind::Sq8 => {
            let code = f32::from(
                *record
                    .get(index)
                    .ok_or_else(|| corrupt("SQ8 record is truncated"))?,
            );
            let parameter = parameters
                .get(index)
                .ok_or_else(|| corrupt("SQ8 parameter is missing"))?;
            let value = f64::from(parameter.minimum) + f64::from(parameter.scale) * f64::from(code);
            let output = value as f32;
            if output.is_finite() {
                Ok(output)
            } else {
                Err(corrupt("SQ8 value is not finite"))
            }
        }
    }
}

fn validate_input_vector(metric: VectorMetric, dimension: usize, vector: &[f32]) -> Result<()> {
    if vector.len() != dimension || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract(
            "vector dimension must match and all values must be finite",
        ));
    }
    vector_distance(metric, vector, vector).map(|_| ())
}

fn validate_prepared(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    query: &PreparedQuantizedQuery,
) -> Result<()> {
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.state().len() != spec.dimension as usize * 4
    {
        return Err(contract(
            "prepared query belongs to another quantizer or shape",
        ));
    }
    Ok(())
}

fn artifact_bytes(kind: QuantizerKind, dimension: u32, count: u64) -> Result<u64> {
    128_u64
        .checked_add(kind.metadata_bytes(dimension).ok_or_else(memory_limit)?)
        .and_then(|value| {
            value.checked_add(count.checked_mul(u64::from(kind.code_bytes(dimension)?))?)
        })
        .ok_or_else(memory_limit)
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_CONTRACT", message)
}
fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_NUMERIC", message)
}
fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZED_ARTIFACT_CORRUPT", message)
}
fn memory_limit() -> StableError {
    StableError::new(
        "VECTOR_QUANTIZED_MEMORY_LIMIT",
        "quantizer memory or artifact size exceeds supported limits",
    )
}
