use std::sync::Arc;

use cognivium_common::{Digest, ResourceBudget, Result};
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    QuantizedDistanceEstimate, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizerCapabilities, VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    FixedWidthVectorCodeModel, FixedWidthVectorCodeShape, PreparedSegmentedQuantizedQuery,
    QuantizedVectorPageShape, ReplayableVectorSource, SegmentedQuantizationModelShape,
    SegmentedQuantizedVectorPage, SegmentedVectorQuantizationModel, SegmentedVectorQuantizer,
};
use cognivium_index_api::{FormatVersion, VectorMetric};
use cognivium_types::ProviderId;

use crate::binary_format;
use crate::config::{contract, corrupt, limit, normalize, numeric};

#[derive(Debug)]
pub struct SegmentedBinary {
    identity: VectorQuantizerIdentity,
}

impl Default for SegmentedBinary {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentedBinary {
    pub fn new() -> Self {
        Self {
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse("builtin.vector.segmented-binary")
                    .expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "portable-centered-fht-sign-scale-binary-v1".into(),
            },
        }
    }
}

impl SegmentedVectorQuantizer for SegmentedBinary {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorQuantizerCapabilities {
        VectorQuantizerCapabilities {
            bits_per_dimension: 1,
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

    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
        self.identity.validate()?;
        self.capabilities().validate()?;
        validate_spec(spec)
    }

    fn fixed_width_code_bytes_bound(&self, spec: VectorQuantizationSpec) -> Result<u32> {
        self.validate(spec)?;
        code_bytes(spec)
    }

    fn train_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        validate_input(spec, input)?;
        let padded = u64::from(padded_dimension(spec.dimension)?);
        let artifact = checked_add(
            binary_format::MODEL_HEADER_BYTES as u64,
            checked_mul(padded, 4)?,
        )?;
        let mut memory = MemoryEstimator::new();
        memory.add_allocation(checked_mul(padded, 8)?)?;
        memory.add_allocation(checked_mul(padded, 4)?)?;
        memory.add_allocation(artifact)?;
        IndexMemoryEstimate::new(memory.bytes(), artifact)
    }

    fn train_model(
        &self,
        spec: VectorQuantizationSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        validate_input(spec, source.shape())?;
        let padded = padded_dimension(spec.dimension)? as usize;
        let mut sums = vec![0.0_f64; padded];
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"cognivium-binary-authority-v1");
        hasher.update(&spec.dimension.to_le_bytes());
        hasher.update(&spec.build_seed.to_le_bytes());
        let mut emitted = 0_u64;
        source.visit(&mut |ordinal, vector| {
            if ordinal != emitted {
                return Err(contract(
                    "binary training source ordinals are not contiguous",
                ));
            }
            let prepared = preprocess(spec, vector)?;
            hasher.update(&ordinal.to_le_bytes());
            for (offset, value) in prepared.iter().copied().enumerate() {
                hasher.update(&value.to_bits().to_le_bytes());
                sums[offset] += f64::from(value);
                if !sums[offset].is_finite() {
                    return Err(numeric("binary center accumulation overflows"));
                }
            }
            emitted = emitted
                .checked_add(1)
                .ok_or_else(|| limit("binary training count overflows"))?;
            Ok(())
        })?;
        if emitted != source.shape().vector_count {
            return Err(contract("binary training source emitted the wrong count"));
        }
        let denominator = if emitted == 0 { 1.0 } else { emitted as f64 };
        let center = sums
            .into_iter()
            .map(|sum| finite_f32(sum / denominator, "binary center exceeds f32"))
            .collect::<Result<Vec<_>>>()?;
        binary_format::encode_model(spec, emitted, *hasher.finalize().as_bytes(), &center)
    }

    fn inspect_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<SegmentedQuantizationModelShape> {
        self.validate(spec)?;
        binary_format::inspect_model(spec, artifact).map(|layout| layout.shape)
    }

    fn open_model_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let layout = binary_format::inspect_model(spec, artifact)?;
        let elements = layout.center.len() / 4;
        let mut memory = MemoryEstimator::new();
        memory.add_vec_capacity(artifact.len(), 1)?;
        memory.add_vec_capacity(elements, 4)?;
        memory.add_vec_capacity(elements, 4)?;
        memory.add(512)?;
        IndexMemoryEstimate::new(memory.bytes(), memory.bytes())
    }

    fn open_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
        self.validate(spec)?;
        BinaryModel::open(self.identity.clone(), spec, artifact)
            .map(|model| Box::new(model) as Box<dyn SegmentedVectorQuantizationModel>)
    }
}

#[derive(Debug)]
struct PreparedBinaryQuery {
    raw_rotated: Vec<f32>,
    centered_rotated: Vec<f32>,
    query_dot_center: f64,
}

#[derive(Debug)]
struct BinaryModel {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: binary_format::ModelLayout,
    center: Vec<f32>,
    center_rotated: Vec<f32>,
}

impl BinaryModel {
    fn open(
        identity: VectorQuantizerIdentity,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Self> {
        let layout = binary_format::inspect_model(spec, artifact)?;
        let center = binary_format::decode_center(artifact, layout.center.clone())?;
        let mut center_rotated = center.clone();
        rotate_in_place(spec.build_seed, &mut center_rotated)?;
        let model = Self {
            identity,
            spec,
            artifact: artifact.to_vec(),
            layout,
            center,
            center_rotated,
        };
        model.verify()?;
        Ok(model)
    }

    fn estimate_record(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        code: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        estimate_record(
            &self.identity,
            self.spec,
            &self.layout.shape.model_digest,
            query,
            code,
            budget,
        )
    }
}

impl SegmentedVectorQuantizationModel for BinaryModel {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> &SegmentedQuantizationModelShape {
        &self.layout.shape
    }

    fn prepare_query_memory(&self) -> Result<IndexMemoryEstimate> {
        let vectors = checked_mul(u64::from(self.layout.shape.padded_dimension), 8)?;
        let retained = checked_add(vectors, 256)?;
        let peak = checked_add(
            retained,
            checked_mul(u64::from(self.layout.shape.padded_dimension), 4)?,
        )?;
        IndexMemoryEstimate::new(peak, retained)
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedSegmentedQuantizedQuery> {
        budget.check_deadline()?;
        let prepared = preprocess(self.spec, query)?;
        let query_dot_center = dot(&prepared, &self.center)?;
        let mut raw_rotated = prepared;
        rotate_in_place(self.spec.build_seed, &mut raw_rotated)?;
        let centered_rotated = raw_rotated
            .iter()
            .zip(&self.center_rotated)
            .map(|(query, center)| *query - *center)
            .collect::<Vec<_>>();
        PreparedSegmentedQuantizedQuery::new(
            &self.identity,
            self.spec,
            self.layout.shape.model_digest.clone(),
            PreparedBinaryQuery {
                raw_rotated,
                centered_rotated,
                query_dot_center,
            },
        )
    }

    fn page_build_memory(&self, input: VectorQuantizationInput) -> Result<IndexMemoryEstimate> {
        validate_input(self.spec, input)?;
        let records = checked_mul(input.vector_count, u64::from(code_bytes(self.spec)?))?;
        let artifact = checked_add(binary_format::PAGE_HEADER_BYTES as u64, records)?;
        let transient = checked_add(
            checked_mul(u64::from(self.layout.shape.padded_dimension), 4)?,
            u64::from(code_bytes(self.spec)?),
        )?;
        IndexMemoryEstimate::new(
            checked_add(checked_add(artifact, records)?, transient)?,
            artifact,
        )
    }

    fn encode_page(&self, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        let record_bytes = code_bytes(self.spec)? as usize;
        let records_bytes = record_bytes
            .checked_mul(vectors.len())
            .ok_or_else(|| limit("binary page record length overflows"))?;
        let mut records = Vec::new();
        records
            .try_reserve_exact(records_bytes)
            .map_err(|_| limit("binary page records allocation failed"))?;
        let mut code = vec![0_u8; record_bytes];
        for vector in vectors {
            self.encode_code(vector, &mut code)?;
            records.extend_from_slice(&code);
        }
        binary_format::encode_page(
            self.spec,
            &self.layout.shape.model_digest,
            &records,
            vectors.len() as u64,
        )
    }

    fn inspect_page(&self, artifact: &[u8]) -> Result<QuantizedVectorPageShape> {
        binary_format::inspect_page(self.spec, &self.layout.shape.model_digest, artifact)
            .map(|layout| layout.shape)
    }

    fn open_page_memory(&self, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        self.inspect_page(artifact)?;
        let retained = checked_add(artifact.len() as u64, 256)?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open_page(&self, artifact: &[u8]) -> Result<Box<dyn SegmentedQuantizedVectorPage>> {
        let layout =
            binary_format::inspect_page(self.spec, &self.layout.shape.model_digest, artifact)?;
        let page = BinaryPage {
            identity: self.identity.clone(),
            spec: self.spec,
            artifact: artifact.to_vec(),
            layout,
        };
        page.verify()?;
        Ok(Box::new(page))
    }

    fn fixed_width_codes(&self) -> Option<&dyn FixedWidthVectorCodeModel> {
        Some(self)
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let layout = binary_format::inspect_model(self.spec, &self.artifact)?;
        if layout.shape != self.layout.shape
            || layout.training_vector_count != self.layout.training_vector_count
            || layout.authority_digest != self.layout.authority_digest
            || binary_format::decode_center(&self.artifact, layout.center)? != self.center
        {
            return Err(corrupt("opened binary model disagrees with its artifact"));
        }
        let mut center_rotated = self.center.clone();
        rotate_in_place(self.spec.build_seed, &mut center_rotated)?;
        if center_rotated != self.center_rotated {
            return Err(corrupt("opened binary transformed center is inconsistent"));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        let mut memory = MemoryEstimator::new();
        memory.add_vec_capacity(self.artifact.capacity(), 1)?;
        memory.add_vec_capacity(self.center.capacity(), 4)?;
        memory.add_vec_capacity(self.center_rotated.capacity(), 4)?;
        memory.add(512)?;
        Ok(memory.bytes())
    }
}

impl FixedWidthVectorCodeModel for BinaryModel {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn code_shape(&self) -> Result<FixedWidthVectorCodeShape> {
        Ok(FixedWidthVectorCodeShape {
            dimension: self.spec.dimension,
            padded_dimension: self.layout.shape.padded_dimension,
            code_bytes_per_vector: code_bytes(self.spec)?,
            model_digest: self.layout.shape.model_digest.clone(),
        })
    }

    fn encode_memory(&self) -> Result<IndexMemoryEstimate> {
        let peak = checked_add(
            checked_mul(u64::from(self.layout.shape.padded_dimension), 4)?,
            u64::from(code_bytes(self.spec)?),
        )?;
        IndexMemoryEstimate::new(peak, 0)
    }

    fn encode_code(&self, vector: &[f32], output: &mut [u8]) -> Result<()> {
        if output.len() != code_bytes(self.spec)? as usize {
            return Err(contract("binary output code byte length is invalid"));
        }
        let mut prepared = preprocess(self.spec, vector)?;
        for (value, center) in prepared.iter_mut().zip(&self.center) {
            *value -= *center;
        }
        rotate_in_place(self.spec.build_seed, &mut prepared)?;
        encode_rotated(&prepared, output)
    }

    fn validate_code(&self, code: &[u8]) -> Result<()> {
        validate_code(self.spec, code)
    }

    fn estimate_code(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        code: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        self.estimate_record(query, code, budget)
    }
}

#[derive(Debug)]
struct BinaryPage {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: binary_format::PageLayout,
}

impl SegmentedQuantizedVectorPage for BinaryPage {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn shape(&self) -> &QuantizedVectorPageShape {
        &self.layout.shape
    }

    fn estimate(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        let index = usize::try_from(vector_index)
            .map_err(|_| contract("binary vector index exceeds address space"))?;
        let start = self
            .layout
            .records
            .start
            .checked_add(
                index
                    .checked_mul(self.layout.record_bytes)
                    .ok_or_else(|| limit("binary record offset overflows"))?,
            )
            .ok_or_else(|| limit("binary record offset overflows"))?;
        let end = start
            .checked_add(self.layout.record_bytes)
            .ok_or_else(|| limit("binary record end overflows"))?;
        let code = self
            .artifact
            .get(start..end)
            .ok_or_else(|| contract("binary vector index is out of range"))?;
        estimate_record(
            &self.identity,
            self.spec,
            &self.layout.shape.model_digest,
            query,
            code,
            budget,
        )
    }

    fn verify(&self) -> Result<()> {
        let layout = binary_format::inspect_page(
            self.spec,
            &self.layout.shape.model_digest,
            &self.artifact,
        )?;
        if layout.shape != self.layout.shape
            || layout.records != self.layout.records
            || layout.record_bytes != self.layout.record_bytes
        {
            return Err(corrupt("opened binary page disagrees with its artifact"));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        checked_add(self.artifact.capacity() as u64, 256)
    }
}

pub(crate) fn padded_dimension(dimension: u32) -> Result<u32> {
    dimension
        .checked_next_power_of_two()
        .ok_or_else(|| limit("binary padded dimension overflows"))
}

pub(crate) fn code_bytes(spec: VectorQuantizationSpec) -> Result<u32> {
    validate_spec(spec)?;
    padded_dimension(spec.dimension)?
        .checked_add(7)
        .map(|bits| 4 + bits / 8)
        .ok_or_else(|| limit("binary code byte length overflows"))
}

pub(crate) fn validate_code(spec: VectorQuantizationSpec, code: &[u8]) -> Result<()> {
    if code.len() != code_bytes(spec)? as usize {
        return Err(contract("binary code byte length is invalid"));
    }
    let scale = f32::from_bits(u32::from_le_bytes(
        code[..4]
            .try_into()
            .map_err(|_| contract("binary scale is truncated"))?,
    ));
    if !scale.is_finite() || scale < 0.0 {
        return Err(contract("binary scale is invalid"));
    }
    let padded = padded_dimension(spec.dimension)? as usize;
    let tail_bits = padded % 8;
    if tail_bits != 0 {
        let allowed = (1_u8 << tail_bits) - 1;
        if code.last().is_some_and(|value| value & !allowed != 0) {
            return Err(contract("binary padding bits are nonzero"));
        }
    }
    if scale == 0.0 && code[4..].iter().any(|value| *value != 0) {
        return Err(contract("zero-scale binary code is not canonical"));
    }
    Ok(())
}

fn validate_spec(spec: VectorQuantizationSpec) -> Result<()> {
    spec.validate()?;
    if !matches!(
        spec.metric,
        VectorMetric::L2
            | VectorMetric::L2Squared
            | VectorMetric::Cosine
            | VectorMetric::InnerProduct
    ) {
        return Err(contract("binary quantization metric is unsupported"));
    }
    padded_dimension(spec.dimension)?;
    Ok(())
}

fn validate_input(spec: VectorQuantizationSpec, input: VectorQuantizationInput) -> Result<()> {
    if input.vector_count.checked_mul(u64::from(spec.dimension)) != Some(input.vector_elements) {
        return Err(contract("binary input shape does not match its dimension"));
    }
    Ok(())
}

pub(crate) fn preprocess(spec: VectorQuantizationSpec, vector: &[f32]) -> Result<Vec<f32>> {
    if vector.len() != spec.dimension as usize || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract("binary vector shape or value is invalid"));
    }
    let padded = padded_dimension(spec.dimension)? as usize;
    let mut output = Vec::new();
    output
        .try_reserve_exact(padded)
        .map_err(|_| limit("binary prepared vector allocation failed"))?;
    output.extend_from_slice(vector);
    output.resize(padded, 0.0);
    if spec.metric == VectorMetric::Cosine {
        normalize(&mut output[..vector.len()])?;
    }
    Ok(output)
}

pub(crate) fn rotate_in_place(seed: u64, vector: &mut [f32]) -> Result<()> {
    if !vector.len().is_power_of_two() || vector.is_empty() {
        return Err(contract(
            "binary transform dimension is not a positive power of two",
        ));
    }
    for (offset, value) in vector.iter_mut().enumerate() {
        if mix(seed ^ 0xa076_1d64_78bd_642f, offset as u64) & 1 != 0 {
            *value = -*value;
        }
    }
    let mut width = 1_usize;
    while width < vector.len() {
        let stride = width
            .checked_mul(2)
            .ok_or_else(|| limit("binary transform stride overflows"))?;
        for base in (0..vector.len()).step_by(stride) {
            for offset in 0..width {
                let left = f64::from(vector[base + offset]);
                let right = f64::from(vector[base + offset + width]);
                vector[base + offset] = finite_f32(left + right, "binary FHT sum exceeds f32")?;
                vector[base + offset + width] =
                    finite_f32(left - right, "binary FHT difference exceeds f32")?;
            }
        }
        width = stride;
    }
    let scale = (vector.len() as f64).sqrt();
    for value in vector {
        *value = finite_f32(f64::from(*value) / scale, "binary FHT scale exceeds f32")?;
    }
    Ok(())
}

fn encode_rotated(rotated: &[f32], output: &mut [u8]) -> Result<()> {
    let expected = 4_usize
        .checked_add(rotated.len().div_ceil(8))
        .ok_or_else(|| limit("binary code length overflows"))?;
    if output.len() != expected || rotated.iter().any(|value| !value.is_finite()) {
        return Err(contract("binary rotated vector or output shape is invalid"));
    }
    output.fill(0);
    let mean_absolute = rotated
        .iter()
        .map(|value| f64::from(value.abs()))
        .sum::<f64>()
        / rotated.len() as f64;
    let scale = finite_f32(mean_absolute, "binary scale exceeds f32")?;
    output[..4].copy_from_slice(&scale.to_bits().to_le_bytes());
    if scale == 0.0 {
        return Ok(());
    }
    for (dimension, value) in rotated.iter().copied().enumerate() {
        if value >= 0.0 {
            output[4 + dimension / 8] |= 1 << (dimension % 8);
        }
    }
    Ok(())
}

fn estimate_record(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    query: &PreparedSegmentedQuantizedQuery,
    code: &[u8],
    budget: &mut ResourceBudget,
) -> Result<QuantizedDistanceEstimate> {
    validate_code(spec, code)?;
    let query = validate_prepared(identity, spec, model_digest, query)?;
    budget.consume_candidates(1)?;
    let scale = f64::from(f32::from_bits(u32::from_le_bytes(
        code[..4]
            .try_into()
            .map_err(|_| contract("binary scale is truncated"))?,
    )));
    let value = match spec.metric {
        VectorMetric::L2 | VectorMetric::L2Squared => {
            let squared = query.centered_rotated.iter().enumerate().try_fold(
                0.0_f64,
                |sum, (dimension, value)| {
                    let reconstructed = sign(code, dimension) * scale;
                    let difference = f64::from(*value) - reconstructed;
                    let next = sum + difference * difference;
                    if next.is_finite() {
                        Ok(next)
                    } else {
                        Err(numeric("binary squared distance overflows"))
                    }
                },
            )?;
            if spec.metric == VectorMetric::L2 {
                squared.sqrt()
            } else {
                squared
            }
        }
        VectorMetric::Cosine | VectorMetric::InnerProduct => {
            let residual_dot = query
                .raw_rotated
                .iter()
                .enumerate()
                .map(|(dimension, value)| sign(code, dimension) * scale * f64::from(*value))
                .sum::<f64>();
            let dot = query.query_dot_center + residual_dot;
            if spec.metric == VectorMetric::Cosine {
                (1.0 - dot).max(0.0)
            } else {
                -dot
            }
        }
        _ => return Err(contract("binary estimate metric is unsupported")),
    };
    QuantizedDistanceEstimate {
        estimate: finite_f32(value, "binary estimate exceeds f32")?,
        estimated_absolute_error: None,
        proven_lower_bound: None,
    }
    .validate()
}

fn validate_prepared<'a>(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &Digest,
    query: &'a PreparedSegmentedQuantizedQuery,
) -> Result<&'a PreparedBinaryQuery> {
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.metric != spec.metric
        || query.curvature_bits != spec.curvature_bits
        || &query.model_digest != model_digest
    {
        return Err(contract("prepared binary query belongs to another model"));
    }
    query
        .state::<PreparedBinaryQuery>()
        .ok_or_else(|| contract("prepared binary query state is incompatible"))
}

fn sign(code: &[u8], dimension: usize) -> f64 {
    if code[4 + dimension / 8] & (1 << (dimension % 8)) == 0 {
        -1.0
    } else {
        1.0
    }
}

fn dot(left: &[f32], right: &[f32]) -> Result<f64> {
    if left.len() != right.len() {
        return Err(contract("binary dot product shapes differ"));
    }
    let value = left
        .iter()
        .zip(right)
        .map(|(left, right)| f64::from(*left) * f64::from(*right))
        .sum::<f64>();
    if !value.is_finite() {
        return Err(numeric("binary dot product is not finite"));
    }
    Ok(value)
}

fn finite_f32(value: f64, message: &str) -> Result<f32> {
    if !value.is_finite() || value.abs() > f64::from(f32::MAX) {
        return Err(numeric(message));
    }
    Ok(value as f32)
}

fn mix(left: u64, right: u64) -> u64 {
    let mut value = left.wrapping_add(right.wrapping_mul(0xbf58_476d_1ce4_e5b9));
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub(crate) fn register(
    registry: &cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry,
) -> Result<()> {
    registry.register(Arc::new(SegmentedBinary::new()))
}
