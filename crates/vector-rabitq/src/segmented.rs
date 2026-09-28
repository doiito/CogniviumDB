use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::memory::{IndexMemoryEstimate, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    QuantizedDistanceEstimate, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizerCapabilities, VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    FixedWidthVectorCodeModel, FixedWidthVectorCodeShape, PreparedSegmentedQuantizedQuery,
    QuantizedVectorPageShape, ReplayableVectorSource, SegmentedQuantizationModelShape,
    SegmentedQuantizedVectorPage, SegmentedVectorQuantizationModel, SegmentedVectorQuantizer,
};
use cognivium_types::ProviderId;
use cognivium_vector_rabitq_kernel::QueryKernel;

use crate::math::FACTOR_BYTES;
use crate::{
    RaBitQKernelPolicy, bitplanes, contract, extended_math, finite_f32, math, memory_limit,
    segmented_format, transform, validate_vector,
};

#[derive(Debug)]
struct SegmentedExtendedRaBitQ {
    bits: u8,
    identity: VectorQuantizerIdentity,
    kernel_policy: RaBitQKernelPolicy,
}

impl SegmentedExtendedRaBitQ {
    fn new(
        bits: u8,
        provider: &str,
        implementation: &str,
        kernel_policy: RaBitQKernelPolicy,
    ) -> Self {
        Self {
            bits,
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse(provider).expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: implementation.into(),
            },
            kernel_policy,
        }
    }

    fn capabilities(&self) -> VectorQuantizerCapabilities {
        VectorQuantizerCapabilities {
            bits_per_dimension: self.bits,
            supports_l2: true,
            supports_l2_squared: false,
            supports_cosine: true,
            supports_inner_product: false,
            supports_poincare: false,
            supports_lorentz: false,
            reports_error_estimate: true,
            portable_artifact: true,
        }
    }

    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
        spec.validate()?;
        self.identity.validate()?;
        if !self.capabilities().validate()?.supports(spec.metric) {
            return Err(contract(
                "segmented RaBitQ does not support the requested metric",
            ));
        }
        if !matches!(self.bits, 4 | 7) {
            return Err(contract("unsupported segmented RaBitQ bit width"));
        }
        transform::padded_dimension(spec.dimension as usize)?;
        Ok(())
    }

    fn train_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        validate_input_shape(spec, input)?;
        let padded = padded_u64(spec)?;
        let retained = model_artifact_bytes(padded)?;
        IndexMemoryEstimate::new(
            retained
                .checked_add(padded.checked_mul(32).ok_or_else(memory_limit)?)
                .ok_or_else(memory_limit)?,
            retained,
        )
    }

    fn train_model(
        &self,
        spec: VectorQuantizationSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        let input = source.shape();
        validate_input_shape(spec, input)?;
        let dimension = spec.dimension as usize;
        let padded = transform::padded_dimension(dimension)?;
        let flips = transform::generate_flips(spec.build_seed, padded)?;
        let mut centroid_sum = vec![0.0_f64; padded];
        let mut emitted = 0_u64;
        source.visit(&mut |ordinal, vector| {
            if ordinal != emitted || emitted >= input.vector_count {
                return Err(contract(
                    "replayable source emitted an invalid vector ordinal",
                ));
            }
            validate_vector(dimension, vector)?;
            let normalized = math::normalize_if_cosine(spec.metric, vector)?;
            let rotated = transform::rotate(&normalized, padded, &flips)?;
            for (sum, value) in centroid_sum.iter_mut().zip(rotated) {
                *sum += f64::from(value);
                if !sum.is_finite() {
                    return Err(StableError::new(
                        "RABITQ_NUMERIC",
                        "segmented centroid accumulation overflows",
                    ));
                }
            }
            emitted = emitted.checked_add(1).ok_or_else(memory_limit)?;
            Ok(())
        })?;
        if emitted != input.vector_count {
            return Err(contract(
                "replayable source emitted a different vector count",
            ));
        }
        let denominator = if emitted == 0 { 1.0 } else { emitted as f64 };
        let centroid = centroid_sum
            .into_iter()
            .map(|sum| finite_f32(sum / denominator, "segmented centroid overflows"))
            .collect::<Result<Vec<_>>>()?;
        segmented_format::encode_model(spec, self.bits, padded, &centroid, &flips, emitted)
    }

    fn inspect_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<SegmentedQuantizationModelShape> {
        self.validate(spec)?;
        segmented_format::inspect_model(spec, self.bits, artifact).map(|layout| layout.shape)
    }

    fn open_model_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let layout = segmented_format::inspect_model(spec, self.bits, artifact)?;
        let metadata = u64::from(layout.shape.padded_dimension)
            .checked_mul(4)
            .and_then(|value| value.checked_add(u64::from(layout.shape.padded_dimension) / 2))
            .ok_or_else(memory_limit)?;
        let retained = u64::try_from(artifact.len())
            .map_err(|_| memory_limit())?
            .checked_add(metadata)
            .ok_or_else(memory_limit)?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
        self.validate(spec)?;
        let layout = segmented_format::inspect_model(spec, self.bits, artifact)?;
        let centroid = segmented_format::model_centroid(artifact, &layout)?;
        let flips = artifact[layout.flips.clone()].to_vec();
        let model = SegmentedRaBitQModel {
            identity: self.identity.clone(),
            spec,
            artifact: artifact.to_vec(),
            layout,
            centroid,
            flips,
            kernel: self.kernel_policy.selected_kernel(),
        };
        model.verify()?;
        Ok(Box::new(model))
    }
}

macro_rules! fixed_segmented_quantizer {
    ($name:ident, $bits:literal, $provider:literal, $implementation:literal) => {
        #[derive(Debug)]
        pub struct $name(SegmentedExtendedRaBitQ);

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $name {
            pub fn new() -> Self {
                Self::with_kernel_policy(RaBitQKernelPolicy::Portable)
            }

            pub fn with_kernel_policy(kernel_policy: RaBitQKernelPolicy) -> Self {
                Self(SegmentedExtendedRaBitQ::new(
                    $bits,
                    $provider,
                    $implementation,
                    kernel_policy,
                ))
            }
        }

        impl SegmentedVectorQuantizer for $name {
            fn identity(&self) -> &VectorQuantizerIdentity {
                &self.0.identity
            }

            fn capabilities(&self) -> VectorQuantizerCapabilities {
                self.0.capabilities()
            }

            fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
                self.0.validate(spec)
            }

            fn fixed_width_code_bytes_bound(&self, spec: VectorQuantizationSpec) -> Result<u32> {
                self.0.validate(spec)?;
                let padded = transform::padded_dimension(spec.dimension as usize)?;
                let code = bitplanes::encoded_bytes(padded, $bits)?;
                u32::try_from(code.checked_add(FACTOR_BYTES).ok_or_else(memory_limit)?)
                    .map_err(|_| memory_limit())
            }

            fn train_memory(
                &self,
                spec: VectorQuantizationSpec,
                input: VectorQuantizationInput,
            ) -> Result<IndexMemoryEstimate> {
                self.0.train_memory(spec, input)
            }

            fn train_model(
                &self,
                spec: VectorQuantizationSpec,
                source: &mut dyn ReplayableVectorSource,
            ) -> Result<Vec<u8>> {
                self.0.train_model(spec, source)
            }

            fn inspect_model(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<SegmentedQuantizationModelShape> {
                self.0.inspect_model(spec, artifact)
            }

            fn open_model_memory(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<IndexMemoryEstimate> {
                self.0.open_model_memory(spec, artifact)
            }

            fn open_model(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
                self.0.open_model(spec, artifact)
            }
        }
    };
}

fixed_segmented_quantizer!(
    SegmentedRaBitQ4,
    4,
    "builtin.vector.segmented-rabitq4",
    "portable-shared-model-fht-kac-rabitq4-v1"
);
fixed_segmented_quantizer!(
    SegmentedRaBitQ7,
    7,
    "builtin.vector.segmented-rabitq7",
    "portable-shared-model-fht-kac-rabitq7-v1"
);

#[derive(Debug)]
struct PreparedQueryState {
    rotated: Vec<f32>,
    query_add: f32,
    query_error: f32,
}

#[derive(Debug)]
struct SegmentedRaBitQModel {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: segmented_format::ModelLayout,
    centroid: Vec<f32>,
    flips: Vec<u8>,
    kernel: QueryKernel,
}

impl SegmentedVectorQuantizationModel for SegmentedRaBitQModel {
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
        let dimension = u64::from(self.spec.dimension);
        let padded = u64::from(self.layout.shape.padded_dimension);
        let retained = checked_add(checked_mul(padded, 4)?, 256)?;
        let peak = checked_add(retained, checked_add(checked_mul(dimension, 4)?, 256)?)?;
        IndexMemoryEstimate::new(peak, retained)
    }

    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedSegmentedQuantizedQuery> {
        budget.check_deadline()?;
        validate_vector(self.spec.dimension as usize, query)?;
        let normalized = math::normalize_if_cosine(self.spec.metric, query)?;
        let rotated = transform::rotate(
            &normalized,
            self.layout.shape.padded_dimension as usize,
            &self.flips,
        )?;
        let (query_add, query_error) =
            math::query_terms(self.spec.metric, &rotated, &self.centroid)?;
        PreparedSegmentedQuantizedQuery::new(
            &self.identity,
            self.spec,
            self.layout.shape.model_digest.clone(),
            PreparedQueryState {
                rotated,
                query_add,
                query_error,
            },
        )
    }

    fn page_build_memory(&self, input: VectorQuantizationInput) -> Result<IndexMemoryEstimate> {
        validate_input_shape(self.spec, input)?;
        let padded = u64::from(self.layout.shape.padded_dimension);
        let retained = page_artifact_bytes(padded, self.layout.bits, input.vector_count)?;
        IndexMemoryEstimate::new(
            retained
                .checked_add(padded.checked_mul(64).ok_or_else(memory_limit)?)
                .ok_or_else(memory_limit)?,
            retained,
        )
    }

    fn encode_page(&self, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        let dimension = self.spec.dimension as usize;
        let padded = self.layout.shape.padded_dimension as usize;
        let code_bytes = bitplanes::encoded_bytes(padded, self.layout.bits)?;
        let record_bytes = code_bytes
            .checked_add(FACTOR_BYTES)
            .ok_or_else(memory_limit)?;
        let mut records = Vec::with_capacity(
            record_bytes
                .checked_mul(vectors.len())
                .ok_or_else(memory_limit)?,
        );
        let mut code = vec![0_u8; code_bytes];
        for vector in vectors {
            validate_vector(dimension, vector)?;
            let normalized = math::normalize_if_cosine(self.spec.metric, vector)?;
            let rotated = transform::rotate(&normalized, padded, &self.flips)?;
            let factors = extended_math::encode(
                self.spec.metric,
                &rotated,
                &self.centroid,
                self.layout.bits,
                &mut code,
            )?;
            segmented_format::append_record(&mut records, &code, factors);
        }
        segmented_format::encode_page(
            self.spec,
            self.layout.bits,
            padded,
            &self.layout.shape.model_digest,
            &records,
            u64::try_from(vectors.len()).map_err(|_| memory_limit())?,
        )
    }

    fn inspect_page(&self, artifact: &[u8]) -> Result<QuantizedVectorPageShape> {
        segmented_format::inspect_page(
            self.spec,
            self.layout.bits,
            &self.layout.shape.model_digest,
            artifact,
        )
        .map(|layout| layout.shape)
    }

    fn open_page_memory(&self, artifact: &[u8]) -> Result<IndexMemoryEstimate> {
        self.inspect_page(artifact)?;
        let retained = u64::try_from(artifact.len()).map_err(|_| memory_limit())?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open_page(&self, artifact: &[u8]) -> Result<Box<dyn SegmentedQuantizedVectorPage>> {
        let layout = segmented_format::inspect_page(
            self.spec,
            self.layout.bits,
            &self.layout.shape.model_digest,
            artifact,
        )?;
        let page = SegmentedRaBitQPage {
            identity: self.identity.clone(),
            spec: self.spec,
            artifact: artifact.to_vec(),
            layout,
            kernel: self.kernel,
        };
        page.verify()?;
        Ok(Box::new(page))
    }

    fn fixed_width_codes(&self) -> Option<&dyn FixedWidthVectorCodeModel> {
        Some(self)
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let layout = segmented_format::inspect_model(self.spec, self.layout.bits, &self.artifact)?;
        if layout.shape != self.layout.shape
            || segmented_format::model_centroid(&self.artifact, &layout)? != self.centroid
            || self.artifact[layout.flips] != self.flips
        {
            return Err(corrupt(
                "opened segmented model disagrees with its artifact",
            ));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        u64::try_from(self.artifact.capacity())
            .ok()
            .and_then(|value| value.checked_add((self.centroid.capacity() as u64).checked_mul(4)?))
            .and_then(|value| value.checked_add(self.flips.capacity() as u64))
            .ok_or_else(memory_limit)
    }
}

impl FixedWidthVectorCodeModel for SegmentedRaBitQModel {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn spec(&self) -> VectorQuantizationSpec {
        self.spec
    }

    fn code_shape(&self) -> Result<FixedWidthVectorCodeShape> {
        let padded = self.layout.shape.padded_dimension as usize;
        let code_bytes = bitplanes::encoded_bytes(padded, self.layout.bits)?;
        Ok(FixedWidthVectorCodeShape {
            dimension: self.spec.dimension,
            padded_dimension: self.layout.shape.padded_dimension,
            code_bytes_per_vector: u32::try_from(code_bytes + FACTOR_BYTES)
                .map_err(|_| memory_limit())?,
            model_digest: self.layout.shape.model_digest.clone(),
        })
    }

    fn encode_memory(&self) -> Result<IndexMemoryEstimate> {
        let padded = u64::from(self.layout.shape.padded_dimension);
        let code_bytes = u64::from(self.code_shape()?.code_bytes_per_vector);
        IndexMemoryEstimate::new(
            padded
                .checked_mul(64)
                .and_then(|value| value.checked_add(code_bytes))
                .ok_or_else(memory_limit)?,
            0,
        )
    }

    fn encode_code(&self, vector: &[f32], output: &mut [u8]) -> Result<()> {
        let shape = self.code_shape()?.validate(self.spec)?;
        if output.len() != shape.code_bytes_per_vector as usize {
            return Err(contract(
                "fixed-width RaBitQ output has the wrong byte length",
            ));
        }
        validate_vector(self.spec.dimension as usize, vector)?;
        let normalized = math::normalize_if_cosine(self.spec.metric, vector)?;
        let rotated = transform::rotate(
            &normalized,
            self.layout.shape.padded_dimension as usize,
            &self.flips,
        )?;
        let code_bytes = output.len() - FACTOR_BYTES;
        let (code, encoded_factors) = output.split_at_mut(code_bytes);
        let factors = extended_math::encode(
            self.spec.metric,
            &rotated,
            &self.centroid,
            self.layout.bits,
            code,
        )?;
        encoded_factors[..4].copy_from_slice(&factors.add.to_bits().to_le_bytes());
        encoded_factors[4..8].copy_from_slice(&factors.rescale.to_bits().to_le_bytes());
        encoded_factors[8..12].copy_from_slice(&factors.error.to_bits().to_le_bytes());
        Ok(())
    }

    fn estimate_code(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        record: &[u8],
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        validate_prepared(
            &self.identity,
            self.spec,
            &self.layout.shape.model_digest,
            query,
        )?;
        let state = query
            .state::<PreparedQueryState>()
            .ok_or_else(|| contract("prepared segmented query state has the wrong type"))?;
        budget.consume_candidates(1)?;
        let code_bytes = self.code_shape()?.code_bytes_per_vector as usize - FACTOR_BYTES;
        let (code, factors) = segmented_format::fixed_width_record(record, code_bytes)?;
        let (estimate, uncertainty) = extended_math::estimate(
            &state.rotated,
            code,
            self.layout.bits,
            self.kernel,
            factors,
            state.query_add,
            state.query_error,
        )?;
        QuantizedDistanceEstimate {
            estimate,
            estimated_absolute_error: Some(uncertainty),
            proven_lower_bound: None,
        }
        .validate()
    }
}

#[derive(Debug)]
struct SegmentedRaBitQPage {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: segmented_format::PageLayout,
    kernel: QueryKernel,
}

impl SegmentedQuantizedVectorPage for SegmentedRaBitQPage {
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
        validate_prepared(
            &self.identity,
            self.spec,
            &self.layout.shape.model_digest,
            query,
        )?;
        let state = query
            .state::<PreparedQueryState>()
            .ok_or_else(|| contract("prepared segmented query state has the wrong type"))?;
        budget.consume_candidates(1)?;
        let (code, factors) =
            segmented_format::page_record(&self.artifact, &self.layout, vector_index)?;
        let (estimate, uncertainty) = extended_math::estimate(
            &state.rotated,
            code,
            self.layout.bits,
            self.kernel,
            factors,
            state.query_add,
            state.query_error,
        )?;
        QuantizedDistanceEstimate {
            estimate,
            estimated_absolute_error: Some(uncertainty),
            proven_lower_bound: None,
        }
        .validate()
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let layout = segmented_format::inspect_page(
            self.spec,
            self.layout.bits,
            &self.layout.shape.model_digest,
            &self.artifact,
        )?;
        if layout.shape != self.layout.shape {
            return Err(corrupt("opened segmented page disagrees with its artifact"));
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        u64::try_from(self.artifact.capacity()).map_err(|_| memory_limit())
    }
}

fn validate_prepared(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    model_digest: &cognivium_common::Digest,
    query: &PreparedSegmentedQuantizedQuery,
) -> Result<()> {
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.metric != spec.metric
        || query.curvature_bits != spec.curvature_bits
        || &query.model_digest != model_digest
    {
        return Err(contract(
            "prepared segmented query belongs to another model or shape",
        ));
    }
    Ok(())
}

fn validate_input_shape(
    spec: VectorQuantizationSpec,
    input: VectorQuantizationInput,
) -> Result<()> {
    let expected = input
        .vector_count
        .checked_mul(u64::from(spec.dimension))
        .ok_or_else(memory_limit)?;
    if input.vector_elements != expected {
        return Err(contract(
            "segmented quantization input shape does not match its dimension",
        ));
    }
    Ok(())
}

fn padded_u64(spec: VectorQuantizationSpec) -> Result<u64> {
    u64::try_from(transform::padded_dimension(spec.dimension as usize)?).map_err(|_| memory_limit())
}

fn model_artifact_bytes(padded: u64) -> Result<u64> {
    144_u64
        .checked_add(padded.checked_mul(4).ok_or_else(memory_limit)?)
        .and_then(|value| value.checked_add(padded / 2))
        .ok_or_else(memory_limit)
}

fn page_artifact_bytes(padded: u64, bits: u8, vector_count: u64) -> Result<u64> {
    let record = padded
        .checked_div(8)
        .and_then(|value| value.checked_mul(u64::from(bits)))
        .and_then(|value| value.checked_add(FACTOR_BYTES as u64))
        .ok_or_else(memory_limit)?;
    144_u64
        .checked_add(record.checked_mul(vector_count).ok_or_else(memory_limit)?)
        .ok_or_else(memory_limit)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_SEGMENTED_ARTIFACT_CORRUPT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_index_api::VectorMetric;

    use super::*;

    #[derive(Debug)]
    struct Vectors {
        values: Vec<Vec<f32>>,
        count_adjustment: i64,
    }

    impl ReplayableVectorSource for Vectors {
        fn shape(&self) -> VectorQuantizationInput {
            let count = if self.count_adjustment.is_negative() {
                self.values.len() as u64 - self.count_adjustment.unsigned_abs()
            } else {
                self.values.len() as u64 + self.count_adjustment as u64
            };
            VectorQuantizationInput {
                vector_count: count,
                vector_elements: count * self.values.first().map_or(0, |value| value.len()) as u64,
            }
        }

        fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
            for (ordinal, vector) in self.values.iter().enumerate() {
                visitor(ordinal as u64, vector)?;
            }
            Ok(())
        }
    }

    fn spec(metric: VectorMetric, seed: u64) -> VectorQuantizationSpec {
        VectorQuantizationSpec {
            dimension: 65,
            metric,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: seed,
        }
    }

    fn vectors() -> Vec<Vec<f32>> {
        (0..11)
            .map(|row| {
                (0..65)
                    .map(|column| (((row + 1) * (column + 3)) as f32 * 0.031).sin() + 1.1)
                    .collect()
            })
            .collect()
    }

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
    }

    fn quantizers() -> Vec<Box<dyn SegmentedVectorQuantizer>> {
        vec![
            Box::new(SegmentedRaBitQ4::new()),
            Box::new(SegmentedRaBitQ7::new()),
        ]
    }

    #[test]
    fn shared_model_encodes_multiple_pages_and_prepares_query_once() {
        for metric in [VectorMetric::L2, VectorMetric::Cosine] {
            for quantizer in quantizers() {
                let values = vectors();
                let mut source = Vectors {
                    values: values.clone(),
                    count_adjustment: 0,
                };
                let model_artifact = quantizer.train_model(spec(metric, 7), &mut source).unwrap();
                let model = quantizer
                    .open_model(spec(metric, 7), &model_artifact)
                    .unwrap();
                let first_artifact = model.encode_page(&values[..5]).unwrap();
                let second_artifact = model.encode_page(&values[5..]).unwrap();
                let first = model.open_page(&first_artifact).unwrap();
                let second = model.open_page(&second_artifact).unwrap();
                assert_eq!(first.shape().vector_count, 5);
                assert_eq!(second.shape().vector_count, 6);
                assert_eq!(first.shape().model_digest, second.shape().model_digest);
                let query = model.prepare_query(&values[3], &mut budget(0)).unwrap();
                for (page, count) in [(&first, 5_u64), (&second, 6_u64)] {
                    for ordinal in 0..count {
                        let estimate = page.estimate(&query, ordinal, &mut budget(1)).unwrap();
                        assert!(estimate.estimate.is_finite());
                    }
                }
                model.verify().unwrap();
                first.verify().unwrap();
                second.verify().unwrap();
            }
        }
    }

    #[test]
    fn fixed_width_code_port_is_byte_identical_to_page_records() {
        let values = vectors();
        for quantizer in quantizers() {
            let spec = spec(VectorMetric::Cosine, 7);
            let mut source = Vectors {
                values: values.clone(),
                count_adjustment: 0,
            };
            let model_artifact = quantizer.train_model(spec, &mut source).unwrap();
            let model = quantizer.open_model(spec, &model_artifact).unwrap();
            let codes = model.fixed_width_codes().unwrap();
            let shape = codes.code_shape().unwrap().validate(spec).unwrap();
            assert_eq!(
                quantizer.fixed_width_code_bytes_bound(spec).unwrap(),
                shape.code_bytes_per_vector
            );
            assert_eq!(codes.identity(), model.identity());
            assert_eq!(codes.spec(), spec);
            assert_eq!(shape.model_digest, model.shape().model_digest);
            let memory = codes.encode_memory().unwrap();
            assert_eq!(memory.retained_bytes, 0);
            assert!(memory.peak_bytes >= u64::from(shape.code_bytes_per_vector));

            let page_artifact = model.encode_page(&values).unwrap();
            let layout = segmented_format::inspect_page(
                spec,
                match shape.code_bytes_per_vector {
                    76 => 4,
                    124 => 7,
                    value => panic!("unexpected fixed code width {value}"),
                },
                &shape.model_digest,
                &page_artifact,
            )
            .unwrap();
            let query = model.prepare_query(&values[4], &mut budget(0)).unwrap();
            let page = model.open_page(&page_artifact).unwrap();
            let mut digest = blake3::Hasher::new();
            for (ordinal, vector) in values.iter().enumerate() {
                let mut code = vec![0_u8; shape.code_bytes_per_vector as usize];
                codes.encode_code(vector, &mut code).unwrap();
                let start = layout.records.start + ordinal * layout.record_bytes;
                assert_eq!(code, page_artifact[start..start + layout.record_bytes],);
                digest.update(&code);
                assert_eq!(
                    codes.estimate_code(&query, &code, &mut budget(1)).unwrap(),
                    page.estimate(&query, ordinal as u64, &mut budget(1))
                        .unwrap()
                );
            }
            let expected = if shape.code_bytes_per_vector == 76 {
                "d6c36753ffa23617a28e86f080a7732042cca3c272325a4e19dc07fa6e63a979"
            } else {
                "aebf14d9dcaa3b2f927936c52baf256d63e7c6a32dc278391eff6d3b1851fb8f"
            };
            assert_eq!(digest.finalize().to_hex().as_str(), expected);
            assert!(
                codes
                    .encode_code(
                        &values[0],
                        &mut vec![0; shape.code_bytes_per_vector as usize - 1]
                    )
                    .is_err()
            );
            assert_eq!(
                codes
                    .estimate_code(
                        &query,
                        &vec![0; shape.code_bytes_per_vector as usize],
                        &mut budget(0),
                    )
                    .unwrap_err()
                    .code,
                "BUDGET_EXCEEDED"
            );
        }
    }

    #[test]
    fn source_model_query_corruption_and_budget_fail_closed() {
        let quantizer = SegmentedRaBitQ4::new();
        let values = vectors();
        let mut underreported = Vectors {
            values: values.clone(),
            count_adjustment: -1,
        };
        assert!(
            quantizer
                .train_model(spec(VectorMetric::L2, 7), &mut underreported)
                .is_err()
        );

        let mut source = Vectors {
            values: values.clone(),
            count_adjustment: 0,
        };
        let artifact = quantizer
            .train_model(spec(VectorMetric::L2, 7), &mut source)
            .unwrap();
        for offset in [18, 144, artifact.len() - 1] {
            let mut damaged = artifact.clone();
            damaged[offset] ^= 1;
            assert!(
                quantizer
                    .inspect_model(spec(VectorMetric::L2, 7), &damaged)
                    .is_err()
            );
        }
        let model = quantizer
            .open_model(spec(VectorMetric::L2, 7), &artifact)
            .unwrap();
        let page_artifact = model.encode_page(&values[..3]).unwrap();
        for offset in [18, 56, 144, page_artifact.len() - 1] {
            let mut damaged = page_artifact.clone();
            damaged[offset] ^= 1;
            assert!(model.inspect_page(&damaged).is_err());
        }
        let page = model.open_page(&page_artifact).unwrap();
        let query = model.prepare_query(&values[0], &mut budget(0)).unwrap();
        assert_eq!(
            page.estimate(&query, 0, &mut budget(0)).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );

        let other_quantizer = SegmentedRaBitQ4::new();
        let mut other_source = Vectors {
            values: values.clone(),
            count_adjustment: 0,
        };
        let other_artifact = other_quantizer
            .train_model(spec(VectorMetric::L2, 8), &mut other_source)
            .unwrap();
        let other_model = other_quantizer
            .open_model(spec(VectorMetric::L2, 8), &other_artifact)
            .unwrap();
        assert!(other_model.open_page(&page_artifact).is_err());
        let codes = model.fixed_width_codes().unwrap();
        let mut code = vec![0_u8; codes.code_shape().unwrap().code_bytes_per_vector as usize];
        codes.encode_code(&values[0], &mut code).unwrap();
        let other_query = other_model
            .prepare_query(&values[0], &mut budget(0))
            .unwrap();
        assert!(
            codes
                .estimate_code(&other_query, &code, &mut budget(1))
                .is_err()
        );
        let other_page_artifact = other_model.encode_page(&values[..3]).unwrap();
        let other_page = other_model.open_page(&other_page_artifact).unwrap();
        assert!(other_page.estimate(&query, 0, &mut budget(1)).is_err());
    }

    #[test]
    fn memory_contracts_cover_retained_artifacts() {
        for quantizer in quantizers() {
            let values = vectors();
            let input = VectorQuantizationInput::from_vectors(&values).unwrap();
            let train_memory = quantizer
                .train_memory(spec(VectorMetric::L2, 7), input)
                .unwrap();
            let mut source = Vectors {
                values: values.clone(),
                count_adjustment: 0,
            };
            let artifact = quantizer
                .train_model(spec(VectorMetric::L2, 7), &mut source)
                .unwrap();
            assert_eq!(train_memory.retained_bytes, artifact.len() as u64);
            let open_memory = quantizer
                .open_model_memory(spec(VectorMetric::L2, 7), &artifact)
                .unwrap();
            let model = quantizer
                .open_model(spec(VectorMetric::L2, 7), &artifact)
                .unwrap();
            assert!(model.resident_memory_bytes().unwrap() <= open_memory.retained_bytes);
            let page_memory = model.page_build_memory(input).unwrap();
            let page_artifact = model.encode_page(&values).unwrap();
            assert_eq!(page_memory.retained_bytes, page_artifact.len() as u64);
            let page_open_memory = model.open_page_memory(&page_artifact).unwrap();
            let page = model.open_page(&page_artifact).unwrap();
            assert!(page.resident_memory_bytes().unwrap() <= page_open_memory.retained_bytes);
        }
    }

    #[test]
    fn automatic_kernel_is_bit_exact_for_shared_model_pages() {
        let values = vectors();
        for (portable, automatic) in [
            (
                Box::new(SegmentedRaBitQ4::new()) as Box<dyn SegmentedVectorQuantizer>,
                Box::new(SegmentedRaBitQ4::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )) as Box<dyn SegmentedVectorQuantizer>,
            ),
            (
                Box::new(SegmentedRaBitQ7::new()) as Box<dyn SegmentedVectorQuantizer>,
                Box::new(SegmentedRaBitQ7::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )) as Box<dyn SegmentedVectorQuantizer>,
            ),
        ] {
            let spec = spec(VectorMetric::Cosine, 7);
            let mut source = Vectors {
                values: values.clone(),
                count_adjustment: 0,
            };
            let artifact = portable.train_model(spec, &mut source).unwrap();
            let portable_model = portable.open_model(spec, &artifact).unwrap();
            let automatic_model = automatic.open_model(spec, &artifact).unwrap();
            let page_artifact = portable_model.encode_page(&values).unwrap();
            let portable_page = portable_model.open_page(&page_artifact).unwrap();
            let automatic_page = automatic_model.open_page(&page_artifact).unwrap();
            let query = portable_model
                .prepare_query(&values[4], &mut budget(0))
                .unwrap();
            for ordinal in 0..values.len() as u64 {
                assert_eq!(
                    portable_page
                        .estimate(&query, ordinal, &mut budget(1))
                        .unwrap(),
                    automatic_page
                        .estimate(&query, ordinal, &mut budget(1))
                        .unwrap()
                );
            }
        }
    }

    #[test]
    fn model_and_page_have_frozen_cross_architecture_digests() {
        let values = vectors();
        let mut digests = Vec::new();
        for quantizer in quantizers() {
            let mut source = Vectors {
                values: values.clone(),
                count_adjustment: 0,
            };
            let model_artifact = quantizer
                .train_model(spec(VectorMetric::L2, 7), &mut source)
                .unwrap();
            let model = quantizer
                .open_model(spec(VectorMetric::L2, 7), &model_artifact)
                .unwrap();
            let page_artifact = model.encode_page(&values[..5]).unwrap();
            digests.push((
                blake3::hash(&model_artifact).to_hex().to_string(),
                blake3::hash(&page_artifact).to_hex().to_string(),
            ));
        }
        assert_eq!(
            digests,
            [
                (
                    "c2df3f42bcc4ef16b792ff0565f56c56fadb1733acb022e229582d53118f9044".into(),
                    "b01faa16d4899520ea61014bc028e096b32d31282d076b00f02ee9e592a61fc7".into(),
                ),
                (
                    "ba0419cbc430ace22072880af7a8db9f0022682f890f14a1dd8485faffa84f9d".into(),
                    "4e52d07ae1831bd94436a2f3785445811fa28351c28a395c4bc19c3a6218eae4".into(),
                ),
            ]
        );
    }
}
