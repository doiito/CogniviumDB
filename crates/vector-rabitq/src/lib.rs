#![forbid(unsafe_code)]

//! Portable RaBitQ 1-bit and Extended 4/7-bit quantization.
//!
//! The scalar implementation is the semantic oracle on every supported CPU.
//! It uses deterministic FHT/Kac rotation, centered sign codes and per-vector
//! distance/error factors. Extended formats add deterministic magnitude codes
//! in canonical bit planes. Approximate results are intended for candidate
//! generation followed by exact FP32 reranking.

mod bitplanes;
mod extended;
mod extended_format;
mod extended_math;
mod format;
mod math;
mod segmented;
mod segmented_format;
mod transform;

pub use extended::{PortableRaBitQ4, PortableRaBitQ7, RaBitQKernelPolicy};
pub use segmented::{SegmentedRaBitQ4, SegmentedRaBitQ7};

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::quantization::{
    PreparedQuantizedQuery, QuantizedArtifactShape, QuantizedDistanceEstimate, QuantizedVectorSet,
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerCapabilities,
    VectorQuantizerIdentity,
};
use cognivium_types::ProviderId;

use crate::math::FACTOR_BYTES;

const PROVIDER_ID: &str = "builtin.vector.rabitq1";
const IMPLEMENTATION: &str = "portable-fht-kac-rabitq1-v1";

#[derive(Debug)]
pub struct PortableRaBitQ1 {
    identity: VectorQuantizerIdentity,
}

impl Default for PortableRaBitQ1 {
    fn default() -> Self {
        Self::new()
    }
}

impl PortableRaBitQ1 {
    pub fn new() -> Self {
        Self {
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse(PROVIDER_ID).expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: IMPLEMENTATION.into(),
            },
        }
    }
}

impl VectorQuantizer for PortableRaBitQ1 {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorQuantizerCapabilities {
        VectorQuantizerCapabilities {
            bits_per_dimension: 1,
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
        let capabilities = self.capabilities().validate()?;
        if !capabilities.supports(spec.metric) {
            return Err(contract("RaBitQ does not support the requested metric"));
        }
        transform::padded_dimension(spec.dimension as usize)?;
        Ok(())
    }

    fn build_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let expected_elements = input
            .vector_count
            .checked_mul(u64::from(spec.dimension))
            .ok_or_else(memory_limit)?;
        if input.vector_elements != expected_elements {
            return Err(contract(
                "quantization input shape does not match its dimension",
            ));
        }
        let artifact = artifact_bytes(spec, input.vector_count)?;
        let padded = u64::try_from(transform::padded_dimension(spec.dimension as usize)?)
            .map_err(|_| memory_limit())?;
        let record_payload = record_payload_bytes(padded, input.vector_count)?;
        let fixed_scratch = padded
            .checked_mul(16)
            .and_then(|value| value.checked_add(padded / 2))
            .ok_or_else(memory_limit)?;
        let scratch = fixed_scratch
            .checked_add(record_payload)
            .ok_or_else(memory_limit)?;
        IndexMemoryEstimate::new(
            artifact.checked_add(scratch).ok_or_else(memory_limit)?,
            artifact,
        )
    }

    fn build(&self, spec: VectorQuantizationSpec, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
        self.validate(spec)?;
        let dimension = spec.dimension as usize;
        let padded = transform::padded_dimension(dimension)?;
        let flips = transform::generate_flips(spec.build_seed, padded)?;
        let mut centroid_sum = vec![0.0_f64; padded];
        for vector in vectors {
            validate_vector(dimension, vector)?;
            let normalized = math::normalize_if_cosine(spec.metric, vector)?;
            let rotated = transform::rotate(&normalized, padded, &flips)?;
            for (sum, value) in centroid_sum.iter_mut().zip(rotated) {
                *sum += f64::from(value);
                if !sum.is_finite() {
                    return Err(numeric("centroid accumulation overflows"));
                }
            }
        }
        let denominator = if vectors.is_empty() {
            1.0
        } else {
            vectors.len() as f64
        };
        let centroid = centroid_sum
            .into_iter()
            .map(|sum| finite_f32(sum / denominator, "centroid overflows"))
            .collect::<Result<Vec<_>>>()?;
        let code_bytes = padded / 8;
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
            let normalized = math::normalize_if_cosine(spec.metric, vector)?;
            let rotated = transform::rotate(&normalized, padded, &flips)?;
            let factors = math::encode(spec.metric, &rotated, &centroid, &mut code)?;
            format::append_record(&mut records, &code, factors);
        }
        format::encode(
            spec,
            padded,
            &centroid,
            &flips,
            &records,
            u64::try_from(vectors.len()).map_err(|_| memory_limit())?,
        )
    }

    fn inspect(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<QuantizedArtifactShape> {
        self.validate(spec)?;
        format::inspect(spec, artifact).map(|layout| layout.shape)
    }

    fn open_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let layout = format::inspect(spec, artifact)?;
        let copied_metadata = u64::from(layout.shape.padded_dimension)
            .checked_mul(4)
            .and_then(|value| value.checked_add(u64::from(layout.shape.code_bytes_per_vector) * 4))
            .ok_or_else(memory_limit)?;
        let retained = u64::try_from(artifact.len())
            .map_err(|_| memory_limit())?
            .checked_add(copied_metadata)
            .ok_or_else(memory_limit)?;
        IndexMemoryEstimate::new(retained, retained)
    }

    fn open(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn QuantizedVectorSet>> {
        self.validate(spec)?;
        let layout = format::inspect(spec, artifact)?;
        let centroid = format::centroid(artifact, &layout)?;
        let flips = artifact[layout.flips.clone()].to_vec();
        let set = RaBitQ1Set {
            identity: self.identity.clone(),
            spec,
            artifact: artifact.to_vec(),
            layout,
            centroid,
            flips,
        };
        set.verify()?;
        Ok(Box::new(set))
    }
}

#[derive(Debug)]
struct RaBitQ1Set {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: format::Layout,
    centroid: Vec<f32>,
    flips: Vec<u8>,
}

impl QuantizedVectorSet for RaBitQ1Set {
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
        validate_vector(self.spec.dimension as usize, query)?;
        let normalized = math::normalize_if_cosine(self.spec.metric, query)?;
        let rotated = transform::rotate(
            &normalized,
            self.layout.shape.padded_dimension as usize,
            &self.flips,
        )?;
        let (query_add, query_error) =
            math::query_terms(self.spec.metric, &rotated, &self.centroid)?;
        let mut state = Vec::with_capacity(rotated.len() * 4 + 8);
        for value in rotated {
            state.extend_from_slice(&value.to_bits().to_le_bytes());
        }
        state.extend_from_slice(&query_add.to_bits().to_le_bytes());
        state.extend_from_slice(&query_error.to_bits().to_le_bytes());
        PreparedQuantizedQuery::new(&self.identity, self.spec.dimension, state)
    }

    fn estimate(
        &self,
        query: &PreparedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate> {
        validate_prepared(&self.identity, self.spec, query, self.centroid.len())?;
        budget.consume_candidates(1)?;
        let (values, query_add, query_error) = decode_query(query.state(), self.centroid.len())?;
        let (code, factors) = format::record(&self.artifact, &self.layout, vector_index)?;
        let (estimate, uncertainty) =
            math::estimate(&values, code, factors, query_add, query_error)?;
        QuantizedDistanceEstimate {
            estimate,
            estimated_absolute_error: Some(uncertainty),
            // The 1.9 multiplier is a probabilistic error model, not a proof.
            proven_lower_bound: None,
        }
        .validate()
    }

    fn verify(&self) -> Result<()> {
        self.identity.validate()?;
        let layout = format::inspect(self.spec, &self.artifact)?;
        if layout.shape != self.layout.shape
            || format::centroid(&self.artifact, &layout)? != self.centroid
            || self.artifact[layout.flips] != self.flips
        {
            return Err(StableError::new(
                "RABITQ_ARTIFACT_CORRUPT",
                "opened quantized state disagrees with its artifact",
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

fn validate_prepared(
    identity: &VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    query: &PreparedQuantizedQuery,
    padded: usize,
) -> Result<()> {
    let expected = padded
        .checked_mul(4)
        .and_then(|value| value.checked_add(8))
        .ok_or_else(memory_limit)?;
    if query.provider_id != identity.provider_id
        || query.format != identity.format
        || query.dimension != spec.dimension
        || query.state().len() != expected
    {
        return Err(contract(
            "prepared query belongs to another quantizer or shape",
        ));
    }
    Ok(())
}

fn decode_query(bytes: &[u8], padded: usize) -> Result<(Vec<f32>, f32, f32)> {
    let vector_bytes = padded.checked_mul(4).ok_or_else(memory_limit)?;
    if bytes.len() != vector_bytes + 8 {
        return Err(contract("prepared query state is malformed"));
    }
    let mut values = Vec::with_capacity(padded);
    for chunk in bytes[..vector_bytes].as_chunks::<4>().0 {
        values.push(f32::from_bits(u32::from_le_bytes(*chunk)));
    }
    let query_add = f32::from_bits(u32::from_le_bytes(
        bytes[vector_bytes..vector_bytes + 4]
            .try_into()
            .map_err(|_| contract("prepared query is malformed"))?,
    ));
    let query_error = f32::from_bits(u32::from_le_bytes(
        bytes[vector_bytes + 4..]
            .try_into()
            .map_err(|_| contract("prepared query is malformed"))?,
    ));
    if values.iter().any(|value| !value.is_finite())
        || !query_add.is_finite()
        || !query_error.is_finite()
        || query_error < 0.0
    {
        return Err(contract("prepared query contains invalid numeric values"));
    }
    Ok((values, query_add, query_error))
}

fn artifact_bytes(spec: VectorQuantizationSpec, vector_count: u64) -> Result<u64> {
    let padded = u64::try_from(transform::padded_dimension(spec.dimension as usize)?)
        .map_err(|_| memory_limit())?;
    let centroid = padded.checked_mul(4).ok_or_else(memory_limit)?;
    let flips = padded.checked_div(2).ok_or_else(memory_limit)?;
    let records = record_payload_bytes(padded, vector_count)?;
    136_u64
        .checked_add(centroid)
        .and_then(|value| value.checked_add(flips))
        .and_then(|value| value.checked_add(records))
        .ok_or_else(memory_limit)
}

fn record_payload_bytes(padded: u64, vector_count: u64) -> Result<u64> {
    vector_count
        .checked_mul(
            padded
                .checked_div(8)
                .and_then(|value| value.checked_add(FACTOR_BYTES as u64))
                .ok_or_else(memory_limit)?,
        )
        .ok_or_else(memory_limit)
}

fn validate_vector(dimension: usize, vector: &[f32]) -> Result<()> {
    if vector.len() != dimension || vector.iter().any(|value| !value.is_finite()) {
        return Err(contract(
            "vector dimension must match and all values must be finite",
        ));
    }
    Ok(())
}

fn finite_f32(value: f64, message: &'static str) -> Result<f32> {
    let value = value as f32;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(numeric(message))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_CONTRACT", message)
}

fn numeric(message: impl Into<String>) -> StableError {
    StableError::new("RABITQ_NUMERIC", message)
}

fn memory_limit() -> StableError {
    StableError::new(
        "RABITQ_MEMORY_LIMIT",
        "RaBitQ memory or artifact size exceeds supported limits",
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_index_api::VectorMetric;

    use super::*;

    fn spec(metric: VectorMetric, dimension: u32) -> VectorQuantizationSpec {
        VectorQuantizationSpec {
            dimension,
            metric,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: 0x5eed,
        }
    }

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(candidates, 0, Deadline::after(Duration::from_secs(5)))
    }

    #[test]
    fn builds_opens_and_estimates_both_metrics() {
        let quantizer = PortableRaBitQ1::new();
        for metric in [VectorMetric::L2, VectorMetric::Cosine] {
            let vectors = vec![
                (0..65).map(|index| index as f32 / 65.0).collect(),
                (0..65).map(|index| (64 - index) as f32 / 65.0).collect(),
                vec![0.25; 65],
            ];
            let spec = spec(metric, 65);
            let artifact = quantizer.build(spec, &vectors).unwrap();
            let shape = quantizer.inspect(spec, &artifact).unwrap();
            assert_eq!(shape.vector_count, 3);
            assert_eq!(shape.padded_dimension, 128);
            assert!(artifact.len() < vectors.len() * 65 * 4 + 2_000);
            let opened = quantizer.open(spec, &artifact).unwrap();
            let mut prepare_budget = budget(0);
            let query = opened
                .prepare_query(&vectors[0], &mut prepare_budget)
                .unwrap();
            let mut estimate_budget = budget(3);
            let estimates = (0..3)
                .map(|index| {
                    opened
                        .estimate(&query, index, &mut estimate_budget)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            assert!(estimates.iter().all(|value| value.estimate.is_finite()));
            assert_eq!(estimate_budget.remaining_candidates(), 0);
            opened.verify().unwrap();
        }
    }

    #[test]
    fn corruption_wrong_spec_and_budget_fail_closed() {
        let quantizer = PortableRaBitQ1::new();
        let spec = spec(VectorMetric::L2, 64);
        let vectors = vec![vec![1.0; 64], vec![2.0; 64]];
        let artifact = quantizer.build(spec, &vectors).unwrap();
        let mut corrupt = artifact.clone();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 1;
        assert_eq!(
            quantizer.inspect(spec, &corrupt).unwrap_err().code,
            "RABITQ_ARTIFACT_CORRUPT"
        );
        let wrong = VectorQuantizationSpec {
            build_seed: spec.build_seed + 1,
            ..spec
        };
        assert!(quantizer.open(wrong, &artifact).is_err());
        let opened = quantizer.open(spec, &artifact).unwrap();
        let query = opened.prepare_query(&vectors[0], &mut budget(0)).unwrap();
        assert_eq!(
            opened.estimate(&query, 0, &mut budget(0)).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
    }

    #[test]
    fn cosine_rejects_zero_vectors_and_l2_accepts_them() {
        let quantizer = PortableRaBitQ1::new();
        let zero = vec![vec![0.0; 64]];
        assert!(
            quantizer
                .build(spec(VectorMetric::Cosine, 64), &zero)
                .is_err()
        );
        quantizer.build(spec(VectorMetric::L2, 64), &zero).unwrap();
    }

    #[test]
    fn unsupported_metrics_are_rejected_before_build_or_memory_admission() {
        let quantizer = PortableRaBitQ1::new();
        for metric in [
            VectorMetric::L2Squared,
            VectorMetric::InnerProduct,
            VectorMetric::Poincare,
            VectorMetric::Lorentz,
        ] {
            let spec = spec(metric, 64);
            assert_eq!(
                quantizer.validate(spec).unwrap_err().code,
                "RABITQ_CONTRACT"
            );
            assert!(
                quantizer
                    .build_memory(
                        spec,
                        VectorQuantizationInput {
                            vector_count: 1,
                            vector_elements: 64,
                        },
                    )
                    .is_err()
            );
        }
    }

    #[test]
    fn memory_contract_matches_artifact_size() {
        let quantizer = PortableRaBitQ1::new();
        let spec = spec(VectorMetric::L2, 768);
        let input = VectorQuantizationInput {
            vector_count: 10,
            vector_elements: 7_680,
        };
        let estimate = quantizer.build_memory(spec, input).unwrap();
        let artifact = quantizer.build(spec, &vec![vec![1.0; 768]; 10]).unwrap();
        assert_eq!(estimate.retained_bytes, artifact.len() as u64);
        assert!(artifact.capacity() as u64 <= estimate.retained_bytes);
        assert!(estimate.peak_bytes > estimate.retained_bytes);
    }

    #[test]
    fn portable_artifact_has_a_cross_architecture_golden_digest() {
        let quantizer = PortableRaBitQ1::new();
        let vectors = vec![
            (0..64)
                .map(|index| if index % 3 == 0 { 1.0 } else { -1.0 })
                .collect(),
            (0..64)
                .map(|index| if index % 5 == 0 { 2.0 } else { 0.0 })
                .collect(),
        ];
        let artifact = quantizer
            .build(spec(VectorMetric::L2, 64), &vectors)
            .unwrap();
        assert_eq!(
            blake3::hash(&artifact).to_hex().as_str(),
            "600faa5d6423998bf2119998567f6e490623209c390665235c1ee0b2f0042521"
        );
    }
}
