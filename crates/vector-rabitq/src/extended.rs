use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::quantization::{
    PreparedQuantizedQuery, QuantizedArtifactShape, QuantizedDistanceEstimate, QuantizedVectorSet,
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerCapabilities,
    VectorQuantizerIdentity,
};
use cognivium_types::ProviderId;
use cognivium_vector_rabitq_kernel::QueryKernel;

use crate::math::FACTOR_BYTES;
use crate::{bitplanes, extended_format, extended_math, math, transform};

#[derive(Debug)]
struct ExtendedRaBitQ {
    bits: u8,
    identity: VectorQuantizerIdentity,
    kernel_policy: RaBitQKernelPolicy,
}

impl ExtendedRaBitQ {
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
        let capabilities = self.capabilities().validate()?;
        if !capabilities.supports(spec.metric) {
            return Err(contract(
                "extended RaBitQ does not support the requested metric",
            ));
        }
        if !matches!(self.bits, 4 | 7) {
            return Err(contract("unsupported extended RaBitQ bit width"));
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
        let padded = u64::try_from(transform::padded_dimension(spec.dimension as usize)?)
            .map_err(|_| memory_limit())?;
        let artifact = artifact_bytes(spec, self.bits, input.vector_count)?;
        let records = record_payload_bytes(padded, self.bits, input.vector_count)?;
        let scratch = padded
            .checked_mul(72)
            .and_then(|value| value.checked_add(u64::from(spec.dimension) * 4))
            .and_then(|value| value.checked_add(records))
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
                    return Err(numeric("extended centroid accumulation overflows"));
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
            .map(|sum| finite_f32(sum / denominator, "extended centroid overflows"))
            .collect::<Result<Vec<_>>>()?;
        let code_bytes = bitplanes::encoded_bytes(padded, self.bits)?;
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
            let factors =
                extended_math::encode(spec.metric, &rotated, &centroid, self.bits, &mut code)?;
            extended_format::append_record(&mut records, &code, factors);
        }
        extended_format::encode(
            spec,
            self.bits,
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
        extended_format::inspect(spec, self.bits, artifact).map(|layout| layout.shape)
    }

    fn open_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let layout = extended_format::inspect(spec, self.bits, artifact)?;
        let copied_metadata = u64::from(layout.shape.padded_dimension)
            .checked_mul(4)
            .and_then(|value| value.checked_add(u64::from(layout.shape.padded_dimension) / 2))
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
        let layout = extended_format::inspect(spec, self.bits, artifact)?;
        let centroid = extended_format::centroid(artifact, &layout)?;
        let flips = artifact[layout.flips.clone()].to_vec();
        let set = ExtendedRaBitQSet {
            identity: self.identity.clone(),
            spec,
            artifact: artifact.to_vec(),
            layout,
            centroid,
            flips,
            kernel: self.kernel_policy.selected_kernel(),
        };
        set.verify()?;
        Ok(Box::new(set))
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum RaBitQKernelPolicy {
    #[default]
    Portable,
    Auto,
}

impl RaBitQKernelPolicy {
    #[must_use]
    pub fn selected_kernel(self) -> QueryKernel {
        match self {
            Self::Portable => QueryKernel::portable(),
            Self::Auto => cognivium_vector_rabitq_kernel::auto_kernel(),
        }
    }

    #[must_use]
    pub fn selected_kernel_name(self) -> &'static str {
        self.selected_kernel().as_str()
    }
}

macro_rules! fixed_quantizer {
    ($name:ident, $bits:literal, $provider:literal, $implementation:literal) => {
        #[derive(Debug)]
        pub struct $name(ExtendedRaBitQ);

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
                Self(ExtendedRaBitQ::new(
                    $bits,
                    $provider,
                    $implementation,
                    kernel_policy,
                ))
            }
        }

        impl VectorQuantizer for $name {
            fn identity(&self) -> &VectorQuantizerIdentity {
                &self.0.identity
            }
            fn capabilities(&self) -> VectorQuantizerCapabilities {
                self.0.capabilities()
            }
            fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
                self.0.validate(spec)
            }
            fn build_memory(
                &self,
                spec: VectorQuantizationSpec,
                input: VectorQuantizationInput,
            ) -> Result<IndexMemoryEstimate> {
                self.0.build_memory(spec, input)
            }
            fn build(&self, spec: VectorQuantizationSpec, vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
                self.0.build(spec, vectors)
            }
            fn inspect(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<QuantizedArtifactShape> {
                self.0.inspect(spec, artifact)
            }
            fn open_memory(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<IndexMemoryEstimate> {
                self.0.open_memory(spec, artifact)
            }
            fn open(
                &self,
                spec: VectorQuantizationSpec,
                artifact: &[u8],
            ) -> Result<Box<dyn QuantizedVectorSet>> {
                self.0.open(spec, artifact)
            }
        }
    };
}

fixed_quantizer!(
    PortableRaBitQ4,
    4,
    "builtin.vector.rabitq4",
    "portable-fht-kac-rabitq4-v1"
);
fixed_quantizer!(
    PortableRaBitQ7,
    7,
    "builtin.vector.rabitq7",
    "portable-fht-kac-rabitq7-v1"
);

#[derive(Debug)]
struct ExtendedRaBitQSet {
    identity: VectorQuantizerIdentity,
    spec: VectorQuantizationSpec,
    artifact: Vec<u8>,
    layout: extended_format::Layout,
    centroid: Vec<f32>,
    flips: Vec<u8>,
    kernel: QueryKernel,
}

impl QuantizedVectorSet for ExtendedRaBitQSet {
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
        let (code, factors) = extended_format::record(&self.artifact, &self.layout, vector_index)?;
        let (estimate, uncertainty) = extended_math::estimate(
            &values,
            code,
            self.layout.bits,
            self.kernel,
            factors,
            query_add,
            query_error,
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
        let layout = extended_format::inspect(self.spec, self.layout.bits, &self.artifact)?;
        if layout.shape != self.layout.shape
            || extended_format::centroid(&self.artifact, &layout)? != self.centroid
            || self.artifact[layout.flips] != self.flips
        {
            return Err(StableError::new(
                "RABITQ_EXTENDED_ARTIFACT_CORRUPT",
                "opened extended state disagrees with its artifact",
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

fn artifact_bytes(spec: VectorQuantizationSpec, bits: u8, vector_count: u64) -> Result<u64> {
    let padded = u64::try_from(transform::padded_dimension(spec.dimension as usize)?)
        .map_err(|_| memory_limit())?;
    let centroid = padded.checked_mul(4).ok_or_else(memory_limit)?;
    let flips = padded.checked_div(2).ok_or_else(memory_limit)?;
    let records = record_payload_bytes(padded, bits, vector_count)?;
    144_u64
        .checked_add(centroid)
        .and_then(|value| value.checked_add(flips))
        .and_then(|value| value.checked_add(records))
        .ok_or_else(memory_limit)
}

fn record_payload_bytes(padded: u64, bits: u8, vector_count: u64) -> Result<u64> {
    vector_count
        .checked_mul(
            padded
                .checked_div(8)
                .and_then(|value| value.checked_mul(u64::from(bits)))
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

    fn quantizers() -> Vec<Box<dyn VectorQuantizer>> {
        vec![
            Box::new(PortableRaBitQ4::new()),
            Box::new(PortableRaBitQ7::new()),
        ]
    }

    #[test]
    fn both_widths_build_open_estimate_and_isolate_identity() {
        let vectors = vec![
            (0..65).map(|index| index as f32 / 65.0).collect(),
            (0..65).map(|index| (64 - index) as f32 / 65.0).collect(),
            vec![0.25; 65],
        ];
        for metric in [VectorMetric::L2, VectorMetric::Cosine] {
            let spec = spec(metric, 65);
            for quantizer in quantizers() {
                let artifact = quantizer.build(spec, &vectors).unwrap();
                let shape = quantizer.inspect(spec, &artifact).unwrap();
                assert_eq!(shape.vector_count, 3);
                assert_eq!(shape.padded_dimension, 128);
                assert_eq!(
                    shape.code_bytes_per_vector,
                    shape.padded_dimension / 8
                        * u32::from(quantizer.capabilities().bits_per_dimension)
                );
                let opened = quantizer.open(spec, &artifact).unwrap();
                let query = opened.prepare_query(&vectors[0], &mut budget(0)).unwrap();
                let estimates = (0..3)
                    .map(|index| opened.estimate(&query, index, &mut budget(1)).unwrap())
                    .collect::<Vec<_>>();
                assert!(estimates.iter().all(|value| value.estimate.is_finite()));
                opened.verify().unwrap();
            }
        }
        let four = PortableRaBitQ4::new();
        let seven = PortableRaBitQ7::new();
        let spec = spec(VectorMetric::L2, 65);
        let artifact = four.build(spec, &vectors).unwrap();
        assert!(seven.open(spec, &artifact).is_err());
    }

    #[test]
    fn automatic_kernel_is_bit_exact_through_the_quantizer_contract() {
        let vectors = (0..17)
            .map(|row| {
                (0..129)
                    .map(|column| {
                        (((row + 3) * (column + 11)) as f32 * 0.017).sin()
                            + (column as f32 * 0.003).cos()
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let spec = spec(VectorMetric::Cosine, 129);
        for (portable, automatic) in [
            (
                Box::new(PortableRaBitQ4::new()) as Box<dyn VectorQuantizer>,
                Box::new(PortableRaBitQ4::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )) as Box<dyn VectorQuantizer>,
            ),
            (
                Box::new(PortableRaBitQ7::new()) as Box<dyn VectorQuantizer>,
                Box::new(PortableRaBitQ7::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )) as Box<dyn VectorQuantizer>,
            ),
        ] {
            let artifact = portable.build(spec, &vectors).unwrap();
            let portable_set = portable.open(spec, &artifact).unwrap();
            let automatic_set = automatic.open(spec, &artifact).unwrap();
            for query_vector in [&vectors[0], &vectors[8], &vectors[16]] {
                let query = portable_set
                    .prepare_query(query_vector, &mut budget(0))
                    .unwrap();
                for vector_index in 0..vectors.len() as u64 {
                    let portable_estimate = portable_set
                        .estimate(&query, vector_index, &mut budget(1))
                        .unwrap();
                    let automatic_estimate = automatic_set
                        .estimate(&query, vector_index, &mut budget(1))
                        .unwrap();
                    assert_eq!(automatic_estimate, portable_estimate);
                }
            }
        }
    }

    #[test]
    fn memory_corruption_budget_and_unsupported_metrics_fail_closed() {
        for quantizer in quantizers() {
            let l2_spec = spec(VectorMetric::L2, 64);
            let vectors = vec![vec![1.0; 64], vec![2.0; 64]];
            let estimate = quantizer
                .build_memory(
                    l2_spec,
                    VectorQuantizationInput {
                        vector_count: 2,
                        vector_elements: 128,
                    },
                )
                .unwrap();
            let artifact = quantizer.build(l2_spec, &vectors).unwrap();
            assert_eq!(estimate.retained_bytes, artifact.len() as u64);
            assert!(estimate.peak_bytes > estimate.retained_bytes);
            let mut corrupt = artifact.clone();
            let last = corrupt.len() - 1;
            corrupt[last] ^= 1;
            assert!(quantizer.inspect(l2_spec, &corrupt).is_err());
            let opened = quantizer.open(l2_spec, &artifact).unwrap();
            let query = opened.prepare_query(&vectors[0], &mut budget(0)).unwrap();
            assert_eq!(
                opened.estimate(&query, 0, &mut budget(0)).unwrap_err().code,
                "BUDGET_EXCEEDED"
            );
            for metric in [
                VectorMetric::L2Squared,
                VectorMetric::InnerProduct,
                VectorMetric::Poincare,
                VectorMetric::Lorentz,
            ] {
                assert!(quantizer.validate(spec(metric, 64)).is_err());
            }
        }
    }

    #[test]
    fn portable_artifacts_have_frozen_cross_architecture_digests() {
        let vectors = vec![
            (0..64)
                .map(|index| if index % 3 == 0 { 1.0 } else { -1.0 })
                .collect(),
            (0..64)
                .map(|index| if index % 5 == 0 { 2.0 } else { 0.0 })
                .collect(),
        ];
        let digests = quantizers()
            .into_iter()
            .map(|quantizer| {
                let artifact = quantizer
                    .build(spec(VectorMetric::L2, 64), &vectors)
                    .unwrap();
                blake3::hash(&artifact).to_hex().to_string()
            })
            .collect::<Vec<_>>();
        assert_eq!(
            digests,
            [
                "c463268df2f71d46d9277f0eecfc0ef28e13a1429c5c34721cd7fe699887bdf0",
                "22fc97ad33d9e5342e451063180088219be64fb45d97a098ed90788d5e2e2403",
            ]
        );
    }

    #[test]
    fn every_artifact_section_and_cross_provider_query_fail_closed() {
        let quantizer = PortableRaBitQ4::new();
        let spec = spec(VectorMetric::L2, 65);
        let vectors = vec![vec![0.25; 65], vec![0.75; 65]];
        let artifact = quantizer.build(spec, &vectors).unwrap();
        let layout = extended_format::inspect(spec, 4, &artifact).unwrap();
        for offset in [
            18,
            layout.centroid.start,
            layout.flips.start,
            layout.records.start,
        ] {
            let mut corrupt = artifact.clone();
            corrupt[offset] ^= 1;
            assert_eq!(
                quantizer.inspect(spec, &corrupt).unwrap_err().code,
                "RABITQ_EXTENDED_ARTIFACT_CORRUPT"
            );
        }

        let seven = PortableRaBitQ7::new();
        let seven_artifact = seven.build(spec, &vectors).unwrap();
        let seven_set = seven.open(spec, &seven_artifact).unwrap();
        let four_set = quantizer.open(spec, &artifact).unwrap();
        let four_query = four_set.prepare_query(&vectors[0], &mut budget(0)).unwrap();
        assert_eq!(
            seven_set
                .estimate(&four_query, 0, &mut budget(1))
                .unwrap_err()
                .code,
            "RABITQ_CONTRACT"
        );
    }

    #[test]
    fn empty_corpus_is_a_valid_portable_artifact() {
        for quantizer in quantizers() {
            let spec = spec(VectorMetric::L2, 64);
            let artifact = quantizer.build(spec, &[]).unwrap();
            let set = quantizer.open(spec, &artifact).unwrap();
            assert_eq!(set.shape().vector_count, 0);
            set.verify().unwrap();
        }
    }
}
