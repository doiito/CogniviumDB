#![forbid(unsafe_code)]

//! Portable product-quantization providers for bounded candidate generation.
//! Exact FP32 vectors remain authoritative for final ranking.

mod binary;
mod binary_format;
mod config;
mod format;
mod kmeans;
mod model;
mod opq;
mod sampling;

use std::sync::Arc;

use cognivium_common::Result;
use cognivium_index_api::FormatVersion;
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_add, checked_mul};
use cognivium_index_api::quantization::{
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizer, VectorQuantizerCapabilities,
    VectorQuantizerIdentity, VectorQuantizerRegistry,
};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedQuantizationModelShape, SegmentedVectorQuantizationModel,
    SegmentedVectorQuantizer,
};
use cognivium_types::ProviderId;
use cognivium_vector_quantizer_adapter::SegmentedWholeVectorQuantizer;

use crate::config::{
    Algorithm, CENTROID_COUNT, code_bytes_for, codebook_elements_for, padded_dimension_for,
    training_sample_limit, validate_pq_spec,
};

pub use binary::SegmentedBinary;

#[derive(Debug)]
struct ProductProvider {
    algorithm: Algorithm,
    identity: VectorQuantizerIdentity,
}

impl ProductProvider {
    fn new(algorithm: Algorithm, provider: &str, implementation: &str) -> Self {
        Self {
            algorithm,
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse(provider).expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: implementation.into(),
            },
        }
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
        validate_pq_spec(spec)
    }

    fn fixed_width_code_bytes_bound(&self, spec: VectorQuantizationSpec) -> Result<u32> {
        self.validate(spec)?;
        code_bytes_for(self.algorithm, spec)
    }

    fn train_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        model::validate_input(spec, input)?;
        let sample_count = training_sample_limit(spec, input.vector_count)?;
        let padded = u64::from(padded_dimension_for(self.algorithm, spec.dimension)?);
        let sample_elements = checked_mul(sample_count, padded)?;
        let codebook_elements = codebook_elements_for(self.algorithm, spec)?;
        let rotation_elements = if self.algorithm == Algorithm::Opq8 {
            opq::rotation_elements(spec)?
        } else {
            0
        };
        let clusters = checked_mul(
            u64::from(code_bytes_for(self.algorithm, spec)?),
            u64::from(CENTROID_COUNT),
        )?;
        let artifact = checked_add(
            format::MODEL_HEADER_BYTES as u64,
            checked_mul(checked_add(codebook_elements, rotation_elements)?, 4)?,
        )?;
        let mut peak = MemoryEstimator::new();
        peak.add_allocation(checked_mul(sample_elements, 4)?)?;
        peak.add_product(sample_count, 64)?;
        peak.add_allocation(checked_mul(codebook_elements, 4)?)?;
        peak.add_allocation(checked_mul(codebook_elements, 8)?)?;
        peak.add_allocation(checked_mul(clusters, 8)?)?;
        if self.algorithm == Algorithm::Opq8 {
            peak.add_allocation(checked_mul(sample_elements, 8)?)?;
            peak.add_allocation(checked_mul(rotation_elements, 8)?)?;
            peak.add_allocation(checked_mul(padded, 48 * 8)?)?;
        }
        peak.add_allocation(artifact)?;
        IndexMemoryEstimate::new(peak.bytes(), artifact)
    }

    fn train_model(
        &self,
        spec: VectorQuantizationSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        model::validate_input(spec, source.shape())?;
        let sample = sampling::collect(self.algorithm, spec, source)?;
        let (rotation, codebooks) = if self.algorithm == Algorithm::Opq8 {
            opq::train(spec, &sample.values)?
        } else {
            (
                Vec::new(),
                kmeans::train(self.algorithm, spec, &sample.values)?,
            )
        };
        format::encode_model(
            spec,
            format::ModelEncoding {
                algorithm: self.algorithm,
                training_vector_count: sample.training_vector_count,
                sampled_vector_count: sample.values.len() as u64,
                sample_digest: sample.digest,
                codebooks: &codebooks,
                rotation: &rotation,
            },
        )
    }

    fn inspect_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<SegmentedQuantizationModelShape> {
        self.validate(spec)?;
        format::inspect_model(spec, self.algorithm, artifact).map(|layout| layout.shape)
    }

    fn open_model_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        model::open_memory(self.algorithm, spec, artifact)
    }

    fn open_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
        self.validate(spec)?;
        model::ProductQuantizationModel::open(self.identity.clone(), self.algorithm, spec, artifact)
            .map(|model| Box::new(model) as Box<dyn SegmentedVectorQuantizationModel>)
    }
}

macro_rules! product_provider {
    ($name:ident, $algorithm:expr, $provider:literal, $implementation:literal) => {
        #[derive(Debug)]
        pub struct $name(ProductProvider);

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $name {
            pub fn new() -> Self {
                Self(ProductProvider::new($algorithm, $provider, $implementation))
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
                self.0.fixed_width_code_bytes_bound(spec)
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

// Portable 8-bit product quantization with twelve-dimensional subspaces.
product_provider!(
    SegmentedPq8D12,
    Algorithm::Pq8,
    "builtin.vector.segmented-pq8-d12",
    "portable-pq8-d12-v1"
);

// Portable block-OPQ followed by PQ8 with twelve-dimensional subspaces.
product_provider!(
    SegmentedOpq8D12B48,
    Algorithm::Opq8,
    "builtin.vector.segmented-opq8-d12-b48",
    "portable-block-opq8-d12-b48-v1"
);

/// Register all product-quantization providers delivered by this crate.
///
/// The function is intentionally append-only: the registry rejects identity
/// replacement, so callers cannot silently change an opened artifact's codec.
pub fn register_builtins(
    registry: &cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry,
) -> Result<()> {
    registry.register(Arc::new(SegmentedPq8D12::new()))?;
    registry.register(Arc::new(SegmentedOpq8D12B48::new()))?;
    binary::register(registry)
}

/// Register whole-corpus adapters for resident quantized candidate graphs.
///
/// These adapters reuse the segmented model and fixed-code implementations;
/// they do not introduce a second product-quantization algorithm authority.
pub fn register_whole_builtins(registry: &VectorQuantizerRegistry) -> Result<()> {
    for quantizer in whole_builtins()? {
        registry.register(quantizer)?;
    }
    Ok(())
}

fn whole_builtins() -> Result<[Arc<dyn VectorQuantizer>; 3]> {
    Ok([
        whole(
            "builtin.vector.pq8-d12",
            "whole-portable-pq8-d12-v1",
            Arc::new(SegmentedPq8D12::new()),
        )?,
        whole(
            "builtin.vector.opq8-d12-b48",
            "whole-portable-block-opq8-d12-b48-v1",
            Arc::new(SegmentedOpq8D12B48::new()),
        )?,
        whole(
            "builtin.vector.binary",
            "whole-portable-centered-fht-sign-scale-binary-v1",
            Arc::new(SegmentedBinary::new()),
        )?,
    ])
}

fn whole(
    provider: &str,
    implementation: &str,
    segmented: Arc<dyn SegmentedVectorQuantizer>,
) -> Result<Arc<dyn VectorQuantizer>> {
    SegmentedWholeVectorQuantizer::new(
        VectorQuantizerIdentity {
            provider_id: ProviderId::parse(provider).expect("static provider ID is valid"),
            format: FormatVersion { major: 1, minor: 0 },
            implementation: implementation.into(),
        },
        segmented,
    )
    .map(|adapter| Arc::new(adapter) as Arc<dyn VectorQuantizer>)
}

#[cfg(test)]
mod tests;
