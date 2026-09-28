#![forbid(unsafe_code)]

//! Exact FP32 segmented candidate provider. It is a correctness baseline for
//! metrics that do not yet have a recall-certified approximate codec.

mod format;
mod model;

use cognivium_common::{Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::VectorNormalization;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::quantization::{
    VectorQuantizationInput, VectorQuantizationSpec, VectorQuantizerCapabilities,
    VectorQuantizerIdentity,
};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedQuantizationModelShape, SegmentedVectorQuantizationModel,
    SegmentedVectorQuantizer,
};
use cognivium_index_api::validate_persisted_vector;
use cognivium_types::ProviderId;

#[derive(Debug)]
pub struct SegmentedExactFp32 {
    identity: VectorQuantizerIdentity,
}

impl Default for SegmentedExactFp32 {
    fn default() -> Self {
        Self::new()
    }
}

impl SegmentedExactFp32 {
    pub fn new() -> Self {
        Self {
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse("builtin.vector.segmented-exact-fp32")
                    .expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "portable-exact-fp32-segmented-v1".into(),
            },
        }
    }
}

impl SegmentedVectorQuantizer for SegmentedExactFp32 {
    fn identity(&self) -> &VectorQuantizerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorQuantizerCapabilities {
        VectorQuantizerCapabilities {
            bits_per_dimension: 32,
            supports_l2: true,
            supports_l2_squared: true,
            supports_cosine: true,
            supports_inner_product: true,
            supports_poincare: true,
            supports_lorentz: true,
            reports_error_estimate: true,
            portable_artifact: true,
        }
    }

    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
        self.identity.validate()?;
        let capabilities = self.capabilities().validate()?;
        spec.validate()?;
        if !capabilities.supports(spec.metric) {
            return Err(contract("exact FP32 provider does not support this metric"));
        }
        format::code_bytes(spec)?;
        Ok(())
    }

    fn fixed_width_code_bytes_bound(&self, spec: VectorQuantizationSpec) -> Result<u32> {
        self.validate(spec)?;
        format::code_bytes(spec)
    }

    fn train_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        model::validate_input(spec, input)?;
        IndexMemoryEstimate::new(
            format::MODEL_HEADER_BYTES as u64,
            format::MODEL_HEADER_BYTES as u64,
        )
    }

    fn train_model(
        &self,
        spec: VectorQuantizationSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        model::validate_input(spec, source.shape())?;
        let metric = spec.metric_spec()?;
        let mut expected_ordinal = 0_u64;
        source.visit(&mut |ordinal, vector| {
            if ordinal != expected_ordinal || vector.len() != spec.dimension as usize {
                return Err(contract(
                    "exact FP32 training source is not contiguous or dimensioned",
                ));
            }
            validate_persisted_vector(metric, VectorNormalization::None, vector)
                .map_err(|error| StableError::new(error.code, error.message))?;
            expected_ordinal = expected_ordinal.checked_add(1).ok_or_else(memory_limit)?;
            Ok(())
        })?;
        if expected_ordinal != source.shape().vector_count {
            return Err(contract(
                "exact FP32 training source emitted the wrong count",
            ));
        }
        format::encode_model(spec, expected_ordinal)
    }

    fn inspect_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<SegmentedQuantizationModelShape> {
        self.validate(spec)?;
        format::inspect_model(spec, artifact)
    }

    fn open_model_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.inspect_model(spec, artifact)?;
        model::open_memory(artifact)
    }

    fn open_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
        self.validate(spec)?;
        model::ExactFp32Model::open(self.identity.clone(), spec, artifact)
            .map(|model| Box::new(model) as Box<dyn SegmentedVectorQuantizationModel>)
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_EXACT_FP32_CONTRACT", message)
}

fn memory_limit() -> StableError {
    StableError::new("VECTOR_EXACT_FP32_MEMORY_LIMIT", "training count overflows")
}

#[cfg(test)]
mod tests;
