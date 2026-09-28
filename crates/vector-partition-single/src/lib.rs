#![forbid(unsafe_code)]

//! Metric-neutral single-partition provider used when correctness requires a
//! complete candidate scan but the six-file partitioned lifecycle is desired.

mod format;
mod locality;
mod model;

use cognivium_common::{Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::VectorNormalization;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::partitioning::{
    VectorPartitionModel, VectorPartitionModelShape, VectorPartitioner,
    VectorPartitionerCapabilities, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;
use cognivium_index_api::validate_persisted_vector;
use cognivium_types::ProviderId;

#[derive(Debug)]
pub struct PortableSinglePartitioner {
    identity: VectorPartitionerIdentity,
}

impl Default for PortableSinglePartitioner {
    fn default() -> Self {
        Self::new()
    }
}

impl PortableSinglePartitioner {
    pub fn new() -> Self {
        Self {
            identity: VectorPartitionerIdentity {
                provider_id: ProviderId::parse("builtin.vector.partition.single")
                    .expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "portable-metric-neutral-single-partition-v1".into(),
            },
        }
    }
}

impl VectorPartitioner for PortableSinglePartitioner {
    fn identity(&self) -> &VectorPartitionerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorPartitionerCapabilities {
        VectorPartitionerCapabilities {
            supports_l2: true,
            supports_cosine: true,
            supports_l2_squared: true,
            supports_inner_product: true,
            supports_poincare: true,
            supports_lorentz: true,
            portable_artifact: true,
            locality_key_bytes: 16,
        }
    }

    fn validate(&self, spec: &VectorPartitioningSpec) -> Result<()> {
        self.identity.validate()?;
        let capabilities = self.capabilities().validate()?;
        spec.clone().validate()?;
        if spec.partition_count != 1 || !capabilities.supports(spec.metric) {
            return Err(contract(
                "single-partition provider requires one supported partition",
            ));
        }
        Ok(())
    }

    fn assignment_candidate_work(&self, spec: &VectorPartitioningSpec) -> Result<usize> {
        self.validate(spec)?;
        Ok(1)
    }

    fn train_memory(
        &self,
        spec: &VectorPartitioningSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        validate_input(spec, input)?;
        IndexMemoryEstimate::new(format::ARTIFACT_BYTES as u64, format::ARTIFACT_BYTES as u64)
    }

    fn train_model(
        &self,
        spec: &VectorPartitioningSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        validate_input(spec, source.shape())?;
        let metric = spec.metric_spec()?;
        let mut expected_ordinal = 0_u64;
        source.visit(&mut |ordinal, vector| {
            if ordinal != expected_ordinal || vector.len() != spec.dimension as usize {
                return Err(contract(
                    "single-partition training source is not contiguous or dimensioned",
                ));
            }
            validate_persisted_vector(metric, VectorNormalization::None, vector)
                .map_err(|error| StableError::new(error.code, error.message))?;
            expected_ordinal = expected_ordinal
                .checked_add(1)
                .ok_or_else(|| limit("training source count overflows"))?;
            Ok(())
        })?;
        if expected_ordinal != source.shape().vector_count {
            return Err(contract(
                "single-partition training source emitted the wrong count",
            ));
        }
        format::encode(spec, expected_ordinal)
    }

    fn inspect_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<VectorPartitionModelShape> {
        self.validate(spec)?;
        format::inspect(spec, artifact)
    }

    fn open_model_memory(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.inspect_model(spec, artifact)?;
        model::open_memory(artifact)
    }

    fn open_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorPartitionModel>> {
        self.validate(spec)?;
        model::SinglePartitionModel::open(self.identity.clone(), spec.clone(), artifact)
            .map(|model| Box::new(model) as Box<dyn VectorPartitionModel>)
    }
}

fn validate_input(spec: &VectorPartitioningSpec, input: VectorQuantizationInput) -> Result<()> {
    if input.vector_count.checked_mul(u64::from(spec.dimension)) != Some(input.vector_elements) {
        return Err(contract(
            "single-partition input shape does not match its dimension",
        ));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITION_MEMORY_LIMIT", message)
}

#[cfg(test)]
mod tests;
