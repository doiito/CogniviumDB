#![forbid(unsafe_code)]

mod format;
mod model;
mod training;

use cognivium_common::{Result, StableError};
use cognivium_index_api::FormatVersion;
use cognivium_index_api::memory::{IndexMemoryEstimate, MemoryEstimator, checked_mul};
use cognivium_index_api::partitioning::{
    VectorPartitionModel, VectorPartitionModelShape, VectorPartitioner,
    VectorPartitionerCapabilities, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;
use cognivium_types::ProviderId;

/// Deterministic, portable coarse-centroid partitioning provider.
#[derive(Debug)]
pub struct PortableCentroidPartitioner {
    identity: VectorPartitionerIdentity,
}

impl Default for PortableCentroidPartitioner {
    fn default() -> Self {
        Self::new()
    }
}

impl PortableCentroidPartitioner {
    pub fn new() -> Self {
        Self {
            identity: VectorPartitionerIdentity {
                provider_id: ProviderId::parse("builtin.vector.partition.centroid")
                    .expect("static provider ID is valid"),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "portable-deterministic-centroid-v1".into(),
            },
        }
    }
}

impl VectorPartitioner for PortableCentroidPartitioner {
    fn identity(&self) -> &VectorPartitionerIdentity {
        &self.identity
    }

    fn capabilities(&self) -> VectorPartitionerCapabilities {
        VectorPartitionerCapabilities {
            supports_l2: true,
            supports_cosine: true,
            supports_l2_squared: false,
            supports_inner_product: false,
            supports_poincare: false,
            supports_lorentz: false,
            portable_artifact: true,
            locality_key_bytes: 16,
        }
    }

    fn validate(&self, spec: &VectorPartitioningSpec) -> Result<()> {
        self.identity.validate()?;
        self.capabilities().validate()?;
        spec.clone().validate()?;
        if !self.capabilities().supports(spec.metric) {
            return Err(contract(
                "centroid partitioner does not support this metric",
            ));
        }
        format::artifact_bytes(spec)?;
        Ok(())
    }

    fn assignment_candidate_work(&self, spec: &VectorPartitioningSpec) -> Result<usize> {
        self.validate(spec)?;
        usize::try_from(spec.partition_count)
            .map_err(|_| limit("partition count exceeds address space"))
    }

    fn train_memory(
        &self,
        spec: &VectorPartitioningSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        validate_input(spec, input)?;
        let sample_count = input.vector_count.min(spec.max_training_vectors);
        let elements = checked_mul(sample_count, u64::from(spec.dimension))?;
        let centroid_elements =
            checked_mul(u64::from(spec.partition_count), u64::from(spec.dimension))?;
        let artifact = format::artifact_bytes(spec)?;
        let mut peak = MemoryEstimator::new();
        peak.add_allocation(checked_mul(elements, 4)?)?;
        peak.add_product(sample_count, 64)?;
        peak.add_allocation(checked_mul(centroid_elements, 4)?)?;
        peak.add_allocation(checked_mul(centroid_elements, 8)?)?;
        peak.add_allocation(checked_mul(u64::from(spec.partition_count), 8)?)?;
        peak.add_allocation(artifact)?;
        IndexMemoryEstimate::new(peak.bytes(), artifact)
    }

    fn train_model(
        &self,
        spec: &VectorPartitioningSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>> {
        self.validate(spec)?;
        validate_input(spec, source.shape())?;
        let (training_count, sampled_count, centroids) = training::train(spec, source)?;
        format::encode(spec, training_count, sampled_count, &centroids)
    }

    fn inspect_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<VectorPartitionModelShape> {
        self.validate(spec)?;
        format::inspect(spec, artifact).map(|(_, shape)| shape)
    }

    fn open_model_memory(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate> {
        self.validate(spec)?;
        let (header, _) = format::inspect(spec, artifact)?;
        model::open_memory(artifact, header.payload_bytes / 4)
    }

    fn open_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorPartitionModel>> {
        self.validate(spec)?;
        model::CentroidPartitionModel::open(self.identity.clone(), spec.clone(), artifact)
            .map(|model| Box::new(model) as Box<dyn VectorPartitionModel>)
    }
}

fn validate_input(spec: &VectorPartitioningSpec, input: VectorQuantizationInput) -> Result<()> {
    let expected = input
        .vector_count
        .checked_mul(u64::from(spec.dimension))
        .ok_or_else(|| limit("partition input element count overflows"))?;
    if input.vector_elements != expected {
        return Err(contract(
            "partition input shape does not match its dimension",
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
