//! Provider-neutral vector partitioning contracts for locality-oriented storage.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

use crate::memory::IndexMemoryEstimate;
use crate::segmented_quantization::ReplayableVectorSource;
use crate::{FormatVersion, VectorMetric, VectorMetricSpec};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitioningSpec {
    pub dimension: u32,
    pub metric: VectorMetric,
    /// Canonical IEEE-754 curvature bits. The field is part of the portable
    /// model identity even for metric-independent partitioners.
    pub curvature_bits: u64,
    pub build_seed: u64,
    pub partition_count: u32,
    pub max_training_vectors: u64,
    pub training_iterations: u16,
}

impl VectorPartitioningSpec {
    pub fn validate(self) -> Result<Self> {
        if self.dimension == 0
            || self.dimension > 65_536
            || self.partition_count == 0
            || self.partition_count > 1_048_576
            || self.max_training_vectors == 0
            || self.max_training_vectors > 100_000_000
            || self.training_iterations == 0
            || self.training_iterations > 1_024
        {
            return Err(contract("vector partitioning specification is invalid"));
        }
        self.metric_spec()?;
        Ok(self)
    }

    pub fn metric_spec(&self) -> Result<VectorMetricSpec> {
        VectorMetricSpec::new(self.metric, f64::from_bits(self.curvature_bits))
            .map_err(|error| StableError::new(error.code, error.message))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitionerIdentity {
    pub provider_id: ProviderId,
    pub format: FormatVersion,
    pub implementation: String,
}

impl VectorPartitionerIdentity {
    pub fn validate(&self) -> Result<()> {
        if self.format.major == 0
            || self.implementation.is_empty()
            || self.implementation.len() > 256
            || self.implementation.chars().any(char::is_control)
        {
            return Err(contract("vector partitioner identity is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitionerCapabilities {
    pub supports_l2: bool,
    pub supports_cosine: bool,
    #[serde(default)]
    pub supports_l2_squared: bool,
    #[serde(default)]
    pub supports_inner_product: bool,
    #[serde(default)]
    pub supports_poincare: bool,
    #[serde(default)]
    pub supports_lorentz: bool,
    pub portable_artifact: bool,
    pub locality_key_bytes: u8,
}

impl VectorPartitionerCapabilities {
    pub fn validate(self) -> Result<Self> {
        if (!self.supports_l2
            && !self.supports_cosine
            && !self.supports_l2_squared
            && !self.supports_inner_product
            && !self.supports_poincare
            && !self.supports_lorentz)
            || !self.portable_artifact
            || self.locality_key_bytes != LocalityKey::BYTES as u8
        {
            return Err(contract("vector partitioner capabilities are invalid"));
        }
        Ok(self)
    }

    pub fn supports(self, metric: VectorMetric) -> bool {
        match metric {
            VectorMetric::L2 => self.supports_l2,
            VectorMetric::Cosine => self.supports_cosine,
            VectorMetric::L2Squared => self.supports_l2_squared,
            VectorMetric::InnerProduct => self.supports_inner_product,
            VectorMetric::Poincare => self.supports_poincare,
            VectorMetric::Lorentz => self.supports_lorentz,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitionModelShape {
    pub training_vector_count: u64,
    pub sampled_vector_count: u64,
    pub dimension: u32,
    pub partition_count: u32,
    pub locality_key_bytes: u8,
    pub artifact_bytes: u64,
    pub model_digest: Digest,
}

impl VectorPartitionModelShape {
    pub fn validate(self, spec: &VectorPartitioningSpec) -> Result<Self> {
        if self.sampled_vector_count > self.training_vector_count
            || self.sampled_vector_count > spec.max_training_vectors
            || self.dimension != spec.dimension
            || self.partition_count != spec.partition_count
            || self.locality_key_bytes != LocalityKey::BYTES as u8
            || self.artifact_bytes == 0
            || self.model_digest.algorithm != "blake3"
            || self.model_digest.value.len() != 64
            || !self
                .model_digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(contract("vector partition model shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(transparent)]
pub struct LocalityKey(pub [u8; 16]);

impl LocalityKey {
    pub const BYTES: usize = 16;
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitionAssignment {
    pub partition_ordinal: u32,
    pub locality_key: LocalityKey,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct VectorPartitionProbe {
    pub partition_ordinal: u32,
    pub coarse_distance: f32,
}

#[derive(Clone)]
pub struct PreparedVectorPartitionQuery {
    pub provider_id: ProviderId,
    pub format: FormatVersion,
    pub dimension: u32,
    pub metric: VectorMetric,
    pub curvature_bits: u64,
    pub model_digest: Digest,
    state: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for PreparedVectorPartitionQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedVectorPartitionQuery")
            .field("provider_id", &self.provider_id)
            .field("format", &self.format)
            .field("dimension", &self.dimension)
            .field("metric", &self.metric)
            .field("curvature_bits", &self.curvature_bits)
            .field("model_digest", &self.model_digest)
            .finish_non_exhaustive()
    }
}

impl PreparedVectorPartitionQuery {
    pub fn new<T>(
        identity: &VectorPartitionerIdentity,
        spec: &VectorPartitioningSpec,
        model_digest: Digest,
        state: T,
    ) -> Result<Self>
    where
        T: Any + Send + Sync,
    {
        identity.validate()?;
        spec.clone().validate()?;
        validate_digest(&model_digest)?;
        Ok(Self {
            provider_id: identity.provider_id.clone(),
            format: identity.format,
            dimension: spec.dimension,
            metric: spec.metric,
            curvature_bits: spec.curvature_bits,
            model_digest,
            state: Arc::new(state),
        })
    }

    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.downcast_ref::<T>()
    }
}

pub trait VectorPartitionModel: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorPartitionerIdentity;
    fn spec(&self) -> &VectorPartitioningSpec;
    fn shape(&self) -> &VectorPartitionModelShape;
    fn prepare_query_memory(&self) -> Result<IndexMemoryEstimate>;
    fn assign(
        &self,
        vector: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<VectorPartitionAssignment>;
    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedVectorPartitionQuery>;
    fn probe(
        &self,
        query: &PreparedVectorPartitionQuery,
        nprobe: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Vec<VectorPartitionProbe>>;
    fn verify(&self) -> Result<()>;
    fn resident_memory_bytes(&self) -> Result<u64>;
}

pub trait VectorPartitioner: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorPartitionerIdentity;
    fn capabilities(&self) -> VectorPartitionerCapabilities;
    fn validate(&self, spec: &VectorPartitioningSpec) -> Result<()>;
    /// Exact candidate-budget units consumed by one model assignment.
    ///
    /// Lifecycle planners use this before opening provider-private model
    /// bytes, so the value must depend only on the validated public spec.
    fn assignment_candidate_work(&self, spec: &VectorPartitioningSpec) -> Result<usize>;
    fn train_memory(
        &self,
        spec: &VectorPartitioningSpec,
        source_shape: crate::quantization::VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate>;
    fn train_model(
        &self,
        spec: &VectorPartitioningSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>>;
    fn inspect_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<VectorPartitionModelShape>;
    fn open_model_memory(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate>;
    fn open_model(
        &self,
        spec: &VectorPartitioningSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn VectorPartitionModel>>;
}

#[derive(Default)]
pub struct VectorPartitionerRegistry {
    partitioners: RwLock<BTreeMap<ProviderId, Arc<dyn VectorPartitioner>>>,
}

impl std::fmt::Debug for VectorPartitionerRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.partitioners.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("VectorPartitionerRegistry")
            .field("partitioner_count", &count)
            .finish()
    }
}

impl VectorPartitionerRegistry {
    pub fn register(&self, partitioner: Arc<dyn VectorPartitioner>) -> Result<()> {
        partitioner.identity().validate()?;
        partitioner.capabilities().validate()?;
        let id = partitioner.identity().provider_id.clone();
        let mut partitioners = self
            .partitioners
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "partitioner registry lock poisoned"))?;
        if partitioners.contains_key(&id) {
            return Err(StableError::new(
                "DUPLICATE_VECTOR_PARTITIONER",
                format!("vector partitioner {} is already registered", id.as_str()),
            ));
        }
        partitioners.insert(id, partitioner);
        Ok(())
    }

    pub fn partitioner(&self, id: &ProviderId) -> Result<Arc<dyn VectorPartitioner>> {
        self.partitioners
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "partitioner registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("VECTOR_PARTITIONER_UNAVAILABLE", id.as_str()))
    }
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(contract("vector partition model digest is invalid"));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_PARTITIONING_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fixture(VectorPartitionerIdentity);

    impl VectorPartitioner for Fixture {
        fn identity(&self) -> &VectorPartitionerIdentity {
            &self.0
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

        fn validate(&self, _: &VectorPartitioningSpec) -> Result<()> {
            Ok(())
        }

        fn assignment_candidate_work(&self, spec: &VectorPartitioningSpec) -> Result<usize> {
            Ok(spec.partition_count as usize)
        }

        fn train_memory(
            &self,
            _: &VectorPartitioningSpec,
            _: crate::quantization::VectorQuantizationInput,
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn train_model(
            &self,
            _: &VectorPartitioningSpec,
            _: &mut dyn ReplayableVectorSource,
        ) -> Result<Vec<u8>> {
            Err(contract("fixture"))
        }

        fn inspect_model(
            &self,
            _: &VectorPartitioningSpec,
            _: &[u8],
        ) -> Result<VectorPartitionModelShape> {
            Err(contract("fixture"))
        }

        fn open_model_memory(
            &self,
            _: &VectorPartitioningSpec,
            _: &[u8],
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn open_model(
            &self,
            _: &VectorPartitioningSpec,
            _: &[u8],
        ) -> Result<Box<dyn VectorPartitionModel>> {
            Err(contract("fixture"))
        }
    }

    fn fixture(implementation: &str) -> Arc<Fixture> {
        Arc::new(Fixture(VectorPartitionerIdentity {
            provider_id: ProviderId::parse("fixture.partition").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            implementation: implementation.into(),
        }))
    }

    #[test]
    fn registry_is_non_replacing_and_missing_is_stable() {
        let registry = VectorPartitionerRegistry::default();
        registry.register(fixture("original")).unwrap();
        assert_eq!(
            registry.register(fixture("replacement")).unwrap_err().code,
            "DUPLICATE_VECTOR_PARTITIONER"
        );
        assert_eq!(
            registry
                .partitioner(&ProviderId::parse("fixture.missing").unwrap())
                .unwrap_err()
                .code,
            "VECTOR_PARTITIONER_UNAVAILABLE"
        );
    }

    #[test]
    fn specifications_shapes_and_capabilities_fail_closed() {
        let spec = VectorPartitioningSpec {
            dimension: 64,
            metric: VectorMetric::Cosine,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: 7,
            partition_count: 16,
            max_training_vectors: 1_024,
            training_iterations: 8,
        };
        spec.clone().validate().unwrap();
        let digest = Digest::blake3(b"model");
        VectorPartitionModelShape {
            training_vector_count: 100,
            sampled_vector_count: 100,
            dimension: 64,
            partition_count: 16,
            locality_key_bytes: 16,
            artifact_bytes: 4_096,
            model_digest: digest.clone(),
        }
        .validate(&spec)
        .unwrap();
        PreparedVectorPartitionQuery::new(&fixture("v1").0, &spec, digest, vec![0.0_f32; 64])
            .unwrap();
        assert!(
            VectorPartitioningSpec {
                dimension: 0,
                ..spec
            }
            .validate()
            .is_err()
        );
        assert!(
            VectorPartitioningSpec {
                curvature_bits: 0.5_f64.to_bits(),
                ..spec
            }
            .validate()
            .is_err()
        );
        assert!(
            VectorPartitioningSpec {
                metric: VectorMetric::Lorentz,
                curvature_bits: 0.5_f64.to_bits(),
                ..spec
            }
            .validate()
            .is_ok()
        );
    }
}
