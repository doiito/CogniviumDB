//! Provider-neutral vector quantization contracts.
//!
//! Quantizers own their portable artifact and approximate-distance semantics.
//! Candidate graph algorithms own topology and stable tie-breaking; exact
//! vectors remain the authority for final reranking.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

use crate::{FormatVersion, VectorMetric, VectorMetricSpec, memory::IndexMemoryEstimate};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorQuantizerIdentity {
    pub provider_id: ProviderId,
    pub format: FormatVersion,
    pub implementation: String,
}

impl VectorQuantizerIdentity {
    pub fn validate(&self) -> Result<()> {
        if self.format.major == 0
            || self.implementation.is_empty()
            || self.implementation.len() > 128
            || self.implementation.chars().any(char::is_control)
        {
            return Err(contract("vector quantizer identity is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorQuantizerCapabilities {
    pub bits_per_dimension: u8,
    pub supports_l2: bool,
    #[serde(default)]
    pub supports_l2_squared: bool,
    pub supports_cosine: bool,
    #[serde(default)]
    pub supports_inner_product: bool,
    #[serde(default)]
    pub supports_poincare: bool,
    #[serde(default)]
    pub supports_lorentz: bool,
    pub reports_error_estimate: bool,
    pub portable_artifact: bool,
}

impl VectorQuantizerCapabilities {
    pub fn validate(self) -> Result<Self> {
        if self.bits_per_dimension == 0
            || self.bits_per_dimension > 32
            || (!self.supports_l2
                && !self.supports_l2_squared
                && !self.supports_cosine
                && !self.supports_inner_product
                && !self.supports_poincare
                && !self.supports_lorentz)
            || !self.portable_artifact
        {
            return Err(contract("vector quantizer capabilities are invalid"));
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VectorQuantizationSpec {
    pub dimension: u32,
    pub metric: VectorMetric,
    /// Canonical IEEE-754 bits for the positive magnitude of the metric's
    /// negative curvature. Euclidean metrics require `1.0`.
    pub curvature_bits: u64,
    pub build_seed: u64,
}

impl VectorQuantizationSpec {
    pub fn validate(self) -> Result<Self> {
        if self.dimension == 0 {
            return Err(contract("vector quantization dimension must be positive"));
        }
        self.metric_spec()?;
        Ok(self)
    }

    pub fn metric_spec(self) -> Result<VectorMetricSpec> {
        VectorMetricSpec::new(self.metric, f64::from_bits(self.curvature_bits))
            .map_err(|error| StableError::new(error.code, error.message))
    }

    pub fn digest(self, identity: &VectorQuantizerIdentity) -> Result<Digest> {
        identity.validate()?;
        serde_json::to_vec(&(identity, self))
            .map(|bytes| Digest::blake3(&bytes))
            .map_err(|error| contract(error.to_string()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VectorQuantizationInput {
    pub vector_count: u64,
    pub vector_elements: u64,
}

impl VectorQuantizationInput {
    pub fn from_vectors(vectors: &[Vec<f32>]) -> Result<Self> {
        let mut shape = Self::default();
        for vector in vectors {
            shape.vector_count = shape
                .vector_count
                .checked_add(1)
                .ok_or_else(|| contract("vector count overflows"))?;
            shape.vector_elements = shape
                .vector_elements
                .checked_add(
                    u64::try_from(vector.len())
                        .map_err(|_| contract("vector element count overflows"))?,
                )
                .ok_or_else(|| contract("vector element count overflows"))?;
        }
        Ok(shape)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuantizedArtifactShape {
    pub vector_count: u64,
    pub dimension: u32,
    pub padded_dimension: u32,
    pub code_bytes_per_vector: u32,
    pub artifact_bytes: u64,
}

impl QuantizedArtifactShape {
    pub fn validate(self, spec: VectorQuantizationSpec) -> Result<Self> {
        if self.dimension != spec.dimension
            || self.padded_dimension < self.dimension
            || self.code_bytes_per_vector == 0
            || self.artifact_bytes == 0
        {
            return Err(contract("quantized artifact shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct QuantizedDistanceEstimate {
    pub estimate: f32,
    /// Model uncertainty used for observability and ordering experiments. It
    /// is not safe for pruning unless `proven_lower_bound` is also present.
    pub estimated_absolute_error: Option<f32>,
    /// A conservative lower distance estimate when the provider proves one.
    /// It is `None` when the error model is only suitable for ordering hints.
    pub proven_lower_bound: Option<f32>,
}

impl QuantizedDistanceEstimate {
    pub fn validate(self) -> Result<Self> {
        if !self.estimate.is_finite()
            || self
                .estimated_absolute_error
                .is_some_and(|value| !value.is_finite() || value < 0.0)
            || self
                .proven_lower_bound
                .is_some_and(|value| !value.is_finite() || value > self.estimate)
        {
            return Err(contract("quantized distance estimate is invalid"));
        }
        Ok(self)
    }
}

/// Opaque provider-bound query state. Query bytes are transient and never part
/// of a portable on-disk format.
#[derive(Clone)]
pub struct PreparedQuantizedQuery {
    pub provider_id: ProviderId,
    pub format: FormatVersion,
    pub dimension: u32,
    pub(crate) state: Vec<u8>,
    typed_state: Option<Arc<dyn Any + Send + Sync>>,
}

impl std::fmt::Debug for PreparedQuantizedQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedQuantizedQuery")
            .field("provider_id", &self.provider_id)
            .field("format", &self.format)
            .field("dimension", &self.dimension)
            .field("byte_state_len", &self.state.len())
            .field("has_typed_state", &self.typed_state.is_some())
            .finish()
    }
}

impl PartialEq for PreparedQuantizedQuery {
    fn eq(&self, other: &Self) -> bool {
        self.provider_id == other.provider_id
            && self.format == other.format
            && self.dimension == other.dimension
            && self.state == other.state
            && match (&self.typed_state, &other.typed_state) {
                (None, None) => true,
                (Some(left), Some(right)) => Arc::ptr_eq(left, right),
                _ => false,
            }
    }
}

impl Eq for PreparedQuantizedQuery {}

impl PreparedQuantizedQuery {
    pub fn new(identity: &VectorQuantizerIdentity, dimension: u32, state: Vec<u8>) -> Result<Self> {
        identity.validate()?;
        if dimension == 0 || state.is_empty() {
            return Err(contract("prepared quantized query is empty"));
        }
        Ok(Self {
            provider_id: identity.provider_id.clone(),
            format: identity.format,
            dimension,
            state,
            typed_state: None,
        })
    }

    /// Construct a transient query that carries provider-owned typed state.
    ///
    /// Typed state is process-local and is never part of an artifact or wire
    /// protocol. Providers must still validate every public identity field and
    /// every identity embedded in their state before using it.
    pub fn new_typed<T>(
        identity: &VectorQuantizerIdentity,
        dimension: u32,
        state: T,
    ) -> Result<Self>
    where
        T: Any + Send + Sync,
    {
        identity.validate()?;
        if dimension == 0 {
            return Err(contract("prepared quantized query dimension is zero"));
        }
        Ok(Self {
            provider_id: identity.provider_id.clone(),
            format: identity.format,
            dimension,
            state: Vec::new(),
            typed_state: Some(Arc::new(state)),
        })
    }

    pub fn state(&self) -> &[u8] {
        &self.state
    }

    pub fn typed_state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.typed_state.as_ref()?.downcast_ref::<T>()
    }
}

pub trait QuantizedVectorSet: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorQuantizerIdentity;
    fn spec(&self) -> VectorQuantizationSpec;
    fn shape(&self) -> QuantizedArtifactShape;
    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedQuantizedQuery>;
    fn estimate(
        &self,
        query: &PreparedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate>;
    fn verify(&self) -> Result<()>;
    fn resident_memory_bytes(&self) -> Result<u64>;
}

pub trait VectorQuantizer: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorQuantizerIdentity;
    fn capabilities(&self) -> VectorQuantizerCapabilities;
    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()>;
    fn build_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate>;
    fn build(&self, spec: VectorQuantizationSpec, vectors: &[Vec<f32>]) -> Result<Vec<u8>>;
    fn inspect(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<QuantizedArtifactShape>;
    fn open_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate>;
    fn open(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn QuantizedVectorSet>>;
}

#[derive(Default)]
pub struct VectorQuantizerRegistry {
    quantizers: RwLock<BTreeMap<ProviderId, Arc<dyn VectorQuantizer>>>,
}

impl std::fmt::Debug for VectorQuantizerRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.quantizers.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("VectorQuantizerRegistry")
            .field("quantizer_count", &count)
            .finish()
    }
}

impl VectorQuantizerRegistry {
    pub fn register(&self, quantizer: Arc<dyn VectorQuantizer>) -> Result<()> {
        quantizer.identity().validate()?;
        quantizer.capabilities().validate()?;
        let id = quantizer.identity().provider_id.clone();
        let mut quantizers = self.quantizers.write().map_err(|_| {
            StableError::new("LOCK_POISONED", "vector quantizer registry lock poisoned")
        })?;
        if quantizers.contains_key(&id) {
            return Err(StableError::new(
                "DUPLICATE_VECTOR_QUANTIZER",
                format!("vector quantizer {} is already registered", id.as_str()),
            ));
        }
        quantizers.insert(id, quantizer);
        Ok(())
    }

    pub fn quantizer(&self, id: &ProviderId) -> Result<Arc<dyn VectorQuantizer>> {
        self.quantizers
            .read()
            .map_err(|_| {
                StableError::new("LOCK_POISONED", "vector quantizer registry lock poisoned")
            })?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("VECTOR_QUANTIZER_UNAVAILABLE", id.as_str()))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("VECTOR_QUANTIZATION_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fixture {
        identity: VectorQuantizerIdentity,
    }

    impl VectorQuantizer for Fixture {
        fn identity(&self) -> &VectorQuantizerIdentity {
            &self.identity
        }

        fn capabilities(&self) -> VectorQuantizerCapabilities {
            VectorQuantizerCapabilities {
                bits_per_dimension: 1,
                supports_l2: true,
                supports_l2_squared: false,
                supports_cosine: false,
                supports_inner_product: false,
                supports_poincare: false,
                supports_lorentz: false,
                reports_error_estimate: false,
                portable_artifact: true,
            }
        }

        fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
            spec.validate().map(|_| ())
        }

        fn build_memory(
            &self,
            _spec: VectorQuantizationSpec,
            _input: VectorQuantizationInput,
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn build(&self, _spec: VectorQuantizationSpec, _vectors: &[Vec<f32>]) -> Result<Vec<u8>> {
            Err(contract("fixture"))
        }

        fn inspect(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<QuantizedArtifactShape> {
            Err(contract("fixture"))
        }

        fn open_memory(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn open(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<Box<dyn QuantizedVectorSet>> {
            Err(contract("fixture"))
        }
    }

    fn fixture(implementation: &str) -> Arc<Fixture> {
        Arc::new(Fixture {
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse("fixture.quantizer").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: implementation.into(),
            },
        })
    }

    #[test]
    fn registry_is_non_replacing() {
        let registry = VectorQuantizerRegistry::default();
        registry.register(fixture("original")).unwrap();
        assert_eq!(
            registry.register(fixture("replacement")).unwrap_err().code,
            "DUPLICATE_VECTOR_QUANTIZER"
        );
        assert_eq!(
            registry
                .quantizer(&ProviderId::parse("fixture.quantizer").unwrap())
                .unwrap()
                .identity()
                .implementation,
            "original"
        );
    }

    #[test]
    fn typed_prepared_query_is_process_local_cloneable_and_redacted() {
        let identity = fixture("typed").identity.clone();
        let prepared =
            PreparedQuantizedQuery::new_typed(&identity, 64, String::from("private-query-state"))
                .unwrap();
        assert!(prepared.state().is_empty());
        assert_eq!(
            prepared.typed_state::<String>().map(String::as_str),
            Some("private-query-state")
        );
        assert_eq!(prepared, prepared.clone());
        assert!(!format!("{prepared:?}").contains("private-query-state"));
        let independent =
            PreparedQuantizedQuery::new_typed(&identity, 64, String::from("private-query-state"))
                .unwrap();
        assert_ne!(prepared, independent);
    }

    #[test]
    fn shape_and_estimate_reject_invalid_values() {
        let spec = VectorQuantizationSpec {
            dimension: 64,
            metric: VectorMetric::L2,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: 7,
        };
        assert!(
            QuantizedArtifactShape {
                vector_count: 1,
                dimension: 64,
                padded_dimension: 63,
                code_bytes_per_vector: 8,
                artifact_bytes: 32,
            }
            .validate(spec)
            .is_err()
        );
        assert!(
            QuantizedDistanceEstimate {
                estimate: f32::NAN,
                estimated_absolute_error: None,
                proven_lower_bound: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            VectorQuantizationSpec {
                curvature_bits: 0.5_f64.to_bits(),
                ..spec
            }
            .validate()
            .is_err()
        );
        assert!(
            VectorQuantizationSpec {
                metric: VectorMetric::Poincare,
                curvature_bits: 0.5_f64.to_bits(),
                ..spec
            }
            .validate()
            .is_ok()
        );
    }
}
