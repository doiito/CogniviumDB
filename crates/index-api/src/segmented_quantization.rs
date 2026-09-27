//! Provider-neutral shared-model, segmented vector quantization contracts.
//!
//! A model is trained once from a replayable source. Independently verifiable
//! bounded pages are encoded against that model and may be opened one at a
//! time. A query is prepared once by the model and is cryptographically bound
//! to every page that may consume it.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

use crate::memory::IndexMemoryEstimate;
use crate::quantization::{
    QuantizedDistanceEstimate, VectorQuantizationInput, VectorQuantizationSpec,
    VectorQuantizerCapabilities, VectorQuantizerIdentity,
};
use crate::{FormatVersion, VectorMetric};

/// A source that starts at ordinal zero on every visit.
///
/// Implementations backed by external runs should reopen the run for every
/// call. They must emit exactly `shape().vector_count` vectors in ordinal
/// order. Quantizers validate the dimensions and emitted count.
pub trait ReplayableVectorSource {
    fn shape(&self) -> VectorQuantizationInput;
    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SegmentedQuantizationModelShape {
    pub training_vector_count: u64,
    pub dimension: u32,
    pub padded_dimension: u32,
    pub artifact_bytes: u64,
    pub model_digest: Digest,
}

impl SegmentedQuantizationModelShape {
    pub fn validate(self, spec: VectorQuantizationSpec) -> Result<Self> {
        if self.dimension != spec.dimension
            || self.padded_dimension < self.dimension
            || self.artifact_bytes == 0
            || self.model_digest.algorithm != "blake3"
            || self.model_digest.value.len() != 64
            || !self
                .model_digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(contract("segmented quantization model shape is invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct QuantizedVectorPageShape {
    pub vector_count: u64,
    pub dimension: u32,
    pub padded_dimension: u32,
    pub code_bytes_per_vector: u32,
    pub artifact_bytes: u64,
    pub model_digest: Digest,
}

impl QuantizedVectorPageShape {
    pub fn validate(self, spec: VectorQuantizationSpec, model_digest: &Digest) -> Result<Self> {
        if self.dimension != spec.dimension
            || self.padded_dimension < self.dimension
            || self.code_bytes_per_vector == 0
            || self.artifact_bytes == 0
            || &self.model_digest != model_digest
        {
            return Err(contract("quantized vector page shape is invalid"));
        }
        Ok(self)
    }
}

/// Opaque transient query state bound to one opened shared model.
#[derive(Clone)]
pub struct PreparedSegmentedQuantizedQuery {
    pub provider_id: ProviderId,
    pub format: FormatVersion,
    pub dimension: u32,
    pub metric: VectorMetric,
    pub model_digest: Digest,
    state: Arc<dyn Any + Send + Sync>,
}

impl std::fmt::Debug for PreparedSegmentedQuantizedQuery {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedSegmentedQuantizedQuery")
            .field("provider_id", &self.provider_id)
            .field("format", &self.format)
            .field("dimension", &self.dimension)
            .field("metric", &self.metric)
            .field("model_digest", &self.model_digest)
            .finish_non_exhaustive()
    }
}

impl PreparedSegmentedQuantizedQuery {
    pub fn new<T>(
        identity: &VectorQuantizerIdentity,
        spec: VectorQuantizationSpec,
        model_digest: Digest,
        state: T,
    ) -> Result<Self>
    where
        T: Any + Send + Sync,
    {
        identity.validate()?;
        spec.validate()?;
        SegmentedQuantizationModelShape {
            training_vector_count: 0,
            dimension: spec.dimension,
            padded_dimension: spec.dimension,
            artifact_bytes: 1,
            model_digest: model_digest.clone(),
        }
        .validate(spec)?;
        Ok(Self {
            provider_id: identity.provider_id.clone(),
            format: identity.format,
            dimension: spec.dimension,
            metric: spec.metric,
            model_digest,
            state: Arc::new(state),
        })
    }

    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.downcast_ref::<T>()
    }
}

pub trait SegmentedQuantizedVectorPage: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorQuantizerIdentity;
    fn spec(&self) -> VectorQuantizationSpec;
    fn shape(&self) -> &QuantizedVectorPageShape;
    fn estimate(
        &self,
        query: &PreparedSegmentedQuantizedQuery,
        vector_index: u64,
        budget: &mut ResourceBudget,
    ) -> Result<QuantizedDistanceEstimate>;
    fn verify(&self) -> Result<()>;
    fn resident_memory_bytes(&self) -> Result<u64>;
}

pub trait SegmentedVectorQuantizationModel: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorQuantizerIdentity;
    fn spec(&self) -> VectorQuantizationSpec;
    fn shape(&self) -> &SegmentedQuantizationModelShape;
    fn prepare_query(
        &self,
        query: &[f32],
        budget: &mut ResourceBudget,
    ) -> Result<PreparedSegmentedQuantizedQuery>;
    fn page_build_memory(&self, input: VectorQuantizationInput) -> Result<IndexMemoryEstimate>;
    fn encode_page(&self, vectors: &[Vec<f32>]) -> Result<Vec<u8>>;
    fn inspect_page(&self, artifact: &[u8]) -> Result<QuantizedVectorPageShape>;
    fn open_page_memory(&self, artifact: &[u8]) -> Result<IndexMemoryEstimate>;
    fn open_page(&self, artifact: &[u8]) -> Result<Box<dyn SegmentedQuantizedVectorPage>>;
    fn verify(&self) -> Result<()>;
    fn resident_memory_bytes(&self) -> Result<u64>;
}

pub trait SegmentedVectorQuantizer: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &VectorQuantizerIdentity;
    fn capabilities(&self) -> VectorQuantizerCapabilities;
    fn validate(&self, spec: VectorQuantizationSpec) -> Result<()>;
    fn train_memory(
        &self,
        spec: VectorQuantizationSpec,
        input: VectorQuantizationInput,
    ) -> Result<IndexMemoryEstimate>;
    fn train_model(
        &self,
        spec: VectorQuantizationSpec,
        source: &mut dyn ReplayableVectorSource,
    ) -> Result<Vec<u8>>;
    fn inspect_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<SegmentedQuantizationModelShape>;
    fn open_model_memory(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<IndexMemoryEstimate>;
    fn open_model(
        &self,
        spec: VectorQuantizationSpec,
        artifact: &[u8],
    ) -> Result<Box<dyn SegmentedVectorQuantizationModel>>;
}

#[derive(Default)]
pub struct SegmentedVectorQuantizerRegistry {
    quantizers: RwLock<BTreeMap<ProviderId, Arc<dyn SegmentedVectorQuantizer>>>,
}

impl std::fmt::Debug for SegmentedVectorQuantizerRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = self.quantizers.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("SegmentedVectorQuantizerRegistry")
            .field("quantizer_count", &count)
            .finish()
    }
}

impl SegmentedVectorQuantizerRegistry {
    pub fn register(&self, quantizer: Arc<dyn SegmentedVectorQuantizer>) -> Result<()> {
        quantizer.identity().validate()?;
        quantizer.capabilities().validate()?;
        let id = quantizer.identity().provider_id.clone();
        let mut quantizers = self.quantizers.write().map_err(|_| {
            StableError::new(
                "LOCK_POISONED",
                "segmented vector quantizer registry lock poisoned",
            )
        })?;
        if quantizers.contains_key(&id) {
            return Err(StableError::new(
                "DUPLICATE_SEGMENTED_VECTOR_QUANTIZER",
                format!(
                    "segmented vector quantizer {} is already registered",
                    id.as_str()
                ),
            ));
        }
        quantizers.insert(id, quantizer);
        Ok(())
    }

    pub fn quantizer(&self, id: &ProviderId) -> Result<Arc<dyn SegmentedVectorQuantizer>> {
        self.quantizers
            .read()
            .map_err(|_| {
                StableError::new(
                    "LOCK_POISONED",
                    "segmented vector quantizer registry lock poisoned",
                )
            })?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("SEGMENTED_VECTOR_QUANTIZER_UNAVAILABLE", id.as_str()))
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SEGMENTED_VECTOR_QUANTIZATION_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fixture {
        identity: VectorQuantizerIdentity,
    }

    impl SegmentedVectorQuantizer for Fixture {
        fn identity(&self) -> &VectorQuantizerIdentity {
            &self.identity
        }

        fn capabilities(&self) -> VectorQuantizerCapabilities {
            VectorQuantizerCapabilities {
                bits_per_dimension: 4,
                supports_l2: true,
                supports_l2_squared: false,
                supports_cosine: false,
                supports_inner_product: false,
                reports_error_estimate: true,
                portable_artifact: true,
            }
        }

        fn validate(&self, spec: VectorQuantizationSpec) -> Result<()> {
            spec.validate().map(|_| ())
        }

        fn train_memory(
            &self,
            _spec: VectorQuantizationSpec,
            _input: VectorQuantizationInput,
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn train_model(
            &self,
            _spec: VectorQuantizationSpec,
            _source: &mut dyn ReplayableVectorSource,
        ) -> Result<Vec<u8>> {
            Err(contract("fixture"))
        }

        fn inspect_model(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<SegmentedQuantizationModelShape> {
            Err(contract("fixture"))
        }

        fn open_model_memory(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<IndexMemoryEstimate> {
            Err(contract("fixture"))
        }

        fn open_model(
            &self,
            _spec: VectorQuantizationSpec,
            _artifact: &[u8],
        ) -> Result<Box<dyn SegmentedVectorQuantizationModel>> {
            Err(contract("fixture"))
        }
    }

    fn fixture(implementation: &str) -> Arc<Fixture> {
        Arc::new(Fixture {
            identity: VectorQuantizerIdentity {
                provider_id: ProviderId::parse("fixture.segmented").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: implementation.into(),
            },
        })
    }

    #[test]
    fn registry_is_non_replacing_and_lookup_fails_closed() {
        let registry = SegmentedVectorQuantizerRegistry::default();
        registry.register(fixture("original")).unwrap();
        assert_eq!(
            registry.register(fixture("replacement")).unwrap_err().code,
            "DUPLICATE_SEGMENTED_VECTOR_QUANTIZER"
        );
        assert_eq!(
            registry
                .quantizer(&ProviderId::parse("fixture.missing").unwrap())
                .unwrap_err()
                .code,
            "SEGMENTED_VECTOR_QUANTIZER_UNAVAILABLE"
        );
    }

    #[test]
    fn model_page_and_query_shapes_reject_identity_mismatch() {
        let spec = VectorQuantizationSpec {
            dimension: 64,
            metric: VectorMetric::L2,
            build_seed: 7,
        };
        let digest = Digest::blake3(b"model");
        let other = Digest::blake3(b"other");
        assert!(
            QuantizedVectorPageShape {
                vector_count: 1,
                dimension: 64,
                padded_dimension: 64,
                code_bytes_per_vector: 32,
                artifact_bytes: 64,
                model_digest: digest,
            }
            .validate(spec, &other)
            .is_err()
        );
        assert!(
            PreparedSegmentedQuantizedQuery::new(
                fixture("fixture").identity(),
                spec,
                Digest {
                    algorithm: "blake3".into(),
                    value: "invalid".into(),
                },
                (),
            )
            .is_err()
        );
    }
}
