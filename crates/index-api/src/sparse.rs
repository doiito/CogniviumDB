//! Provider-neutral learned-sparse inference contracts.
//!
//! Learned sparse representations use model vocabulary ordinals and weighted
//! postings. They intentionally do not implement [`crate::Analyzer`], whose
//! string terms, positions and source offsets have different semantics.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_types::{CommitSeq, ProviderId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::FormatVersion;

const MAX_REVISION_BYTES: usize = 256;
const BLAKE3_HEX_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SparseInputRole {
    Document,
    Query,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SparseOutputTransform {
    SpladeMaxLog1pRelu,
    /// Non-negative per-position weights, deduplicated by vocabulary ordinal.
    BgeM3TokenMax,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseModelIdentity {
    pub provider_id: ProviderId,
    #[serde(deserialize_with = "FormatVersion::deserialize_strict")]
    pub format: FormatVersion,
    pub revision: String,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub model_digest: Digest,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub tokenizer_digest: Digest,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub vocabulary_digest: Digest,
    /// Portable identity of the complete preprocessing/inference contract.
    /// Runtime architecture, library binary and deployment paths are separate.
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub pipeline_digest: Digest,
    pub vocabulary_size: u32,
    pub output_transform: SparseOutputTransform,
}

impl SparseModelIdentity {
    pub fn validate(&self) -> Result<()> {
        if self.format.major == 0
            || self.provider_id.as_str().trim().is_empty()
            || self.provider_id.as_str().len() > 4_096
            || self.revision.is_empty()
            || self.revision.len() > MAX_REVISION_BYTES
            || self.revision.chars().any(char::is_control)
            || self.vocabulary_size == 0
        {
            return Err(contract("sparse model identity fields are invalid"));
        }
        validate_blake3(&self.model_digest)?;
        validate_blake3(&self.tokenizer_digest)?;
        validate_blake3(&self.vocabulary_digest)?;
        validate_blake3(&self.pipeline_digest)?;
        Ok(())
    }

    /// Logical owned bytes of a fresh clone, including every string allocation.
    /// Uses the common conservative allocation model; not a process RSS claim.
    pub fn cloned_memory_bytes(&self) -> Result<u64> {
        self.validate()?;
        let mut estimate = crate::memory::MemoryEstimator::new();
        estimate.add(std::mem::size_of::<Self>() as u64)?;
        estimate.add_string_len(self.provider_id.as_str().len())?;
        estimate.add_string_len(self.revision.len())?;
        for digest in [
            &self.model_digest,
            &self.tokenizer_digest,
            &self.vocabulary_digest,
            &self.pipeline_digest,
        ] {
            estimate.add_string_len(digest.algorithm.len())?;
            estimate.add_string_len(digest.value.len())?;
        }
        Ok(estimate.bytes())
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseEmbeddingLimits {
    pub maximum_input_bytes: u32,
    pub maximum_tokens: u32,
    pub maximum_batch_size: u16,
    pub maximum_non_zero: u32,
}

impl SparseEmbeddingLimits {
    pub fn validate(self, vocabulary_size: u32) -> Result<Self> {
        if self.maximum_input_bytes == 0
            || self.maximum_tokens == 0
            || self.maximum_batch_size == 0
            || self.maximum_non_zero == 0
            || self.maximum_non_zero > vocabulary_size
        {
            return Err(contract("sparse embedding limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparseInferenceShape {
    pub input_bytes: u64,
    pub token_upper_bound: u64,
    pub batch_size: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparseMemoryEstimate {
    pub transient_bytes: u64,
    pub output_bytes: u64,
}

impl SparseMemoryEstimate {
    pub fn checked_total(self) -> Result<u64> {
        self.transient_bytes
            .checked_add(self.output_bytes)
            .ok_or_else(|| contract("sparse inference memory estimate overflow"))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SparseEmbeddingRequest<'a> {
    pub role: SparseInputRole,
    pub text: &'a str,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SparseEntry {
    pub term_id: u32,
    pub weight: f32,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SparseInferenceUsage {
    pub input_bytes: u64,
    pub token_count: u32,
    pub output_non_zero: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SparseEmbedding {
    pub identity: SparseModelIdentity,
    pub entries: Vec<SparseEntry>,
    pub usage: SparseInferenceUsage,
}

/// Stable identity of one document in a tenant-partitioned sparse index.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct SparseDocumentKey {
    pub tenant: TenantId,
    pub resource_id: ResourceId,
}

/// One versioned document accepted by a learned-sparse index builder.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SparseDocument {
    pub key: SparseDocumentKey,
    pub source_commit: CommitSeq,
    pub embedding: SparseEmbedding,
}

/// Typed delta accepted by a learned-sparse mutable index.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case", tag = "operation", deny_unknown_fields)]
pub enum SparseMutation {
    Upsert {
        key: SparseDocumentKey,
        embedding: Box<SparseEmbedding>,
    },
    Delete {
        key: SparseDocumentKey,
    },
    Noop,
}

impl SparseMutation {
    pub fn upsert(key: SparseDocumentKey, embedding: SparseEmbedding) -> Self {
        Self::Upsert {
            key,
            embedding: Box::new(embedding),
        }
    }

    pub const fn delete(key: SparseDocumentKey) -> Self {
        Self::Delete { key }
    }

    pub const fn noop() -> Self {
        Self::Noop
    }
}

/// Provider-neutral learned-sparse query. The embedding carries the exact
/// model identity, preventing a provider from mixing incompatible ordinals.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SparseIndexQuery {
    pub tenant: TenantId,
    pub embedding: SparseEmbedding,
    /// Architecture-stable wire bound; providers convert only after checking
    /// their configured maximum.
    pub limit: u32,
    pub snapshot: CommitSeq,
}

/// Exact scoring strategies for an explicitly prepared, fixed sparse term set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SparseRankMode {
    #[default]
    Exhaustive,
    MaxScore,
    BlockMaxWand,
    /// Select an exact strategy from this query's weighted column statistics.
    /// SparseRankStats::mode reports the chosen concrete mode.
    Auto,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct SparseRankStats {
    pub mode: SparseRankMode,
    pub candidates: usize,
    pub accepted: usize,
    pub scored: usize,
    pub contributions: usize,
    pub skipped_blocks: usize,
    pub numeric_fallback: bool,
}

/// A borrowed view of one immutable tenant and snapshot. No ACL or filter
/// decisions are retained. Implementations must reject any term set change.
pub trait PreparedSparse: Send + Sync + std::fmt::Debug {
    fn retained_bytes(&self) -> usize;
    fn search(
        &self,
        query: &SparseIndexQuery,
        mode: SparseRankMode,
        eligibility: Option<&mut dyn crate::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<(cognivium_types::CandidateSet, SparseRankStats)>;
}

impl SparseEmbedding {
    pub fn validate(
        &self,
        expected: &SparseModelIdentity,
        limits: SparseEmbeddingLimits,
    ) -> Result<()> {
        expected.validate()?;
        limits.validate(expected.vocabulary_size)?;
        if &self.identity != expected {
            return Err(contract("sparse embedding model identity does not match"));
        }
        if self.entries.len() > usize::try_from(limits.maximum_non_zero).unwrap_or(usize::MAX)
            || self.usage.output_non_zero as usize != self.entries.len()
            || self.usage.input_bytes > u64::from(limits.maximum_input_bytes)
            || self.usage.token_count > limits.maximum_tokens
        {
            return Err(contract("sparse embedding usage exceeds its contract"));
        }
        let mut previous = None;
        for entry in &self.entries {
            if entry.term_id >= expected.vocabulary_size
                || !entry.weight.is_finite()
                || entry.weight <= 0.0
                || previous.is_some_and(|value| entry.term_id <= value)
            {
                return Err(contract(
                    "sparse entries must have increasing in-range IDs and finite positive weights",
                ));
            }
            previous = Some(entry.term_id);
        }
        Ok(())
    }
}

pub trait SparseEmbeddingProducer: Send + Sync + std::fmt::Debug {
    fn identity(&self) -> &SparseModelIdentity;
    fn limits(&self) -> SparseEmbeddingLimits;
    /// Explicit opt-in: document projections may be reused for identical text,
    /// identity and limits under this producer's numerical contract. Stateful,
    /// stochastic and remote implementations must not opt in implicitly.
    fn supports_document_reuse(&self) -> bool {
        false
    }
    fn estimate_memory(&self, shape: SparseInferenceShape) -> Result<SparseMemoryEstimate>;
    fn embed(
        &self,
        request: SparseEmbeddingRequest<'_>,
        budget: &mut ResourceBudget,
    ) -> Result<SparseEmbedding>;

    /// Produces a bounded ordered batch. Implementations may override this to
    /// use one native inference call; the default preserves compatibility and
    /// applies the same validation to each result.
    fn embed_batch(
        &self,
        requests: &[SparseEmbeddingRequest<'_>],
        budget: &mut ResourceBudget,
    ) -> Result<Vec<SparseEmbedding>> {
        let limits = self.limits();
        let maximum = usize::from(limits.maximum_batch_size);
        if requests.is_empty() || requests.len() > maximum {
            return Err(contract("sparse inference batch exceeds its contract"));
        }
        let mut output = Vec::new();
        output
            .try_reserve_exact(requests.len())
            .map_err(|_| contract("sparse inference batch allocation failed"))?;
        for request in requests {
            let embedding = self.embed(*request, budget)?;
            embedding.validate(self.identity(), limits)?;
            output.push(embedding);
        }
        Ok(output)
    }
}

#[derive(Default)]
pub struct SparseEmbeddingRegistry {
    producers: RwLock<BTreeMap<ProviderId, Arc<dyn SparseEmbeddingProducer>>>,
}

impl std::fmt::Debug for SparseEmbeddingRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let producer_count = self.producers.read().map_or(0, |values| values.len());
        formatter
            .debug_struct("SparseEmbeddingRegistry")
            .field("producer_count", &producer_count)
            .finish()
    }
}

impl SparseEmbeddingRegistry {
    pub fn register(&self, producer: Arc<dyn SparseEmbeddingProducer>) -> Result<()> {
        let identity = producer.identity();
        identity.validate()?;
        producer.limits().validate(identity.vocabulary_size)?;
        let id = identity.provider_id.clone();
        let mut producers = self
            .producers
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "sparse registry lock poisoned"))?;
        if producers.contains_key(&id) {
            return Err(StableError::new(
                "DUPLICATE_SPARSE_PRODUCER",
                format!("sparse producer {} is already registered", id.as_str()),
            ));
        }
        producers.insert(id, producer);
        Ok(())
    }

    pub fn producer(&self, id: &ProviderId) -> Result<Arc<dyn SparseEmbeddingProducer>> {
        self.producers
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "sparse registry lock poisoned"))?
            .get(id)
            .cloned()
            .ok_or_else(|| StableError::new("SPARSE_PRODUCER_UNAVAILABLE", id.as_str()))
    }
}

fn validate_blake3(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != BLAKE3_HEX_BYTES
        || !digest.value.bytes().all(|value| value.is_ascii_hexdigit())
        || digest.value.bytes().any(|value| value.is_ascii_uppercase())
    {
        return Err(contract(
            "sparse model digests must be canonical BLAKE3 hex",
        ));
    }
    Ok(())
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_EMBEDDING_CONTRACT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    fn identity(id: &str) -> SparseModelIdentity {
        SparseModelIdentity {
            provider_id: ProviderId::parse(id).unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 8,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        }
    }

    fn limits() -> SparseEmbeddingLimits {
        SparseEmbeddingLimits {
            maximum_input_bytes: 128,
            maximum_tokens: 16,
            maximum_batch_size: 4,
            maximum_non_zero: 4,
        }
    }

    #[test]
    fn complete_identity_has_bounded_canonical_fields_and_accounted_clones() {
        let mut model = identity("fixture");
        model.provider_id = ProviderId::parse("p".repeat(4_096)).unwrap();
        model.revision = "r".repeat(256);
        let expected = std::mem::size_of::<SparseModelIdentity>() as u64
            + 4_096
            + 256
            + 4 * (6 + 64)
            + 10 * crate::memory::ALLOCATION_OVERHEAD_V1;
        assert_eq!(model.cloned_memory_bytes().unwrap(), expected);
        let mut json = serde_json::to_value(&model).unwrap();
        for id in [" ".to_owned(), "p".repeat(4_097)] {
            json["provider_id"] = serde_json::Value::String(id);
            let decoded: SparseModelIdentity = serde_json::from_value(json.clone()).unwrap();
            assert!(decoded.validate().is_err());
            assert!(decoded.cloned_memory_bytes().is_err());
        }
        for value in ["a".repeat(63), "A".repeat(64), "g".repeat(64)] {
            let mut invalid = model.clone();
            invalid.pipeline_digest.value = value;
            assert!(invalid.validate().is_err());
        }
        let mut missing = serde_json::to_value(&model).unwrap();
        missing.as_object_mut().unwrap().remove("pipeline_digest");
        assert!(serde_json::from_value::<SparseModelIdentity>(missing).is_err());
    }

    #[derive(Debug)]
    struct FixtureProducer {
        identity: SparseModelIdentity,
    }

    impl SparseEmbeddingProducer for FixtureProducer {
        fn identity(&self) -> &SparseModelIdentity {
            &self.identity
        }

        fn limits(&self) -> SparseEmbeddingLimits {
            limits()
        }

        fn estimate_memory(&self, shape: SparseInferenceShape) -> Result<SparseMemoryEstimate> {
            Ok(SparseMemoryEstimate {
                transient_bytes: shape.input_bytes,
                output_bytes: 32,
            })
        }

        fn embed(
            &self,
            request: SparseEmbeddingRequest<'_>,
            budget: &mut ResourceBudget,
        ) -> Result<SparseEmbedding> {
            budget.check_deadline()?;
            budget.consume_candidates(2)?;
            let embedding = SparseEmbedding {
                identity: self.identity.clone(),
                entries: vec![
                    SparseEntry {
                        term_id: 1,
                        weight: 0.5,
                    },
                    SparseEntry {
                        term_id: 6,
                        weight: 1.25,
                    },
                ],
                usage: SparseInferenceUsage {
                    input_bytes: request.text.len() as u64,
                    token_count: 2,
                    output_non_zero: 2,
                },
            };
            embedding.validate(&self.identity, limits())?;
            Ok(embedding)
        }
    }

    #[test]
    fn rejects_unsorted_non_finite_and_out_of_range_entries() {
        let model = identity("fixture.sparse");
        let base = SparseEmbedding {
            identity: model.clone(),
            entries: vec![SparseEntry {
                term_id: 2,
                weight: 0.75,
            }],
            usage: SparseInferenceUsage {
                input_bytes: 4,
                token_count: 1,
                output_non_zero: 1,
            },
        };
        base.validate(&model, limits()).unwrap();

        for entries in [
            vec![
                SparseEntry {
                    term_id: 2,
                    weight: 1.0,
                },
                SparseEntry {
                    term_id: 2,
                    weight: 2.0,
                },
            ],
            vec![SparseEntry {
                term_id: 8,
                weight: 1.0,
            }],
            vec![SparseEntry {
                term_id: 1,
                weight: f32::NAN,
            }],
            vec![SparseEntry {
                term_id: 1,
                weight: 0.0,
            }],
        ] {
            let mut invalid = base.clone();
            invalid.usage.output_non_zero = entries.len() as u32;
            invalid.entries = entries;
            assert_eq!(
                invalid.validate(&model, limits()).unwrap_err().code,
                "SPARSE_EMBEDDING_CONTRACT"
            );
        }
    }

    #[test]
    fn registry_is_non_replacing_and_executes_provider() {
        let registry = SparseEmbeddingRegistry::default();
        let producer = Arc::new(FixtureProducer {
            identity: identity("fixture.sparse"),
        });
        registry.register(producer.clone()).unwrap();
        let mut replacement_identity = identity("fixture.sparse");
        replacement_identity.revision = "replacement".into();
        assert_eq!(
            registry
                .register(Arc::new(FixtureProducer {
                    identity: replacement_identity,
                }))
                .unwrap_err()
                .code,
            "DUPLICATE_SPARSE_PRODUCER"
        );
        let provider = registry
            .producer(&ProviderId::parse("fixture.sparse").unwrap())
            .unwrap();
        let mut budget = ResourceBudget::new(2, 0, Deadline::after(Duration::from_secs(1)));
        let embedding = provider
            .embed(
                SparseEmbeddingRequest {
                    role: SparseInputRole::Query,
                    text: "hello",
                },
                &mut budget,
            )
            .unwrap();
        assert_eq!(embedding.identity.revision, "fixture-v1");
        assert_eq!(embedding.entries.len(), 2);
        assert_eq!(budget.remaining_candidates(), 0);
    }

    #[test]
    fn default_batch_is_ordered_bounded_and_all_or_error() {
        let producer = FixtureProducer {
            identity: identity("fixture.batch"),
        };
        let requests = [
            SparseEmbeddingRequest {
                role: SparseInputRole::Document,
                text: "first",
            },
            SparseEmbeddingRequest {
                role: SparseInputRole::Query,
                text: "second-longer",
            },
        ];
        let mut budget = ResourceBudget::new(4, 0, Deadline::after(Duration::from_secs(1)));
        let output = producer.embed_batch(&requests, &mut budget).unwrap();
        assert_eq!(output.len(), 2);
        assert_eq!(output[0].usage.input_bytes, 5);
        assert_eq!(output[1].usage.input_bytes, 13);
        assert_eq!(budget.remaining_candidates(), 0);

        let mut untouched = ResourceBudget::new(8, 0, Deadline::after(Duration::from_secs(1)));
        assert!(producer.embed_batch(&[], &mut untouched).is_err());
        assert_eq!(untouched.remaining_candidates(), 8);
        let oversized = vec![requests[0]; usize::from(limits().maximum_batch_size) + 1];
        assert!(producer.embed_batch(&oversized, &mut untouched).is_err());
        assert_eq!(untouched.remaining_candidates(), 8);

        let mut insufficient = ResourceBudget::new(2, 0, Deadline::after(Duration::from_secs(1)));
        assert!(producer.embed_batch(&requests, &mut insufficient).is_err());
        assert_eq!(insufficient.remaining_candidates(), 0);
    }

    #[test]
    fn identity_requires_canonical_bound_digests() {
        let mut model = identity("fixture.sparse");
        model.model_digest.value.make_ascii_uppercase();
        assert_eq!(
            model.validate().unwrap_err().code,
            "SPARSE_EMBEDDING_CONTRACT"
        );
        model.model_digest = Digest::blake3(b"model");
        model.revision = "bad\nrevision".into();
        assert!(model.validate().is_err());
    }

    #[test]
    fn typed_index_contracts_round_trip_and_reject_unknown_wire_fields() {
        let key = SparseDocumentKey {
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse("document-1").unwrap(),
        };
        let embedding = SparseEmbedding {
            identity: identity("fixture.sparse"),
            entries: vec![SparseEntry {
                term_id: 3,
                weight: 1.25,
            }],
            usage: SparseInferenceUsage {
                input_bytes: 4,
                token_count: 1,
                output_non_zero: 1,
            },
        };
        let mutation = SparseMutation::upsert(key.clone(), embedding.clone());
        let encoded = serde_json::to_vec(&mutation).unwrap();
        assert_eq!(
            serde_json::from_slice::<SparseMutation>(&encoded).unwrap(),
            mutation
        );
        let query = SparseIndexQuery {
            tenant: key.tenant,
            embedding,
            limit: 10,
            snapshot: CommitSeq(7),
        };
        let mut value = serde_json::to_value(&query).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .insert("unexpected".into(), serde_json::json!(true));
        assert!(serde_json::from_value::<SparseIndexQuery>(value).is_err());
    }
}
