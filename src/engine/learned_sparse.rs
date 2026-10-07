//! Optional offline learned-sparse runtime bootstrap.
//!
//! Generation projection and query execution live in later dedicated modules;
//! this module owns configuration validation, bundle verification, Rust model
//! session construction and provider registration resources.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::IndexProvider;
use cognivium_index_api::sparse::{SparseEmbeddingProducer, SparseEmbeddingRegistry};
use cognivium_index_sparse_paged::{
    PagedSparseConfig, PagedSparseIndexProvider, PagedSparseResources,
};
use cognivium_learned_sparse_cache::DocumentReuseProducer;
pub use cognivium_learned_sparse_cache::{DocumentReuseConfig, DocumentReuseSnapshot};
use cognivium_learned_sparse_fastembed::{
    FastEmbedSpladeConfig, FastEmbedSpladeProducer, InferenceExecutionSnapshot,
    initialize_onnx_runtime,
};
use cognivium_learned_sparse_model::{ModelBundleLimits, open_verified_bundle};
use cognivium_resource_governor::{ResourceGovernor, ResourceGovernorConfig};
use cognivium_types::ProviderId;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

const INDEX_PROVIDER_ID: &str = "builtin.sparse.paged";
const MAX_MODEL_LOAD_TIMEOUT_MILLIS: u64 = 30 * 60 * 1_000;
const MAX_GENERATION_TIMEOUT_MILLIS: u64 = 24 * 60 * 60 * 1_000;
const MAX_GENERATION_SCRUB_IO_BYTES: u64 = 256 * 1024 * 1024 * 1024;
const MAX_MUTATION_TIMEOUT_MILLIS: u64 = 5 * 60 * 1_000;
const MAX_CATCH_UP_TIMEOUT_MILLIS: u64 = 24 * 60 * 60 * 1_000;
const MAX_QUERY_TIMEOUT_MILLIS: u64 = 5 * 60 * 1_000;
const MAX_QUERY_IO_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const MAX_CATCH_UP_COMMITS: u64 = 10_000_000;
const MAX_CATCH_UP_CLAIM_VERSIONS: u64 = 100_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LearnedSparseInferenceSnapshot {
    pub configured_sessions: usize,
    pub available_sessions: usize,
    pub in_use_sessions: usize,
    pub queued_waiters: usize,
    pub peak_in_use_sessions: usize,
    pub peak_queued_waiters: usize,
    pub acquisitions: u64,
    pub deadline_rejections: u64,
    pub queue_rejections: u64,
    pub execution: InferenceExecutionSnapshot,
    pub document_reuse: DocumentReuseSnapshot,
}

impl
    From<(
        cognivium_learned_sparse_fastembed::SessionPoolSnapshot,
        InferenceExecutionSnapshot,
    )> for LearnedSparseInferenceSnapshot
{
    fn from(
        (value, execution): (
            cognivium_learned_sparse_fastembed::SessionPoolSnapshot,
            InferenceExecutionSnapshot,
        ),
    ) -> Self {
        Self {
            configured_sessions: value.configured_sessions,
            available_sessions: value.available_sessions,
            in_use_sessions: value.in_use_sessions,
            queued_waiters: value.queued_waiters,
            peak_in_use_sessions: value.peak_in_use_sessions,
            peak_queued_waiters: value.peak_queued_waiters,
            acquisitions: value.acquisitions,
            deadline_rejections: value.deadline_rejections,
            queue_rejections: value.queue_rejections,
            execution,
            document_reuse: DocumentReuseSnapshot::default(),
        }
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LearnedSparseOnnxRuntimeConfig {
    pub library_path: PathBuf,
    #[serde(deserialize_with = "Digest::deserialize_strict")]
    pub library_digest: Digest,
    pub maximum_library_bytes: u64,
}

impl fmt::Debug for LearnedSparseOnnxRuntimeConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LearnedSparseOnnxRuntimeConfig")
            .field("library_path", &"<redacted>")
            .field("library_digest", &self.library_digest)
            .field("maximum_library_bytes", &self.maximum_library_bytes)
            .finish()
    }
}

impl LearnedSparseOnnxRuntimeConfig {
    fn validate(&self) -> Result<()> {
        if !self.library_path.is_absolute()
            || self.library_path.to_str().is_none()
            || self.maximum_library_bytes == 0
            || self.library_digest.algorithm != "blake3"
            || self.library_digest.value.len() != 64
            || !self
                .library_digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid(
                "learned-sparse ONNX Runtime identity or limits are invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LearnedSparseRuntimeConfig {
    pub bundle_root: PathBuf,
    pub bundle_limits: ModelBundleLimits,
    pub onnx_runtime: LearnedSparseOnnxRuntimeConfig,
    pub adapter: FastEmbedSpladeConfig,
    /// Optional document projections; Query always executes the model.
    #[serde(default)]
    pub document_reuse: DocumentReuseConfig,
    pub maximum_model_load_io_bytes: u64,
    pub model_load_timeout_millis: u64,
    pub inference_memory_hard_bytes: usize,
    /// Transient query-role tokenization/inference and typed embedding output.
    pub query_inference_memory_hard_bytes: usize,
    /// Provider-side directory/posting/candidate work.
    pub query_memory_hard_bytes: usize,
    pub maximum_query_io_bytes: u64,
    pub query_timeout_millis: u64,
    /// Staging and declared native transient memory for one buffered
    /// generation projection. This child still competes through the process
    /// retained-memory parent.
    pub generation_memory_hard_bytes: usize,
    pub generation_timeout_millis: u64,
    pub maximum_generation_scrub_io_bytes: u64,
    pub generation_scrub_timeout_millis: u64,
    /// Owned typed mutations plus the declared inference transient peak for
    /// one authoritative commit.
    pub mutation_memory_hard_bytes: usize,
    pub mutation_timeout_millis: u64,
    /// Sorted historical references retained while replaying an artifact to a
    /// fixed durable head.
    pub catch_up_memory_hard_bytes: usize,
    pub maximum_catch_up_commits: u64,
    pub maximum_catch_up_claim_versions: u64,
    pub catch_up_timeout_millis: u64,
    /// Canonical serialized [`PagedSparseConfig`]. Keeping this as bytes makes
    /// the exact descriptor digest visible at the Engine boundary.
    #[serde(rename = "provider", with = "crate::config::learned_sparse::provider")]
    pub provider_config: Vec<u8>,
}

impl fmt::Debug for LearnedSparseRuntimeConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LearnedSparseRuntimeConfig")
            .field("bundle_root", &"<redacted>")
            .field("bundle_limits", &self.bundle_limits)
            .field("onnx_runtime", &self.onnx_runtime)
            .field("adapter", &self.adapter)
            .field("document_reuse", &self.document_reuse)
            .field(
                "maximum_model_load_io_bytes",
                &self.maximum_model_load_io_bytes,
            )
            .field("model_load_timeout_millis", &self.model_load_timeout_millis)
            .field(
                "inference_memory_hard_bytes",
                &self.inference_memory_hard_bytes,
            )
            .field(
                "query_inference_memory_hard_bytes",
                &self.query_inference_memory_hard_bytes,
            )
            .field("query_memory_hard_bytes", &self.query_memory_hard_bytes)
            .field("maximum_query_io_bytes", &self.maximum_query_io_bytes)
            .field("query_timeout_millis", &self.query_timeout_millis)
            .field(
                "generation_memory_hard_bytes",
                &self.generation_memory_hard_bytes,
            )
            .field("generation_timeout_millis", &self.generation_timeout_millis)
            .field(
                "maximum_generation_scrub_io_bytes",
                &self.maximum_generation_scrub_io_bytes,
            )
            .field(
                "generation_scrub_timeout_millis",
                &self.generation_scrub_timeout_millis,
            )
            .field(
                "mutation_memory_hard_bytes",
                &self.mutation_memory_hard_bytes,
            )
            .field("mutation_timeout_millis", &self.mutation_timeout_millis)
            .field(
                "catch_up_memory_hard_bytes",
                &self.catch_up_memory_hard_bytes,
            )
            .field("maximum_catch_up_commits", &self.maximum_catch_up_commits)
            .field(
                "maximum_catch_up_claim_versions",
                &self.maximum_catch_up_claim_versions,
            )
            .field("catch_up_timeout_millis", &self.catch_up_timeout_millis)
            .field(
                "provider_config_digest",
                &Digest::blake3(&self.provider_config),
            )
            .finish()
    }
}

impl LearnedSparseRuntimeConfig {
    pub(crate) fn validate(&self, resources: &ResourceGovernorConfig) -> Result<PagedSparseConfig> {
        if !self.bundle_root.is_absolute() || self.bundle_root.to_str().is_none() {
            return Err(invalid(
                "learned-sparse bundle root must be an absolute UTF-8 path",
            ));
        }
        self.bundle_limits
            .validate()
            .map_err(|error| invalid_stable("bundle limits", error))?;
        self.onnx_runtime.validate()?;
        self.document_reuse
            .validate()
            .map_err(|error| invalid_stable("document reuse", error))?;
        if self.document_reuse.enabled() {
            resources
                .validate_child_memory_limit(self.document_reuse.memory_hard_bytes as usize)
                .map_err(runtime_error)?;
        }
        self.adapter
            .validate()
            .map_err(|error| invalid_stable("adapter", error))?;
        if self.maximum_model_load_io_bytes == 0
            || self.model_load_timeout_millis == 0
            || self.model_load_timeout_millis > MAX_MODEL_LOAD_TIMEOUT_MILLIS
            || self.generation_timeout_millis == 0
            || self.generation_timeout_millis > MAX_GENERATION_TIMEOUT_MILLIS
            || self.maximum_generation_scrub_io_bytes == 0
            || self.maximum_generation_scrub_io_bytes > MAX_GENERATION_SCRUB_IO_BYTES
            || self.generation_scrub_timeout_millis == 0
            || self.generation_scrub_timeout_millis > MAX_GENERATION_TIMEOUT_MILLIS
            || self.mutation_timeout_millis == 0
            || self.mutation_timeout_millis > MAX_MUTATION_TIMEOUT_MILLIS
            || self.maximum_catch_up_commits == 0
            || self.maximum_catch_up_commits > MAX_CATCH_UP_COMMITS
            || self.maximum_catch_up_claim_versions == 0
            || self.maximum_catch_up_claim_versions > MAX_CATCH_UP_CLAIM_VERSIONS
            || self.catch_up_timeout_millis == 0
            || self.catch_up_timeout_millis > MAX_CATCH_UP_TIMEOUT_MILLIS
            || self.maximum_query_io_bytes == 0
            || self.maximum_query_io_bytes > MAX_QUERY_IO_BYTES
            || self.query_timeout_millis == 0
            || self.query_timeout_millis > MAX_QUERY_TIMEOUT_MILLIS
            || usize::try_from(self.adapter.resident_memory_reservation_bytes)
                .map_or(true, |bytes| bytes > self.inference_memory_hard_bytes)
        {
            return Err(invalid("learned-sparse runtime limits are inconsistent"));
        }
        resources
            .validate_child_memory_limit(self.inference_memory_hard_bytes)
            .map_err(|error| invalid_stable("inference memory", error))?;
        resources
            .validate_child_memory_limit(self.query_inference_memory_hard_bytes)
            .map_err(|error| invalid_stable("query inference memory", error))?;
        resources
            .validate_child_memory_limit(self.query_memory_hard_bytes)
            .map_err(|error| invalid_stable("query memory", error))?;
        resources
            .validate_child_memory_limit(self.generation_memory_hard_bytes)
            .map_err(|error| invalid_stable("generation memory", error))?;
        resources
            .validate_child_memory_limit(self.mutation_memory_hard_bytes)
            .map_err(|error| invalid_stable("mutation memory", error))?;
        resources
            .validate_child_memory_limit(self.catch_up_memory_hard_bytes)
            .map_err(|error| invalid_stable("catch-up memory", error))?;
        let provider: PagedSparseConfig =
            serde_json::from_slice(&self.provider_config).map_err(|error| {
                invalid(format!(
                    "learned-sparse provider config is invalid: {error}"
                ))
            })?;
        provider
            .validate()
            .map_err(|error| invalid_stable("provider config", error))?;
        if provider
            .minimum_query_memory_bytes()
            .map_err(|error| invalid_stable("provider query memory", error))?
            > self.query_memory_hard_bytes
        {
            return Err(invalid(
                "learned-sparse query pool cannot admit its minimum posting read plan",
            ));
        }
        let canonical = serde_json::to_vec(&provider).map_err(|error| {
            invalid(format!(
                "learned-sparse provider config is invalid: {error}"
            ))
        })?;
        if canonical != self.provider_config {
            return Err(invalid(
                "learned-sparse provider config must use canonical JSON",
            ));
        }
        Ok(provider)
    }
}

pub(super) fn validate_config(
    config: Option<&LearnedSparseRuntimeConfig>,
    resources: &ResourceGovernorConfig,
) -> Result<()> {
    if let Some(config) = config {
        config.validate(resources)?;
    }
    Ok(())
}

pub(super) struct LearnedSparseRuntime {
    provider: Arc<PagedSparseIndexProvider>,
    inference_producer: Arc<FastEmbedSpladeProducer>,
    document_reuse: Option<Arc<DocumentReuseProducer>>,
    producers: SparseEmbeddingRegistry,
    model_provider_id: ProviderId,
    provider_config: Vec<u8>,
    provider_config_digest: Digest,
    generation_memory: SharedMemoryBudget,
    mutation_memory: SharedMemoryBudget,
    catch_up_memory: SharedMemoryBudget,
    query_inference_memory: SharedMemoryBudget,
    maximum_generation_entries: usize,
    maximum_entries_per_document: usize,
    maximum_apply_io_bytes: u64,
    generation_timeout: Duration,
    maximum_generation_scrub_io_bytes: u64,
    generation_scrub_timeout: Duration,
    mutation_timeout: Duration,
    maximum_catch_up_commits: u64,
    maximum_catch_up_claim_versions: usize,
    catch_up_timeout: Duration,
    maximum_query_io_bytes: u64,
    query_timeout: Duration,
}

impl fmt::Debug for LearnedSparseRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LearnedSparseRuntime")
            .field("provider", &self.provider.provider_id())
            .field("model_provider_id", &self.model_provider_id)
            .field(
                "provider_config_digest",
                &Digest::blake3(&self.provider_config),
            )
            .finish_non_exhaustive()
    }
}

impl LearnedSparseRuntime {
    pub(super) fn open_optional(
        config: Option<&LearnedSparseRuntimeConfig>,
        governor: &ResourceGovernor,
    ) -> Result<Option<Self>> {
        config
            .map(|config| Self::open(config, governor))
            .transpose()
    }

    fn open(config: &LearnedSparseRuntimeConfig, governor: &ResourceGovernor) -> Result<Self> {
        let provider_config = config.validate(governor.config())?;
        let inference_memory = governor
            .memory_pool(config.inference_memory_hard_bytes)
            .map_err(runtime_error)?;
        let query_memory = governor
            .memory_pool(config.query_memory_hard_bytes)
            .map_err(runtime_error)?;
        let query_inference_memory = governor
            .memory_pool(config.query_inference_memory_hard_bytes)
            .map_err(runtime_error)?;
        let generation_memory = governor
            .memory_pool(config.generation_memory_hard_bytes)
            .map_err(runtime_error)?;
        let mutation_memory = governor
            .memory_pool(config.mutation_memory_hard_bytes)
            .map_err(runtime_error)?;
        let catch_up_memory = governor
            .memory_pool(config.catch_up_memory_hard_bytes)
            .map_err(runtime_error)?;
        let mut budget = ResourceBudget::new(
            1,
            config.maximum_model_load_io_bytes,
            Deadline::after(Duration::from_millis(config.model_load_timeout_millis)),
        );
        let bundle = open_verified_bundle(&config.bundle_root, config.bundle_limits, &mut budget)
            .map_err(runtime_error)?;
        if bundle.manifest().identity != provider_config.model {
            return Err(Error::InvalidInput(
                "learned-sparse bundle identity does not match provider config".into(),
            ));
        }
        initialize_onnx_runtime(
            &config.onnx_runtime.library_path,
            &config.onnx_runtime.library_digest,
            config.onnx_runtime.maximum_library_bytes,
            &mut budget,
        )
        .map_err(runtime_error)?;
        let model_provider_id = provider_config.model.provider_id.clone();
        let maximum_generation_entries = usize::try_from(
            provider_config.build.documents.maximum_total_sparse_entries,
        )
        .map_err(|_| invalid("learned-sparse generation entry limit exceeds this architecture"))?;
        let maximum_entries_per_document =
            usize::try_from(provider_config.delta.maximum_entries_per_document).map_err(|_| {
                invalid("learned-sparse mutation entry limit exceeds this architecture")
            })?;
        let maximum_catch_up_claim_versions =
            usize::try_from(config.maximum_catch_up_claim_versions).map_err(|_| {
                invalid("learned-sparse catch-up version limit exceeds this architecture")
            })?;
        let inference_producer = Arc::new(
            FastEmbedSpladeProducer::from_verified_bundle(
                &bundle,
                config.adapter,
                &inference_memory,
                &mut budget,
            )
            .map_err(runtime_error)?,
        );
        let producers = SparseEmbeddingRegistry::default();
        let producer: Arc<dyn SparseEmbeddingProducer> = inference_producer.clone();
        let document_reuse = if config.document_reuse.enabled() {
            let cache_memory = governor
                .memory_pool(config.document_reuse.memory_hard_bytes as usize)
                .map_err(runtime_error)?;
            Some(Arc::new(
                DocumentReuseProducer::new(producer.clone(), config.document_reuse, cache_memory)
                    .map_err(runtime_error)?,
            ))
        } else {
            None
        };
        let producer: Arc<dyn SparseEmbeddingProducer> = match &document_reuse {
            Some(cached) => cached.clone(),
            None => producer,
        };
        producers.register(producer).map_err(runtime_error)?;
        let provider = Arc::new(PagedSparseIndexProvider::new(
            ProviderId::parse(INDEX_PROVIDER_ID).map_err(runtime_error)?,
            PagedSparseResources::new(query_memory),
        ));
        provider
            .validate(&config.provider_config)
            .map_err(runtime_error)?;
        Ok(Self {
            provider,
            inference_producer,
            document_reuse,
            producers,
            model_provider_id,
            provider_config_digest: Digest::blake3(&config.provider_config),
            provider_config: config.provider_config.clone(),
            generation_memory,
            mutation_memory,
            catch_up_memory,
            query_inference_memory,
            maximum_generation_entries,
            maximum_entries_per_document,
            maximum_apply_io_bytes: provider_config.delta.maximum_apply_io_bytes,
            generation_timeout: Duration::from_millis(config.generation_timeout_millis),
            maximum_generation_scrub_io_bytes: config.maximum_generation_scrub_io_bytes,
            generation_scrub_timeout: Duration::from_millis(config.generation_scrub_timeout_millis),
            mutation_timeout: Duration::from_millis(config.mutation_timeout_millis),
            maximum_catch_up_commits: config.maximum_catch_up_commits,
            maximum_catch_up_claim_versions,
            catch_up_timeout: Duration::from_millis(config.catch_up_timeout_millis),
            maximum_query_io_bytes: config.maximum_query_io_bytes,
            query_timeout: Duration::from_millis(config.query_timeout_millis),
        })
    }

    pub(super) fn provider(&self) -> Arc<dyn IndexProvider> {
        self.provider.clone()
    }

    pub(super) fn producer(&self) -> Result<Arc<dyn SparseEmbeddingProducer>> {
        self.producers
            .producer(&self.model_provider_id)
            .map_err(runtime_error)
    }

    pub(super) fn inference_snapshot(&self) -> Result<LearnedSparseInferenceSnapshot> {
        let pool = self
            .inference_producer
            .pool_snapshot()
            .map_err(runtime_error)?;
        let mut snapshot: LearnedSparseInferenceSnapshot =
            (pool, self.inference_producer.execution_snapshot()).into();
        if let Some(cached) = &self.document_reuse {
            snapshot.document_reuse = cached.snapshot().map_err(runtime_error)?;
        }
        Ok(snapshot)
    }

    pub(super) fn generation_memory(&self) -> &SharedMemoryBudget {
        &self.generation_memory
    }

    pub(super) fn mutation_memory(&self) -> &SharedMemoryBudget {
        &self.mutation_memory
    }

    pub(super) fn catch_up_memory(&self) -> &SharedMemoryBudget {
        &self.catch_up_memory
    }

    pub(super) fn query_inference_memory(&self) -> &SharedMemoryBudget {
        &self.query_inference_memory
    }

    pub(super) fn generation_budget(&self) -> ResourceBudget {
        ResourceBudget::new(
            self.maximum_generation_entries,
            0,
            Deadline::after(self.generation_timeout),
        )
    }

    pub(super) fn scrub_budget(&self) -> ResourceBudget {
        ResourceBudget::new(
            self.maximum_generation_entries,
            self.maximum_generation_scrub_io_bytes,
            Deadline::after(self.generation_scrub_timeout),
        )
    }

    pub(super) fn online_deadline(&self) -> Deadline {
        Deadline::after(self.mutation_timeout)
    }

    pub(super) fn catch_up_deadline(&self) -> Deadline {
        Deadline::after(self.catch_up_timeout)
    }

    pub(super) fn inference_budget(
        &self,
        documents: usize,
        deadline: Deadline,
    ) -> Result<ResourceBudget> {
        let candidates = documents
            .checked_mul(self.maximum_entries_per_document)
            .ok_or_else(|| invalid("learned-sparse mutation candidate budget overflows"))?;
        Ok(ResourceBudget::new(candidates, 0, deadline))
    }

    pub(super) fn apply_budget(&self, deadline: Deadline) -> ResourceBudget {
        ResourceBudget::new(0, self.maximum_apply_io_bytes, deadline)
    }

    pub(super) fn maximum_catch_up_commits(&self) -> u64 {
        self.maximum_catch_up_commits
    }

    pub(super) fn maximum_catch_up_claim_versions(&self) -> usize {
        self.maximum_catch_up_claim_versions
    }

    pub(super) fn query_deadline(&self) -> Deadline {
        Deadline::after(self.query_timeout)
    }

    pub(super) fn query_io_bytes(&self) -> u64 {
        self.maximum_query_io_bytes
    }

    pub(super) fn provider_config_digest(&self) -> &Digest {
        &self.provider_config_digest
    }

    pub(super) fn require_provider_config(&self, config: &[u8]) -> Result<()> {
        require_provider_config_identity(
            self.provider.as_ref(),
            &self.provider_config_digest,
            config,
        )
    }
}

fn require_provider_config_identity(
    provider: &dyn IndexProvider,
    expected: &Digest,
    config: &[u8],
) -> Result<()> {
    let actual = provider.validate(config).map_err(runtime_error)?;
    if &actual != expected {
        return Err(invalid(
            "claim-sparse provider config differs from the loaded model runtime",
        ));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> Error {
    Error::InvalidInput(message.into())
}

fn invalid_stable(context: &str, error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("learned-sparse {context}: {}", error.message))
}

fn runtime_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable
        || matches!(
            error.code.as_str(),
            "BUDGET_EXCEEDED"
                | "MEMORY_BUDGET_EXCEEDED"
                | "ARTIFACT_MEMORY"
                | "INDEX_MEMORY"
                | "DEVICE_IO_BACKPRESSURE"
        )
    {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!(
            "learned-sparse runtime {}: {}",
            error.code, error.message
        ))
    }
}

#[cfg(test)]
mod tests {
    mod config_identity;
    mod document_reuse;
    mod pipeline_identity;

    use super::*;
    use cognivium_index_api::FormatVersion;
    use cognivium_index_api::sparse::{SparseModelIdentity, SparseOutputTransform};
    use cognivium_index_sparse_paged::{
        BufferedSparseArtifactLimits, DocumentDirectoryLimits, PagedSparseQueryLimits,
        PostingArtifactBuildLimits, PostingExtentReadLimits, PostingPageLimits,
        SparseArtifactMetaLimits, SparseDeltaLimits, TermDirectoryLimits,
    };

    use crate::engine::{Database, DatabaseConfig};

    fn invalid_config(path: PathBuf) -> LearnedSparseRuntimeConfig {
        LearnedSparseRuntimeConfig {
            bundle_root: path,
            bundle_limits: ModelBundleLimits::default(),
            onnx_runtime: LearnedSparseOnnxRuntimeConfig {
                library_path: PathBuf::from("/opt/cognivium/libonnxruntime.so"),
                library_digest: Digest::blake3(b"runtime"),
                maximum_library_bytes: 512 * 1024 * 1024,
            },
            adapter: FastEmbedSpladeConfig::default(),
            document_reuse: DocumentReuseConfig::default(),
            maximum_model_load_io_bytes: 1,
            model_load_timeout_millis: 1,
            inference_memory_hard_bytes: 3 * 1024 * 1024 * 1024,
            query_inference_memory_hard_bytes: 1024,
            query_memory_hard_bytes: 1024,
            maximum_query_io_bytes: 1,
            query_timeout_millis: 1,
            generation_memory_hard_bytes: 1024,
            generation_timeout_millis: 1,
            maximum_generation_scrub_io_bytes: 1,
            generation_scrub_timeout_millis: 1,
            mutation_memory_hard_bytes: 1024,
            mutation_timeout_millis: 1,
            catch_up_memory_hard_bytes: 1024,
            maximum_catch_up_commits: 1,
            maximum_catch_up_claim_versions: 1,
            catch_up_timeout_millis: 1,
            provider_config: b"{}".to_vec(),
        }
    }

    fn valid_provider_config() -> Vec<u8> {
        let terms = TermDirectoryLimits {
            leaf_page_bytes: 32 * 1024,
            maximum_root_bytes: 4 * 1024 * 1024,
            maximum_entries: 100_000,
            maximum_leaves: 100_000,
            maximum_tenant_bytes: 256,
            maximum_resource_id_bytes: 512,
            maximum_directory_bytes: 1024 * 1024 * 1024,
        };
        let documents = DocumentDirectoryLimits {
            leaf_page_bytes: 32 * 1024,
            maximum_root_bytes: 4 * 1024 * 1024,
            maximum_entries: 100_000,
            maximum_leaves: 100_000,
            maximum_tenant_bytes: 256,
            maximum_resource_id_bytes: 512,
            maximum_directory_bytes: 1024 * 1024 * 1024,
            maximum_total_sparse_entries: 10_000_000,
        };
        let page = PostingPageLimits {
            maximum_page_bytes: 32 * 1024,
            maximum_records: 1_024,
            maximum_tenant_bytes: 256,
            maximum_resource_id_bytes: 512,
        };
        let meta = SparseArtifactMetaLimits {
            maximum_meta_bytes: 256 * 1024,
            maximum_documents: 100_000,
            maximum_terms: 100_000,
            maximum_postings: 10_000_000,
            maximum_pages: 1_000_000,
            maximum_binary_file_bytes: 4 * 1024 * 1024 * 1024,
        };
        let model = SparseModelIdentity {
            provider_id: ProviderId::parse("fixture.splade").unwrap(),
            format: FormatVersion { major: 1, minor: 0 },
            revision: "fixture-v1".into(),
            model_digest: Digest::blake3(b"model"),
            tokenizer_digest: Digest::blake3(b"tokenizer"),
            vocabulary_digest: Digest::blake3(b"vocabulary"),
            pipeline_digest: Digest::blake3(b"fixture-pipeline"),
            vocabulary_size: 32_000,
            output_transform: SparseOutputTransform::SpladeMaxLog1pRelu,
        };
        let config = PagedSparseConfig {
            model,
            build: BufferedSparseArtifactLimits {
                postings: PostingArtifactBuildLimits {
                    page,
                    directory: terms,
                    maximum_terms: 100_000,
                    maximum_total_postings: 10_000_000,
                    maximum_postings_bytes: 4 * 1024 * 1024 * 1024,
                },
                documents,
                meta,
                maximum_entries_per_document: 2_048,
            },
            query: PagedSparseQueryLimits {
                meta,
                terms,
                documents,
                postings: PostingExtentReadLimits {
                    page,
                    maximum_extent_bytes: 32 * 1024 * 1024,
                    maximum_pages: 1_024,
                    maximum_postings: 100_000,
                },
                maximum_query_non_zero: 2_048,
                maximum_result_limit: 10_000,
                maximum_query_candidates: 1_000_000,
                maximum_query_io_bytes: 1024 * 1024 * 1024,
                candidate_memory_bytes: 256,
                decoded_posting_memory_bytes: 640,
                fixed_query_memory_bytes: 64 * 1024,
            },
            delta: SparseDeltaLimits {
                maximum_documents: 100_000,
                maximum_total_entries: 10_000_000,
                maximum_entries_per_document: 2_048,
                maximum_changed_documents: 10_000,
                maximum_overlay_postings: 1_000_000,
                maximum_resident_bytes: 256 * 1024 * 1024,
                maximum_apply_io_bytes: 256 * 1024 * 1024,
            },
            external: cognivium_index_sparse_paged::SparseExternalBuildConfig::default(),
            maximum_open_io_bytes: 16 * 1024 * 1024,
            open_deadline_millis: 30_000,
            scrub_buffer_bytes: 1024 * 1024,
            overlay_pool_bytes: 512 * 1024 * 1024,
        };
        config.validate().unwrap();
        serde_json::to_vec(&config).unwrap()
    }

    fn valid_config(path: PathBuf) -> LearnedSparseRuntimeConfig {
        LearnedSparseRuntimeConfig {
            bundle_root: path,
            bundle_limits: ModelBundleLimits::default(),
            onnx_runtime: LearnedSparseOnnxRuntimeConfig {
                library_path: PathBuf::from("/opt/cognivium/libonnxruntime.so"),
                library_digest: Digest::blake3(b"runtime"),
                maximum_library_bytes: 512 * 1024 * 1024,
            },
            adapter: FastEmbedSpladeConfig::default(),
            document_reuse: DocumentReuseConfig::default(),
            maximum_model_load_io_bytes: 16 * 1024 * 1024 * 1024,
            model_load_timeout_millis: 60_000,
            inference_memory_hard_bytes: 3 * 1024 * 1024 * 1024,
            query_inference_memory_hard_bytes: 64 * 1024 * 1024,
            query_memory_hard_bytes: 512 * 1024 * 1024,
            maximum_query_io_bytes: 4 * 1024 * 1024 * 1024,
            query_timeout_millis: 30_000,
            generation_memory_hard_bytes: 512 * 1024 * 1024,
            generation_timeout_millis: 60_000,
            maximum_generation_scrub_io_bytes: 16 * 1024 * 1024 * 1024,
            generation_scrub_timeout_millis: 60_000,
            mutation_memory_hard_bytes: 64 * 1024 * 1024,
            mutation_timeout_millis: 30_000,
            catch_up_memory_hard_bytes: 64 * 1024 * 1024,
            maximum_catch_up_commits: 1_000_000,
            maximum_catch_up_claim_versions: 1_000_000,
            catch_up_timeout_millis: 60_000,
            provider_config: valid_provider_config(),
        }
    }

    #[test]
    fn disabled_runtime_is_a_zero_work_configuration() {
        validate_config(None, &ResourceGovernorConfig::default()).unwrap();
        let root = tempfile::tempdir().unwrap();
        let database = Database::open(DatabaseConfig::new(root.path())).unwrap();
        assert_eq!(database.metrics().unwrap().learned_sparse_inference, None);
    }

    #[test]
    fn inference_snapshot_is_complete_and_serializes_without_sensitive_fields() {
        let snapshot = LearnedSparseInferenceSnapshot::from((
            cognivium_learned_sparse_fastembed::SessionPoolSnapshot {
                configured_sessions: 3,
                available_sessions: 1,
                in_use_sessions: 2,
                queued_waiters: 4,
                peak_in_use_sessions: 3,
                peak_queued_waiters: 7,
                acquisitions: 11,
                deadline_rejections: 13,
                queue_rejections: 17,
            },
            InferenceExecutionSnapshot {
                input_records_total: 19,
                ..Default::default()
            },
        ));
        let value = serde_json::to_value(snapshot).unwrap();
        assert_eq!(value["configured_sessions"], 3);
        assert_eq!(value["queue_rejections"], 17);
        assert_eq!(value.as_object().unwrap().len(), 11);
        assert_eq!(value["document_reuse"]["enabled"], false);
        assert_eq!(value["document_reuse"].as_object().unwrap().len(), 6);
        assert_eq!(value["execution"]["input_records_total"], 19);
        assert_eq!(value["execution"].as_object().unwrap().len(), 8);
        assert_eq!(
            value["execution"]["cancellation"]["active_registrations"],
            0
        );
        assert_eq!(value["execution"]["cancellation"]["faulted"], false);
        assert_eq!(value["execution"]["forward"].as_object().unwrap().len(), 5);
    }

    #[test]
    fn relative_path_is_rejected_before_provider_or_bundle_parsing() {
        let config = invalid_config(PathBuf::from("relative/model"));
        let error = config
            .validate(&ResourceGovernorConfig::default())
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }

    #[test]
    fn invalid_runtime_config_is_rejected_before_database_directory_creation() {
        let root = tempfile::tempdir().unwrap();
        let database_root = root.path().join("database");
        let mut database = DatabaseConfig::new(&database_root);
        database.learned_sparse = Some(invalid_config(PathBuf::from("relative/model")));
        assert!(Database::open(database).is_err());
        assert!(!database_root.exists());
    }

    #[test]
    fn verified_offline_bundle_failure_is_redacted_and_does_not_contact_a_registry() {
        let root = tempfile::tempdir().unwrap();
        let missing = root.path().join("missing-model");
        let config = valid_config(missing.clone());
        config.validate(&ResourceGovernorConfig::default()).unwrap();
        let governor = ResourceGovernor::new(ResourceGovernorConfig::default()).unwrap();
        let error = LearnedSparseRuntime::open_optional(Some(&config), &governor).unwrap_err();
        let rendered = error.to_string();
        assert!(!rendered.contains(missing.to_str().unwrap()));
        assert!(rendered.contains("learned-sparse runtime"));
        assert_eq!(governor.retained_memory().usage().used, 0);
    }

    #[test]
    fn debug_redacts_bundle_path_and_provider_bytes() {
        let secret = "/models/customer-secret/model";
        let runtime_secret = "/runtime/customer-secret/libonnxruntime.so";
        let mut config = invalid_config(PathBuf::from(secret));
        config.onnx_runtime.library_path = PathBuf::from(runtime_secret);
        let debug = format!("{config:?}");
        assert!(!debug.contains(secret));
        assert!(!debug.contains(runtime_secret));
        assert!(!debug.contains("provider_config: []"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn malformed_runtime_digest_is_rejected_before_bundle_io() {
        let mut config = valid_config(PathBuf::from("/models/not-opened"));
        config.onnx_runtime.library_digest.value = "A".repeat(64);
        let error = config
            .validate(&ResourceGovernorConfig::default())
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }
}
