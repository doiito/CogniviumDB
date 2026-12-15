#![forbid(unsafe_code)]

mod artifact_sort;
mod authority_plan;
mod build;
mod config;
mod distance;
#[cfg(test)]
mod encrypted_test_support;
mod memory;
mod metrics;
mod model;
pub mod partition_data;
pub mod partition_directory;
pub mod partition_generation;
pub mod partition_locality;
pub mod partition_model;
pub mod partition_quantization_model;
pub mod partition_query;
mod partition_runtime;
mod partition_search;
pub mod point_route;
mod query_memory;
mod rerank;
mod scrub;
mod topk;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use cognivium_common::{Digest, ResourceBudget, Result, SharedMemoryBudget, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::partitioning::VectorPartitionerRegistry;
use cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry;
use cognivium_index_api::{
    ArtifactOpenMode, ArtifactRangeSnapshot, CapabilitySet, ConsistencyCapability, DeltaOperation,
    ExternalBuildPlan, ExternalBuildProfiler, ExternalBuildProjection, ExternalBuildSourceShape,
    ExternalIndexBuilder, FormatVersion, Index, IndexBuildMode, IndexBuilder, IndexDelta,
    IndexDescriptor, IndexProvider, IndexQuery, IndexScrubReport, IndexStatistics, IndexWatermark,
    MutableIndex, QueryCapability, descriptor_digest, vector_score_with_spec,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, TenantId,
};

pub use config::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorPartitioning,
};
pub use metrics::{PagedVectorMetrics, PagedVectorMetricsSnapshot};
pub use point_route::PointRouteReuse;
pub use query_memory::{PagedVectorQueryMemory, PagedVectorQueryMemorySnapshot};

/// The only paged-vector artifact format accepted before the first release.
pub const PAGED_VECTOR_FORMAT: FormatVersion = FormatVersion { major: 1, minor: 3 };

use crate::model::{DocumentKey, OverlayData, VectorRecord};

#[derive(Debug, Clone)]
pub struct PagedVectorResources {
    pub page_codecs: PageCodecRuntime,
    pub query_memory: PagedVectorQueryMemory,
    pub metrics: PagedVectorMetrics,
    pub segmented_quantizers: Arc<SegmentedVectorQuantizerRegistry>,
    pub partitioners: Arc<VectorPartitionerRegistry>,
}

impl PagedVectorResources {
    pub fn new(page_codecs: PageCodecRuntime, query_memory: SharedMemoryBudget) -> Self {
        Self {
            page_codecs,
            query_memory: PagedVectorQueryMemory::new(query_memory),
            metrics: PagedVectorMetrics::default(),
            segmented_quantizers: Arc::new(SegmentedVectorQuantizerRegistry::default()),
            partitioners: Arc::new(VectorPartitionerRegistry::default()),
        }
    }

    pub fn isolated(query_memory_bytes: usize) -> Self {
        Self {
            page_codecs: PageCodecRuntime::isolated_with_builtins(),
            query_memory: PagedVectorQueryMemory::isolated(query_memory_bytes),
            metrics: PagedVectorMetrics::default(),
            segmented_quantizers: Arc::new(SegmentedVectorQuantizerRegistry::default()),
            partitioners: Arc::new(VectorPartitionerRegistry::default()),
        }
    }
}

#[derive(Debug)]
enum BaseStorage {
    Partitioned(Box<partition_runtime::PartitionRuntimeBase>),
}

#[derive(Debug)]
pub struct PagedVectorIndex {
    descriptor: IndexDescriptor,
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    base: BaseStorage,
    base_count: u64,
    base_watermark: IndexWatermark,
    base_resident_bytes: u64,
    artifact_bytes: u64,
    overlay: RwLock<Arc<OverlayData>>,
    delta_watermark: AtomicU64,
    resident_bytes: AtomicU64,
}

impl PagedVectorIndex {
    fn overlay(&self) -> Result<Arc<OverlayData>> {
        self.overlay
            .read()
            .map(|overlay| Arc::clone(&overlay))
            .map_err(|_| StableError::new("LOCK_POISONED", "paged vector overlay lock poisoned"))
    }

    fn partitioned_base(&self) -> Result<&partition_runtime::PartitionRuntimeBase> {
        let BaseStorage::Partitioned(base) = &self.base;
        Ok(base)
    }

    fn search_vector(
        &self,
        tenant: &TenantId,
        query: &[f32],
        limit: usize,
        snapshot: CommitSeq,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        if snapshot != self.watermark().delta_seq {
            return Err(StableError::new(
                "UNSUPPORTED_SNAPSHOT",
                "paged vector generation only serves its current watermark",
            ));
        }
        if limit == 0 || limit > self.config.max_query_k as usize {
            return Err(StableError::new(
                "INVALID_VECTOR_QUERY",
                "vector query limit is outside the configured range",
            ));
        }
        partition_search::search(self, tenant, query, limit, snapshot, budget)
    }
}

impl Index for PagedVectorIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let delta_seq = CommitSeq(self.delta_watermark.load(Ordering::Acquire));
        IndexWatermark {
            delta_seq,
            ..self.base_watermark
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        let result = match query {
            IndexQuery::VectorKnn {
                tenant,
                vector,
                limit,
                snapshot,
            } => self.search_vector(tenant, vector, *limit, *snapshot, budget),
            IndexQuery::VectorRerank {
                tenant,
                vector,
                candidates,
                limit,
                snapshot,
            } => rerank::search(self, tenant, vector, candidates, *limit, *snapshot, budget),
            _ => Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "paged vector provider only supports vector queries",
            )),
        };
        if let Err(error) = &result {
            self.resources.metrics.record_error(&error.code);
        }
        result
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let overlay = self.overlay()?;
        let entries = apply_entry_delta(self.base_count, overlay.entry_delta)?;
        Ok(IndexStatistics {
            entries,
            bytes: self
                .artifact_bytes
                .saturating_add(memory::overlay_bytes(&overlay)?),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        let base = self.partitioned_base()?;
        if self.descriptor.format != PAGED_VECTOR_FORMAT
            || !base.open_proof.full_artifact
            || base.record_count != self.base_count
            || base.open_proof.data.record_count != self.base_count
            || base.page_count > self.config.max_pages
        {
            return Err(corrupt("partitioned base shape is inconsistent"));
        }
        let overlay = self.overlay()?;
        let delta_watermark = CommitSeq(self.delta_watermark.load(Ordering::Acquire));
        if delta_watermark < self.base_watermark.base_seq
            || overlay.changes.len() as u64 > self.config.max_overlay_documents
            || apply_entry_delta(self.base_count, overlay.entry_delta).is_err()
        {
            return Err(corrupt("paged vector overlay shape is invalid"));
        }
        for (key, record) in &overlay.changes {
            validate_key(key)?;
            if let Some(record) = record {
                if record.source_commit > delta_watermark {
                    return Err(corrupt("overlay vector commit exceeds watermark"));
                }
                self.config
                    .validate_stored_vector(&record.vector)
                    .map_err(|_| corrupt("overlay vector is invalid"))?;
            }
        }
        Ok(())
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        scrub::scrub(self, budget)
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for PagedVectorIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            self.base_resident_bytes,
            &self.config,
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut current = self
            .overlay
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "paged vector overlay lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == DeltaOperation::Noop)
        {
            let watermark = CommitSeq(self.delta_watermark.load(Ordering::Acquire));
            if deltas.iter().any(|delta| delta.commit_seq < watermark) {
                return Err(watermark_regression());
            }
            if let Some(last) = deltas.last() {
                self.delta_watermark
                    .store(last.commit_seq.0, Ordering::Release);
            }
            return Ok(self.watermark());
        }
        let mut next = (**current).clone();
        let mut watermark = CommitSeq(self.delta_watermark.load(Ordering::Acquire));
        for delta in deltas {
            if delta.commit_seq < watermark {
                return Err(watermark_regression());
            }
            let key = DocumentKey::new(delta.tenant.as_str(), delta.resource_id.as_str());
            let prior_presence = next
                .changes
                .get(&key)
                .map(Option::is_some)
                .or(delta.prior_vector_presence)
                .ok_or_else(|| {
                    StableError::new(
                        "INDEX_DELTA_PRECONDITION",
                        "paged vector delta requires prior vector presence for a base key",
                    )
                })?;
            match delta.operation {
                DeltaOperation::Upsert => {
                    let record = delta
                        .vector
                        .as_ref()
                        .map(|vector| {
                            let vector = self.config.prepare_stored_vector(vector)?;
                            Ok(VectorRecord {
                                vector: vector.into_owned(),
                                source_commit: delta.commit_seq,
                            })
                        })
                        .transpose()?;
                    next.entry_delta =
                        update_entry_delta(next.entry_delta, prior_presence, record.is_some())?;
                    next.changes.insert(key, record);
                }
                DeltaOperation::Delete => {
                    next.entry_delta = update_entry_delta(next.entry_delta, prior_presence, false)?;
                    next.changes.insert(key, None);
                }
                DeltaOperation::Noop => {}
            }
            watermark = delta.commit_seq;
        }
        if next.changes.len() as u64 > self.config.max_overlay_documents {
            return Err(StableError::new(
                "INDEX_DELTA_LIMIT",
                "paged vector overlay exceeds its configured limit",
            ));
        }
        let resident = memory::paged_base_bytes(self.base_resident_bytes)?
            .checked_add(memory::overlay_bytes(&next)?)
            .ok_or_else(|| corrupt("paged vector resident memory overflow"))?;
        *current = Arc::new(next);
        self.delta_watermark.store(watermark.0, Ordering::Release);
        self.resident_bytes.store(resident, Ordering::Release);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

#[derive(Debug)]
pub struct PagedVectorIndexProvider {
    id: ProviderId,
    resources: PagedVectorResources,
    point_route_reuse: PointRouteReuse,
}

impl PagedVectorIndexProvider {
    pub fn new(id: ProviderId, resources: PagedVectorResources) -> Self {
        Self {
            id,
            resources,
            point_route_reuse: PointRouteReuse::Disabled,
        }
    }

    /// Enable bounded reuse only for verified sources that support it.
    pub fn with_point_route_reuse(mut self, policy: PointRouteReuse) -> Self {
        self.point_route_reuse = policy;
        self
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        config::parse_config(config).map(|(_, canonical, _)| canonical)
    }

    pub fn query_memory_snapshot(&self) -> PagedVectorQueryMemorySnapshot {
        self.resources.query_memory.snapshot()
    }

    pub fn metrics_snapshot(&self) -> PagedVectorMetricsSnapshot {
        self.resources.metrics.snapshot()
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<PagedVectorConfig> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match paged vector provider",
            ));
        }
        if descriptor.format != PAGED_VECTOR_FORMAT {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector provider only accepts pre-release format 1.3",
            ));
        }
        if descriptor.capabilities != self.capabilities_for_format(descriptor.format)? {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match paged vector provider",
            ));
        }
        let (config, _, digest) = config::parse_config(normalized_config)?;
        if config.partitioning.is_none() || config.candidate_quantization.is_none() {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector format 1.3 requires partitioning and candidate quantization",
            ));
        }
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "paged vector config does not match descriptor digest",
            ));
        }
        Ok(config)
    }

    fn validated_for_build(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<PagedVectorConfig> {
        self.validated(descriptor, normalized_config)
    }
}

impl IndexProvider for PagedVectorIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([QueryCapability::VectorKnn]),
            consistency: ConsistencyCapability::DeltaAware,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn preferred_format(&self) -> FormatVersion {
        PAGED_VECTOR_FORMAT
    }

    fn capabilities_for_format(&self, format: FormatVersion) -> Result<CapabilitySet> {
        let mut capabilities = self.capabilities();
        if format != PAGED_VECTOR_FORMAT {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector provider only accepts pre-release format 1.3",
            ));
        }
        capabilities.queries.insert(QueryCapability::VectorRerank);
        Ok(capabilities)
    }

    fn artifact_open_mode(&self) -> ArtifactOpenMode {
        ArtifactOpenMode::VerifiedRange
    }

    fn build_mode(&self) -> IndexBuildMode {
        IndexBuildMode::External
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        config::parse_config(config).map(|(_, _, digest)| digest)
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        self.validated_for_build(descriptor, normalized_config)?;
        let _ = deltas;
        Err(StableError::new(
            "INDEX_BUILD_MODE",
            "paged vector format 1.3 requires the governed external build path",
        ))
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        self.validated_for_build(&descriptor, normalized_config)?;
        Err(StableError::new(
            "INDEX_BUILD_MODE",
            "paged vector format 1.3 requires the governed external build path",
        ))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let config = self.validated_for_build(descriptor, normalized_config)?;
        let (_, canonical, _) = config::parse_config(normalized_config)?;
        build::external::builder::plan_for_with_resources(
            &config,
            &self.resources,
            &canonical,
            source,
            None,
        )
    }

    fn create_external_profiler(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        let config = self.validated_for_build(descriptor, normalized_config)?;
        Ok(Some(Box::new(
            build::external::profile::PagedVectorProfiler::new(
                descriptor.provider.clone(),
                descriptor.config_digest.clone(),
                config,
            ),
        )))
    }

    fn external_build_plan_with_projection(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
        projection: Option<&ExternalBuildProjection>,
    ) -> Result<ExternalBuildPlan> {
        let config = self.validated_for_build(descriptor, normalized_config)?;
        let (_, canonical, _) = config::parse_config(normalized_config)?;
        if let Some(projection) = projection
            && (projection.provider != descriptor.provider
                || projection.config_digest != descriptor.config_digest)
        {
            return Err(StableError::new(
                "INDEX_EXTERNAL_BUILD_BINDING",
                "vector external projection does not bind its descriptor",
            ));
        }
        build::external::builder::plan_for_with_resources(
            &config,
            &self.resources,
            &canonical,
            source,
            projection,
        )
    }

    fn create_external(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Result<Box<dyn ExternalIndexBuilder>> {
        let config = self.validated_for_build(&descriptor, normalized_config)?;
        let (_, canonical, _) = config::parse_config(normalized_config)?;
        Ok(Box::new(
            build::external::builder::PagedExternalBuilder::new(
                config,
                self.resources.clone(),
                plan,
                &canonical,
            ),
        ))
    }

    fn open_range_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactRangeSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, normalized_config)?;
        validate_artifact_binding(descriptor, artifact)?;
        partition_runtime::plan_open(&config, artifact, &self.resources, self.point_route_reuse)
            .map(|plan| plan.memory())
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, normalized_config)?;
        validate_artifact_binding(&descriptor, &artifact)?;
        let plan = partition_runtime::plan_open(
            &config,
            &artifact,
            &self.resources,
            self.point_route_reuse,
        )?;
        let base_watermark = artifact.manifest.body.seed.watermark;
        let artifact_bytes = artifact.manifest.body.total_bytes;
        let partitioned = partition_runtime::open(&config, artifact, &self.resources, &plan)?;
        let base_count = plan.record_count();
        let base_resident_bytes = partitioned.resident_bytes;
        let overlay = Arc::new(OverlayData {
            changes: BTreeMap::new(),
            entry_delta: 0,
        });
        let resident = memory::paged_base_bytes(base_resident_bytes)?
            .checked_add(memory::overlay_bytes(&overlay)?)
            .ok_or_else(|| corrupt("partition vector resident memory overflow"))?;
        let index = PagedVectorIndex {
            descriptor,
            config,
            resources: self.resources.clone(),
            base: BaseStorage::Partitioned(Box::new(partitioned)),
            base_count,
            base_watermark,
            base_resident_bytes,
            artifact_bytes,
            overlay: RwLock::new(overlay),
            delta_watermark: AtomicU64::new(base_watermark.base_seq.0),
            resident_bytes: AtomicU64::new(resident),
        };
        index.verify()?;
        Ok(Box::new(index))
    }
}

fn validate_artifact_binding(
    descriptor: &IndexDescriptor,
    artifact: &ArtifactRangeSnapshot,
) -> Result<()> {
    let seed = &artifact.manifest.body.seed;
    if seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != descriptor_digest(descriptor)?
        || seed.watermark.base_seq != seed.watermark.delta_seq
    {
        Err(StableError::new(
            "ARTIFACT_DESCRIPTOR_MISMATCH",
            "paged vector artifact is not bound to the requested descriptor",
        ))
    } else {
        Ok(())
    }
}

fn validate_key(key: &DocumentKey) -> Result<()> {
    let tenant = TenantId::parse(key.tenant.clone()).map_err(|_| corrupt_identity())?;
    ResourceId::parse(key.id.clone()).map_err(|_| corrupt_identity())?;
    if key.tenant_digest != *blake3::hash(tenant.as_str().as_bytes()).as_bytes() {
        return Err(corrupt_identity());
    }
    Ok(())
}

fn score_vector(config: &PagedVectorConfig, query: &[f32], vector: &[f32]) -> Result<f32> {
    vector_score_with_spec(config.metric_spec(), query, vector)
}

fn update_entry_delta(current: i64, before: bool, after: bool) -> Result<i64> {
    match (before, after) {
        (false, true) => current
            .checked_add(1)
            .ok_or_else(|| corrupt("paged vector entry delta overflow")),
        (true, false) => current
            .checked_sub(1)
            .ok_or_else(|| corrupt("paged vector entry delta underflow")),
        _ => Ok(current),
    }
}

fn apply_entry_delta(base: u64, delta: i64) -> Result<u64> {
    if delta >= 0 {
        base.checked_add(delta as u64)
    } else {
        base.checked_sub(delta.unsigned_abs())
    }
    .ok_or_else(|| corrupt("paged vector entry count overflow"))
}

fn candidate_set(
    domain: cognivium_types::Domain,
    snapshot: CommitSeq,
    policy_generation: Generation,
    scores: Vec<cognivium_types::ScoredId>,
) -> Result<CandidateSet> {
    let mut ids = IdSet::default();
    for score in &scores {
        ids.insert(score.id.clone());
    }
    let result = CandidateSet {
        domain,
        snapshot,
        ids,
        scores,
        filter_provenance: FilterProvenance {
            filters: vec!["tenant".into()],
            policy_generation,
        },
        authoritative_acl_checked: false,
    };
    result.validate()?;
    Ok(result)
}

fn watermark_regression() -> StableError {
    StableError::new(
        "WATERMARK_REGRESSION",
        "paged vector sequence moved backwards",
    )
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_VECTOR_CORRUPT", message)
}

fn corrupt_identity() -> StableError {
    corrupt("paged vector record identity is invalid")
}

#[cfg(test)]
mod tests;
