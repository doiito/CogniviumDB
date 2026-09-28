#![forbid(unsafe_code)]

mod artifact_sort;
mod build;
mod config;
mod distance;
mod format;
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
mod quantized_search;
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
use cognivium_index_api::segmented_quantization::{
    SegmentedVectorQuantizationModel, SegmentedVectorQuantizerRegistry,
};
use cognivium_index_api::{
    ArtifactOpenMode, ArtifactRangeSnapshot, ArtifactSetProducer, CapabilitySet,
    ConsistencyCapability, DeltaOperation, ExternalBuildPlan, ExternalBuildProfiler,
    ExternalBuildProjection, ExternalBuildSourceShape, ExternalIndexBuilder, FormatVersion, Index,
    IndexBuildMode, IndexBuildOutput, IndexBuilder, IndexDelta, IndexDescriptor, IndexProvider,
    IndexQuery, IndexScrubReport, IndexStatistics, IndexVerificationReport, IndexWatermark,
    MutableIndex, QueryCapability, descriptor_digest, vector_score_with_spec,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, TenantId,
};
use serde::{Deserialize, Serialize};

pub use config::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorPartitioning,
};
pub use metrics::{PagedVectorMetrics, PagedVectorMetricsSnapshot};
pub use query_memory::{PagedVectorQueryMemory, PagedVectorQueryMemorySnapshot};

use crate::build::PagedArtifactProducer;
use crate::format::{
    DataIndex, DirectoryIndex, PageRouteIndex, QuantizedDataIndex, TenantScanContext,
};
use crate::model::{DocumentKey, OverlayData, VectorRecord};
use crate::topk::StableTopK;

pub(crate) const META_FILE: &str = "vector.meta.json";
pub(crate) const DIRECTORY_FILE: &str = "vector.directory.bin";
pub(crate) const PAGE_ROUTE_FILE: &str = "vector.page-route.bin";
pub(crate) const DATA_FILE: &str = "vector.data.bin";
pub(crate) const QUANT_MODEL_FILE: &str = "vector.quant-model.bin";
pub(crate) const QUANT_DIRECTORY_FILE: &str = "vector.quant-directory.bin";
pub(crate) const QUANT_ROUTE_FILE: &str = "vector.quant-route.bin";
pub(crate) const QUANT_DATA_FILE: &str = "vector.quant-data.bin";
const MAX_QUANT_MODEL_BYTES: u64 = 16 * 1024 * 1024;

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ArtifactMetadata {
    format: FormatVersion,
    config: PagedVectorConfig,
    vector_count: u64,
    tenant_count: u64,
    page_count: u64,
    directory_bytes: u64,
    data_bytes: u64,
    raw_pages: u64,
    compressed_pages: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    page_route: Option<PageRouteMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    candidate_quantization: Option<CandidateQuantizationMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct PageRouteMetadata {
    bytes: u64,
    nodes: u64,
    leaves: u64,
    entries: u64,
    maximum_height: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct CandidateQuantizationMetadata {
    provider_id: String,
    provider_format: FormatVersion,
    model_digest: Digest,
    model_bytes: u64,
    directory_bytes: u64,
    route: PageRouteMetadata,
    data_bytes: u64,
    page_count: u64,
}

#[derive(Debug)]
enum BaseStorage {
    Memory(Arc<BTreeMap<DocumentKey, VectorRecord>>),
    Paged {
        directory: DirectoryIndex,
        data: DataIndex,
        routes: Option<Box<PageRouteIndex>>,
        quantized: Option<Box<QuantizedBase>>,
        artifact: Box<ArtifactRangeSnapshot>,
    },
    Partitioned(Box<partition_runtime::PartitionRuntimeBase>),
}

#[derive(Debug)]
struct QuantizedBase {
    directory: DirectoryIndex,
    routes: PageRouteIndex,
    data: QuantizedDataIndex,
    model: Box<dyn SegmentedVectorQuantizationModel>,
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
        if partition_search::is_partitioned(self) {
            return partition_search::search(self, tenant, query, limit, snapshot, budget);
        }
        if let Some(result) =
            quantized_search::search(self, tenant, query, limit, snapshot, budget)?
        {
            return Ok(result);
        }
        let _query_memory = self
            .resources
            .query_memory
            .reserve(memory::query_scratch_bytes(&self.config, limit)?)?;
        let query = self.config.prepare_query_vector(query)?;
        let overlay = self.overlay()?;
        let overlay_work = overlay
            .changes
            .keys()
            .filter(|key| key.tenant == tenant.as_str())
            .count();
        self.resources.metrics.record_overlay_records(overlay_work);
        budget.consume_candidates(overlay_work)?;
        let mut top = StableTopK::new(limit);
        match &self.base {
            BaseStorage::Memory(records) => {
                let base_work = records
                    .keys()
                    .filter(|key| key.tenant == tenant.as_str())
                    .count();
                budget.consume_candidates(base_work)?;
                for (key, record) in records
                    .iter()
                    .filter(|(key, _)| key.tenant == tenant.as_str())
                {
                    budget.check_deadline()?;
                    if overlay.changes.contains_key(key) {
                        continue;
                    }
                    top.insert(
                        ResourceId::parse(key.id.clone()).map_err(|_| corrupt_identity())?,
                        score_vector(&self.config, &query, &record.vector)?,
                    );
                }
            }
            BaseStorage::Paged {
                directory, data, ..
            } => {
                if let Some(location) =
                    directory.find_tenant_budgeted(tenant, budget, &self.resources.metrics)?
                {
                    budget.consume_candidates(usize::try_from(location.record_count).map_err(
                        |_| {
                            StableError::new(
                                "BUDGET_EXCEEDED",
                                "tenant vector count exceeds address space",
                            )
                        },
                    )?)?;
                    budget.consume_io(location.data_end - location.data_start)?;
                    data.scan_tenant(
                        tenant,
                        location,
                        TenantScanContext {
                            base_watermark: self.base_watermark.base_seq,
                            config: &self.config,
                            codecs: &self.resources.page_codecs,
                            metrics: &self.resources.metrics,
                        },
                        |resource, _, vector| {
                            let key = DocumentKey::new(tenant.as_str(), resource.as_str());
                            if !overlay.changes.contains_key(&key) {
                                top.insert(
                                    resource.clone(),
                                    distance::score_bytes(
                                        self.config.metric_spec(),
                                        &query,
                                        vector,
                                    )?,
                                );
                            }
                            Ok(())
                        },
                    )?;
                }
            }
            BaseStorage::Partitioned(_) => unreachable!("partition search returned above"),
        }
        for (key, record) in overlay
            .changes
            .iter()
            .filter(|(key, _)| key.tenant == tenant.as_str())
        {
            budget.check_deadline()?;
            if let Some(record) = record {
                top.insert(
                    ResourceId::parse(key.id.clone()).map_err(|_| corrupt_identity())?,
                    score_vector(&self.config, &query, &record.vector)?,
                );
            }
        }
        candidate_set(
            self.descriptor.domain,
            snapshot,
            self.base_watermark.policy_generation,
            top.finish(),
        )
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
        match &self.base {
            BaseStorage::Memory(records) => {
                if records.len() as u64 != self.base_count {
                    return Err(corrupt("in-memory base count is invalid"));
                }
                for (key, record) in records.iter() {
                    validate_key(key)?;
                    if record.source_commit > self.base_watermark.base_seq {
                        return Err(corrupt("base vector commit exceeds watermark"));
                    }
                    format::validate_vector(&self.config, &record.vector)
                        .map_err(|_| corrupt("base vector is invalid"))?;
                }
            }
            BaseStorage::Paged {
                directory,
                data,
                routes,
                quantized,
                ..
            } => {
                if directory.record_count != self.base_count
                    || data.record_count() != self.base_count
                    || data.page_count() > self.config.max_pages
                    || (self.descriptor.format.minor >= 1) != routes.is_some()
                    || routes.as_ref().is_some_and(|routes| {
                        let summary = routes.summary();
                        summary.entry_count != data.page_count()
                            || summary.tenant_count != directory.tenant_count
                    })
                    || quantized.as_ref().is_some_and(|quantized| {
                        quantized.directory.record_count != self.base_count
                            || quantized.data.record_count() != self.base_count
                            || quantized.data.page_count() != data.page_count()
                            || quantized.routes.summary().entry_count != data.page_count()
                            || quantized.routes.summary().tenant_count != directory.tenant_count
                    })
                {
                    return Err(corrupt("paged base shape is inconsistent"));
                }
            }
            BaseStorage::Partitioned(base) => {
                if self.descriptor.format != (FormatVersion { major: 1, minor: 3 })
                    || !base.open_proof.full_artifact
                    || base.record_count != self.base_count
                    || base.open_proof.data.record_count != self.base_count
                    || base.page_count > self.config.max_pages
                {
                    return Err(corrupt("partitioned base shape is inconsistent"));
                }
            }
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
                format::validate_vector(&self.config, &record.vector)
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
                .or_else(|| match &self.base {
                    BaseStorage::Memory(records) => Some(records.contains_key(&key)),
                    BaseStorage::Paged { .. } | BaseStorage::Partitioned(_) => {
                        delta.prior_vector_presence
                    }
                })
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
struct Builder {
    descriptor: IndexDescriptor,
    config: PagedVectorConfig,
    resources: PagedVectorResources,
    records: BTreeMap<DocumentKey, VectorRecord>,
    watermark: CommitSeq,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        let mut records = self.records.clone();
        let mut watermark = self.watermark;
        for delta in deltas {
            if delta.commit_seq < watermark {
                return Err(watermark_regression());
            }
            let key = DocumentKey::new(delta.tenant.as_str(), delta.resource_id.as_str());
            match delta.operation {
                DeltaOperation::Upsert => {
                    if let Some(vector) = &delta.vector {
                        let vector = self.config.prepare_stored_vector(vector)?;
                        records.insert(
                            key,
                            VectorRecord {
                                vector: vector.into_owned(),
                                source_commit: delta.commit_seq,
                            },
                        );
                    } else {
                        records.remove(&key);
                    }
                }
                DeltaOperation::Delete => {
                    records.remove(&key);
                }
                DeltaOperation::Noop => {}
            }
            watermark = delta.commit_seq;
        }
        if records.len() as u64 > self.config.max_documents {
            return Err(StableError::new(
                "INDEX_BUILD_LIMIT",
                "paged vector count exceeds configured limit",
            ));
        }
        self.records = records;
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let records = Arc::new(self.records);
        let producer = PagedArtifactProducer::new(
            records.clone(),
            self.config.clone(),
            self.resources.clone(),
            self.descriptor.format,
        )?;
        let checked_files = u32::try_from(producer.file_count())
            .map_err(|_| corrupt("paged vector artifact file count exceeds u32"))?;
        let artifact_bytes = producer.maximum_total();
        let base_watermark = IndexWatermark {
            base_seq: self.watermark,
            delta_seq: self.watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let base_resident = memory::records_bytes(&records)?;
        let overlay = Arc::new(OverlayData {
            changes: BTreeMap::new(),
            entry_delta: 0,
        });
        let resident = memory::paged_base_bytes(base_resident)?
            .checked_add(memory::overlay_bytes(&overlay)?)
            .ok_or_else(|| corrupt("paged vector resident memory overflow"))?;
        let checked_entries = records.len() as u64;
        let index = PagedVectorIndex {
            descriptor: self.descriptor,
            config: self.config,
            resources: self.resources,
            base: BaseStorage::Memory(records),
            base_count: checked_entries,
            base_watermark,
            base_resident_bytes: base_resident,
            artifact_bytes,
            overlay: RwLock::new(overlay),
            delta_watermark: AtomicU64::new(self.watermark.0),
            resident_bytes: AtomicU64::new(resident),
        };
        index.verify()?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: BTreeMap::new(),
            artifact_producer: Some(Box::new(producer)),
            verification: IndexVerificationReport {
                checked_files,
                checked_entries,
                exact_samples: u32::try_from(checked_entries).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
        })
    }
}

#[derive(Debug)]
pub struct PagedVectorIndexProvider {
    id: ProviderId,
    resources: PagedVectorResources,
}

impl PagedVectorIndexProvider {
    pub fn new(id: ProviderId, resources: PagedVectorResources) -> Self {
        Self { id, resources }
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
        if descriptor.format.major != 1 || descriptor.format.minor > 3 {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector index format major is unsupported",
            ));
        }
        if descriptor.capabilities != self.capabilities_for_format(descriptor.format)? {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match paged vector provider",
            ));
        }
        let (config, _, digest) = config::parse_config(normalized_config)?;
        if config.candidate_quantization.is_some() && !matches!(descriptor.format.minor, 2 | 3) {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "candidate quantization requires paged vector format 1.2 or 1.3",
            ));
        }
        if descriptor.format.minor == 3
            && (config.partitioning.is_none() || config.candidate_quantization.is_none())
        {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector format 1.3 requires partitioning and candidate quantization",
            ));
        }
        if descriptor.format.minor != 3 && config.partitioning.is_some() {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "partitioned locality requires paged vector format 1.3",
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
        FormatVersion { major: 1, minor: 2 }
    }

    fn capabilities_for_format(&self, format: FormatVersion) -> Result<CapabilitySet> {
        let mut capabilities = self.capabilities();
        match (format.major, format.minor) {
            (1, 0) => Ok(capabilities),
            (1, 1) | (1, 2) | (1, 3) => {
                capabilities.queries.insert(QueryCapability::VectorRerank);
                Ok(capabilities)
            }
            _ => Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "paged vector index format is unsupported",
            )),
        }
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
        let config = self.validated_for_build(descriptor, normalized_config)?;
        if descriptor.format.minor == 3 {
            return Err(StableError::new(
                "INDEX_BUILD_MODE",
                "paged vector format 1.3 requires the governed external build path",
            ));
        }
        memory::build(&config, deltas, descriptor.format.minor >= 1)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        let config = self.validated_for_build(&descriptor, normalized_config)?;
        if descriptor.format.minor == 3 {
            return Err(StableError::new(
                "INDEX_BUILD_MODE",
                "paged vector format 1.3 requires the governed external build path",
            ));
        }
        Ok(Box::new(Builder {
            descriptor,
            config,
            resources: self.resources.clone(),
            records: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn external_build_plan(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        source: ExternalBuildSourceShape,
    ) -> Result<ExternalBuildPlan> {
        let config = self.validated_for_build(descriptor, normalized_config)?;
        let (_, canonical, _) = config::parse_config(normalized_config)?;
        build::external::producer::plan_for_with_resources(
            &config,
            &self.resources,
            &canonical,
            source,
            None,
            descriptor.format,
        )
    }

    fn create_external_profiler(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Option<Box<dyn ExternalBuildProfiler>>> {
        let config = self.validated_for_build(descriptor, normalized_config)?;
        if descriptor.format != (FormatVersion { major: 1, minor: 3 }) {
            return Ok(None);
        }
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
        if descriptor.format != (FormatVersion { major: 1, minor: 3 }) && projection.is_some() {
            return Err(StableError::new(
                "UNSUPPORTED_EXTERNAL_PROJECTION",
                "vector source projection is only defined for format 1.3",
            ));
        }
        if let Some(projection) = projection
            && (projection.provider != descriptor.provider
                || projection.config_digest != descriptor.config_digest)
        {
            return Err(StableError::new(
                "INDEX_EXTERNAL_BUILD_BINDING",
                "vector external projection does not bind its descriptor",
            ));
        }
        build::external::producer::plan_for_with_resources(
            &config,
            &self.resources,
            &canonical,
            source,
            projection,
            descriptor.format,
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
            build::external::producer::PagedExternalBuilder::new(
                config,
                self.resources.clone(),
                descriptor.format,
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
        if descriptor.format.minor == 3 {
            validate_artifact_binding(descriptor, artifact)?;
            return partition_runtime::plan_open(&config, artifact, &self.resources)
                .map(|plan| plan.memory());
        }
        let directory = artifact
            .files
            .get(DIRECTORY_FILE)
            .ok_or_else(|| corrupt("paged vector directory file is missing"))?;
        let mut root_memory = format::inspect_root_memory(directory.source.as_ref(), &config)?;
        if let Some(candidate) = &config.candidate_quantization {
            let quant_directory = artifact
                .files
                .get(QUANT_DIRECTORY_FILE)
                .ok_or_else(|| corrupt("quantized directory file is missing"))?;
            let quant_root = format::inspect_root_memory(quant_directory.source.as_ref(), &config)?;
            let model_file = artifact
                .files
                .get(QUANT_MODEL_FILE)
                .ok_or_else(|| corrupt("quantized model file is missing"))?;
            if model_file.metadata.bytes == 0 || model_file.metadata.bytes > MAX_QUANT_MODEL_BYTES {
                return Err(corrupt("quantized model size is invalid"));
            }
            let model_bytes = format::read_source_vec(
                model_file.source.as_ref(),
                0,
                usize::try_from(model_file.metadata.bytes)
                    .map_err(|_| corrupt("quantized model exceeds address space"))?,
            )?;
            let quantizer = self
                .resources
                .segmented_quantizers
                .quantizer(&candidate.provider()?)?;
            let model_memory =
                quantizer.open_model_memory(candidate.spec(&config), &model_bytes)?;
            root_memory = root_memory
                .checked_add(quant_root)
                .and_then(|value| value.checked_add(model_memory.peak_bytes))
                .and_then(|value| value.checked_add(model_file.metadata.bytes))
                .and_then(|value| value.checked_add(1024))
                .ok_or_else(|| corrupt("quantized open memory overflows"))?;
        }
        memory::open_range(&config, artifact, root_memory)
    }

    fn open_range(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactRangeSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, normalized_config)?;
        validate_artifact_binding(&descriptor, &artifact)?;
        if descriptor.format.minor == 3 {
            let plan = partition_runtime::plan_open(&config, &artifact, &self.resources)?;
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
            return Ok(Box::new(index));
        }
        let mut expected = BTreeSet::from([
            META_FILE.to_owned(),
            DIRECTORY_FILE.to_owned(),
            DATA_FILE.to_owned(),
        ]);
        if descriptor.format.minor >= 1 {
            expected.insert(PAGE_ROUTE_FILE.to_owned());
        }
        if config.candidate_quantization.is_some() {
            if descriptor.format.minor != 2 {
                return Err(corrupt("candidate quantization requires format 1.2"));
            }
            expected.extend([
                QUANT_MODEL_FILE.to_owned(),
                QUANT_DIRECTORY_FILE.to_owned(),
                QUANT_ROUTE_FILE.to_owned(),
                QUANT_DATA_FILE.to_owned(),
            ]);
        }
        if artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected {
            return Err(corrupt("paged vector artifact file set is invalid"));
        }
        let metadata_file = &artifact.files[META_FILE];
        if metadata_file.metadata.bytes > config::MAX_METADATA_BYTES as u64 {
            return Err(corrupt("paged vector metadata exceeds its byte limit"));
        }
        let metadata_bytes = format::read_source_vec(
            metadata_file.source.as_ref(),
            0,
            metadata_file.metadata.bytes as usize,
        )?;
        let metadata: ArtifactMetadata =
            serde_json::from_slice(&metadata_bytes).map_err(|value| corrupt(value.to_string()))?;
        let directory_file = &artifact.files[DIRECTORY_FILE];
        let data_file = &artifact.files[DATA_FILE];
        let directory = DirectoryIndex::open(directory_file.source.clone(), &config)?;
        let data = DataIndex::open(data_file.source.clone(), &config)?;
        let routes = if descriptor.format.minor >= 1 {
            let route_metadata = metadata
                .page_route
                .as_ref()
                .ok_or_else(|| corrupt("paged vector route metadata is missing"))?;
            let route_file = artifact
                .files
                .get(PAGE_ROUTE_FILE)
                .ok_or_else(|| corrupt("paged vector route file is missing"))?;
            let routes =
                PageRouteIndex::open(route_file.source.clone(), config.directory_leaf_bytes)?;
            let summary = routes.summary();
            if route_metadata.bytes != route_file.metadata.bytes
                || route_metadata.bytes != summary.file_bytes
                || route_metadata.nodes != summary.node_count
                || route_metadata.leaves != summary.leaf_count
                || route_metadata.entries != summary.entry_count
                || route_metadata.maximum_height != summary.maximum_height
            {
                return Err(corrupt("paged vector route metadata and file disagree"));
            }
            Some(Box::new(routes))
        } else {
            if metadata.page_route.is_some() {
                return Err(corrupt(
                    "legacy paged vector metadata contains a page route",
                ));
            }
            None
        };
        let quantized = open_quantized_base(&config, &metadata, &artifact, &self.resources)?;
        if metadata.format != descriptor.format
            || metadata.config != config
            || metadata.vector_count != directory.record_count
            || metadata.vector_count != data.record_count()
            || metadata.tenant_count != directory.tenant_count
            || metadata.page_count != data.page_count()
            || metadata.raw_pages.saturating_add(metadata.compressed_pages) != metadata.page_count
            || metadata.directory_bytes != directory_file.metadata.bytes
            || metadata.data_bytes != data.file_bytes()
        {
            return Err(corrupt("paged vector metadata and file shapes disagree"));
        }
        let base_watermark = artifact.manifest.body.seed.watermark;
        let root_memory = directory.root_memory_bytes();
        let quantized_memory = if let Some(quantized) = &quantized {
            quantized
                .model
                .resident_memory_bytes()?
                .checked_add(quantized.directory.root_memory_bytes())
                .and_then(|value| value.checked_add(1024))
                .ok_or_else(|| corrupt("quantized base memory overflows"))?
        } else {
            0
        };
        let base_structure_memory = root_memory
            .checked_add(if routes.is_some() { 512 } else { 0 })
            .and_then(|value| value.checked_add(quantized_memory))
            .ok_or_else(|| corrupt("paged vector base memory overflow"))?;
        let base_resident = memory::paged_base_bytes(base_structure_memory)?;
        let overlay = Arc::new(OverlayData {
            changes: BTreeMap::new(),
            entry_delta: 0,
        });
        let resident = base_resident
            .checked_add(memory::overlay_bytes(&overlay)?)
            .ok_or_else(|| corrupt("paged vector resident memory overflow"))?;
        let artifact_bytes = artifact.manifest.body.total_bytes;
        let index = PagedVectorIndex {
            descriptor,
            config,
            resources: self.resources.clone(),
            base: BaseStorage::Paged {
                directory,
                data,
                routes,
                quantized,
                artifact: Box::new(artifact),
            },
            base_count: metadata.vector_count,
            base_watermark,
            base_resident_bytes: base_structure_memory,
            artifact_bytes,
            overlay: RwLock::new(overlay),
            delta_watermark: AtomicU64::new(base_watermark.base_seq.0),
            resident_bytes: AtomicU64::new(resident),
        };
        index.verify()?;
        Ok(Box::new(index))
    }
}

fn open_quantized_base(
    config: &PagedVectorConfig,
    metadata: &ArtifactMetadata,
    artifact: &ArtifactRangeSnapshot,
    resources: &PagedVectorResources,
) -> Result<Option<Box<QuantizedBase>>> {
    let Some(candidate) = &config.candidate_quantization else {
        if metadata.candidate_quantization.is_some() {
            return Err(corrupt("unexpected candidate quantization metadata"));
        }
        return Ok(None);
    };
    let quantized_metadata = metadata
        .candidate_quantization
        .as_ref()
        .ok_or_else(|| corrupt("candidate quantization metadata is missing"))?;
    let provider = candidate.provider()?;
    if quantized_metadata.provider_id != provider.as_str() {
        return Err(corrupt(
            "candidate quantization provider metadata disagrees",
        ));
    }
    let quantizer = resources.segmented_quantizers.quantizer(&provider)?;
    if quantizer.identity().format != quantized_metadata.provider_format {
        return Err(corrupt("candidate quantization provider format disagrees"));
    }
    let model_file = artifact
        .files
        .get(QUANT_MODEL_FILE)
        .ok_or_else(|| corrupt("candidate quantization model is missing"))?;
    if model_file.metadata.bytes == 0 || model_file.metadata.bytes > MAX_QUANT_MODEL_BYTES {
        return Err(corrupt("candidate quantization model size is invalid"));
    }
    let model_bytes = format::read_source_vec(
        model_file.source.as_ref(),
        0,
        usize::try_from(model_file.metadata.bytes)
            .map_err(|_| corrupt("candidate quantization model exceeds address space"))?,
    )?;
    let spec = candidate.spec(config);
    let model_shape = quantizer.inspect_model(spec, &model_bytes)?;
    if model_file.metadata.bytes != quantized_metadata.model_bytes
        || model_shape.model_digest != quantized_metadata.model_digest
        || model_shape.artifact_bytes != model_file.metadata.bytes
    {
        return Err(corrupt("candidate quantization model metadata disagrees"));
    }
    let model = quantizer.open_model(spec, &model_bytes)?;
    model.verify()?;
    let directory_file = &artifact.files[QUANT_DIRECTORY_FILE];
    let route_file = &artifact.files[QUANT_ROUTE_FILE];
    let data_file = &artifact.files[QUANT_DATA_FILE];
    let directory = DirectoryIndex::open(directory_file.source.clone(), config)?;
    let routes = PageRouteIndex::open(route_file.source.clone(), config.directory_leaf_bytes)?;
    let data =
        QuantizedDataIndex::open(data_file.source.clone(), config, &model_shape.model_digest)?;
    let route = routes.summary();
    let expected_route = &quantized_metadata.route;
    if quantized_metadata.directory_bytes != directory_file.metadata.bytes
        || quantized_metadata.data_bytes != data_file.metadata.bytes
        || quantized_metadata.data_bytes != data.file_bytes()
        || quantized_metadata.page_count != data.page_count()
        || expected_route.bytes != route_file.metadata.bytes
        || expected_route.bytes != route.file_bytes
        || expected_route.nodes != route.node_count
        || expected_route.leaves != route.leaf_count
        || expected_route.entries != route.entry_count
        || expected_route.maximum_height != route.maximum_height
        || directory.record_count != metadata.vector_count
        || directory.tenant_count != metadata.tenant_count
        || data.record_count() != metadata.vector_count
        || data.page_count() != metadata.page_count
    {
        return Err(corrupt("candidate quantization artifact shapes disagree"));
    }
    Ok(Some(Box::new(QuantizedBase {
        directory,
        routes,
        data,
        model,
    })))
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
mod performance_tests;
#[cfg(test)]
mod tests;
