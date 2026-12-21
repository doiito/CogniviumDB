#![forbid(unsafe_code)]

mod codec;
mod config;
mod memory;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactSnapshot, CapabilitySet, ConsistencyCapability, DeltaOperation, FormatVersion, Index,
    IndexBuildOutput, IndexBuilder, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery,
    IndexStatistics, IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
    VectorAlgorithm, VectorAlgorithmRegistry, VectorBuildSpec, VectorCandidateIndex,
    VectorMetricSpec, VectorPoint, descriptor_digest, vector_distance_with_spec,
    vector_score_with_spec,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ResourceId, ScoredId,
    TenantId,
};
use serde::{Deserialize, Serialize};

pub use config::AnnConfig;

use crate::config::{algorithm_id, parse_config};

const META_FILE: &str = "ann.meta.json";
const VECTOR_FILE: &str = "ann.vectors.bin";
const GRAPH_FILE: &str = "ann.graph.bin";

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct DocumentKey {
    tenant: String,
    id: String,
}

#[derive(Debug, Clone, PartialEq)]
struct VectorRecord {
    vector: Vec<f32>,
    source_commit: CommitSeq,
}

#[derive(Debug, Clone, Default)]
struct OverlayData {
    changes: BTreeMap<DocumentKey, Option<VectorRecord>>,
    watermark: CommitSeq,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
struct RecallReport {
    recall_at_k: f32,
    k: u32,
    samples: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct ArtifactMetadata {
    format: FormatVersion,
    algorithm_id: ProviderId,
    algorithm_version: FormatVersion,
    spec: VectorBuildSpec,
    vector_count: u64,
    recall: RecallReport,
}

#[derive(Debug)]
pub struct AnnIndex {
    descriptor: IndexDescriptor,
    config: AnnConfig,
    graph: Box<dyn VectorCandidateIndex>,
    base_resident_bytes: u64,
    base: Arc<BTreeMap<DocumentKey, VectorRecord>>,
    base_watermark: IndexWatermark,
    overlay: RwLock<OverlayData>,
    artifact_bytes: u64,
    resident_bytes: AtomicU64,
}

impl AnnIndex {
    fn overlay(&self) -> Result<RwLockReadGuard<'_, OverlayData>> {
        self.overlay
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "ANN overlay lock poisoned"))
    }

    fn search_vector(
        &self,
        tenant: &TenantId,
        query: &[f32],
        limit: usize,
        snapshot: CommitSeq,
        mut eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        if snapshot != self.watermark().delta_seq {
            return Err(StableError::new(
                "UNSUPPORTED_SNAPSHOT",
                "ANN generation only serves its current watermark",
            ));
        }
        if limit == 0 || limit > u32::MAX as usize {
            return Err(StableError::new(
                "INVALID_VECTOR_QUERY",
                "positive vector limit within u32 is required",
            ));
        }
        let query = self.config.spec().prepare_query_vector(query)?;
        let candidate_limit = u32::try_from(
            limit
                .saturating_mul(usize::from(self.config.rerank_factor))
                .min(u32::MAX as usize),
        )
        .unwrap_or(u32::MAX);
        let base_candidates = if let Some(filter) = eligibility.as_deref_mut() {
            self.graph.search_filtered(
                tenant,
                &query,
                self.config.max_visits,
                candidate_limit,
                filter,
                budget,
            )?
        } else {
            self.graph.search(
                tenant,
                &query,
                self.config.max_visits,
                candidate_limit,
                budget,
            )?
        };
        let overlay = self.overlay()?;
        let mut candidates = BTreeSet::new();
        for id in base_candidates {
            let key = DocumentKey {
                tenant: tenant.as_str().to_owned(),
                id: id.as_str().to_owned(),
            };
            if !overlay.changes.contains_key(&key) && self.base.contains_key(&key) {
                candidates.insert(key);
            }
        }
        let changes = overlay.changes.iter().filter_map(|(key, record)| {
            (key.tenant == tenant.as_str() && record.is_some()).then_some(key)
        });
        if let Some(filter) = eligibility {
            let rows = changes.map(|key| Ok((std::borrow::Cow::Owned(resource_id(&key.id)?), key)));
            cognivium_index_api::visit_filtered(
                tenant,
                rows,
                usize::MAX,
                filter,
                budget,
                |_, key, accepted, budget| {
                    if accepted {
                        candidates.insert(key.clone());
                    } else {
                        budget.consume_candidates(1)?;
                    }
                    Ok(())
                },
            )?;
        } else {
            candidates.extend(changes.cloned());
        }
        budget.consume_candidates(candidates.len())?;
        let vector_bytes = candidates
            .len()
            .checked_mul(query.len())
            .and_then(|values| values.checked_mul(std::mem::size_of::<f32>()))
            .and_then(|values| u64::try_from(values).ok())
            .ok_or_else(|| StableError::new("BUDGET_EXCEEDED", "vector byte count overflow"))?;
        budget.consume_io(vector_bytes)?;

        let mut ranked = candidates
            .into_iter()
            .map(|key| {
                let record = overlay
                    .changes
                    .get(&key)
                    .and_then(Option::as_ref)
                    .or_else(|| self.base.get(&key))
                    .ok_or_else(|| StableError::new("INDEX_CORRUPT", "ANN vector is missing"))?;
                let score = vector_score_with_spec(
                    self.config.spec().metric_spec()?,
                    &query,
                    &record.vector,
                )?;
                Ok((resource_id(&key.id)?, score))
            })
            .collect::<Result<Vec<_>>>()?;
        ranked.sort_by(|left, right| {
            right
                .1
                .total_cmp(&left.1)
                .then_with(|| left.0.cmp(&right.0))
        });
        ranked.truncate(limit);
        candidate_set(
            self.descriptor.domain,
            snapshot,
            self.base_watermark.policy_generation,
            ranked,
        )
    }
}

impl Index for AnnIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let delta_seq = self
            .overlay()
            .map_or(self.base_watermark.delta_seq, |overlay| overlay.watermark);
        IndexWatermark {
            delta_seq,
            ..self.base_watermark
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        match query {
            IndexQuery::VectorKnn {
                tenant,
                vector,
                limit,
                snapshot,
            } => self.search_vector(tenant, vector, *limit, *snapshot, None, budget),
            _ => Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "ANN provider only supports vector queries",
            )),
        }
    }

    fn search_filtered(
        &self,
        query: &IndexQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        match query {
            IndexQuery::VectorKnn {
                tenant,
                vector,
                limit,
                snapshot,
            } => self.search_vector(tenant, vector, *limit, *snapshot, Some(eligibility), budget),
            _ => Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "vector query required",
            )),
        }
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let overlay = self.overlay()?;
        let entries = live_count(&self.base, &overlay);
        let overlay_bytes = overlay
            .changes
            .iter()
            .map(|(key, value)| {
                key.tenant.len()
                    + key.id.len()
                    + value
                        .as_ref()
                        .map_or(0, |record| record.vector.len() * std::mem::size_of::<f32>())
            })
            .sum::<usize>();
        Ok(IndexStatistics {
            entries: u64::try_from(entries)
                .map_err(|_| StableError::new("INDEX_LIMIT", "vector count overflow"))?,
            bytes: self
                .artifact_bytes
                .saturating_add(u64::try_from(overlay_bytes).unwrap_or(u64::MAX)),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        self.graph.verify()?;
        let spec = self.config.spec();
        if self.base.len() > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX)
            || self.graph.point_count() != u64::try_from(self.base.len()).unwrap_or(u64::MAX)
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "ANN base exceeds configured document limit",
            ));
        }
        for (key, record) in self.base.iter() {
            if record.source_commit > self.base_watermark.base_seq
                || TenantId::parse(key.tenant.clone()).is_err()
                || ResourceId::parse(key.id.clone()).is_err()
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "ANN vector record identity or watermark is invalid",
                ));
            }
            validate_vector(&spec, &record.vector)
                .map_err(|_| StableError::new("INDEX_CORRUPT", "ANN base vector is invalid"))?;
            let tenant = TenantId::parse(key.tenant.clone())
                .map_err(|_| StableError::new("INDEX_CORRUPT", "ANN tenant ID is invalid"))?;
            let resource = resource_id(&key.id)?;
            if self.graph.vector_digest(&tenant, &resource)? != Some(vector_digest(&record.vector))
            {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "ANN graph and rerank vector table differ",
                ));
            }
        }
        let overlay = self.overlay()?;
        if overlay.watermark < self.base_watermark.base_seq
            || overlay.changes.len()
                > usize::try_from(self.config.max_overlay_documents).unwrap_or(usize::MAX)
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "ANN overlay limits or watermark are invalid",
            ));
        }
        for record in overlay.changes.values().flatten() {
            if record.source_commit > overlay.watermark {
                return Err(StableError::new(
                    "INDEX_CORRUPT",
                    "ANN overlay source commit exceeds watermark",
                ));
            }
            validate_vector(&spec, &record.vector)
                .map_err(|_| StableError::new("INDEX_CORRUPT", "ANN overlay vector is invalid"))?;
        }
        Ok(())
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for AnnIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            self.base_resident_bytes,
            &self.config.spec(),
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut overlay = self
            .overlay
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "ANN overlay lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == DeltaOperation::Noop)
        {
            if deltas
                .iter()
                .any(|delta| delta.commit_seq < overlay.watermark)
            {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "ANN delta sequence moved backwards",
                ));
            }
            if let Some(last) = deltas.last() {
                overlay.watermark = last.commit_seq;
            }
            drop(overlay);
            return Ok(self.watermark());
        }
        let mut next = overlay.clone();
        for delta in deltas {
            if delta.commit_seq < next.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "ANN delta sequence moved backwards",
                ));
            }
            let key = DocumentKey {
                tenant: delta.tenant.as_str().to_owned(),
                id: delta.resource_id.as_str().to_owned(),
            };
            match delta.operation {
                DeltaOperation::Upsert => {
                    let value = delta
                        .vector
                        .as_ref()
                        .map(|vector| {
                            let vector = self.config.spec().prepare_stored_vector(vector)?;
                            Ok(VectorRecord {
                                vector: vector.into_owned(),
                                source_commit: delta.commit_seq,
                            })
                        })
                        .transpose()?;
                    next.changes.insert(key, value);
                }
                DeltaOperation::Delete => {
                    next.changes.insert(key, None);
                }
                DeltaOperation::Noop => {}
            }
            next.watermark = delta.commit_seq;
        }
        if next.changes.len()
            > usize::try_from(self.config.max_overlay_documents).unwrap_or(usize::MAX)
            || live_count(&self.base, &next)
                > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX)
        {
            return Err(StableError::new(
                "INDEX_DELTA_LIMIT",
                "ANN delta overlay exceeds configured limits",
            ));
        }
        let resident_bytes =
            memory::resident_from_parts(self.base_resident_bytes, memory::overlay_bytes(&next)?)?;
        *overlay = next;
        self.resident_bytes.store(resident_bytes, Ordering::Release);
        drop(overlay);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

#[derive(Debug)]
struct Builder {
    descriptor: IndexDescriptor,
    config: AnnConfig,
    algorithm: Arc<dyn VectorAlgorithm>,
    vectors: BTreeMap<DocumentKey, VectorRecord>,
    watermark: CommitSeq,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        let mut vectors = self.vectors.clone();
        let mut watermark = self.watermark;
        for delta in deltas {
            if delta.commit_seq < watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "ANN build sequence moved backwards",
                ));
            }
            let key = DocumentKey {
                tenant: delta.tenant.as_str().to_owned(),
                id: delta.resource_id.as_str().to_owned(),
            };
            match delta.operation {
                DeltaOperation::Upsert => {
                    if let Some(vector) = &delta.vector {
                        let vector = self.config.spec().prepare_stored_vector(vector)?;
                        vectors.insert(
                            key,
                            VectorRecord {
                                vector: vector.into_owned(),
                                source_commit: delta.commit_seq,
                            },
                        );
                    } else {
                        vectors.remove(&key);
                    }
                }
                DeltaOperation::Delete => {
                    vectors.remove(&key);
                }
                DeltaOperation::Noop => {}
            }
            watermark = delta.commit_seq;
        }
        if vectors.len() > usize::try_from(self.config.max_documents).unwrap_or(usize::MAX) {
            return Err(StableError::new(
                "INDEX_BUILD_LIMIT",
                "ANN vector count exceeds configured limit",
            ));
        }
        self.vectors = vectors;
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let spec = self.config.spec();
        let points = vector_points(&self.vectors)?;
        let graph_bytes = self.algorithm.build(&spec, &points)?;
        drop(points);
        let graph = self.algorithm.open(&spec, &graph_bytes)?;
        let recall = recall_report(&self.config, graph.as_ref(), &self.vectors)?;
        if recall.recall_at_k < self.config.min_recall {
            return Err(StableError::new(
                "RECALL_GATE_FAILED",
                format!(
                    "Recall@{} {:.6} is below {:.6}",
                    recall.k, recall.recall_at_k, self.config.min_recall
                ),
            ));
        }
        let graph_resident_bytes = graph.resident_memory_bytes()?;
        let vector_bytes = codec::encode(&spec, &self.vectors)?;
        let metadata = ArtifactMetadata {
            format: self.descriptor.format,
            algorithm_id: self.algorithm.algorithm_id(),
            algorithm_version: self.algorithm.version(),
            spec,
            vector_count: self.vectors.len() as u64,
            recall,
        };
        let metadata_bytes = serde_json::to_vec(&metadata)
            .map_err(|value| StableError::new("INDEX_FORMAT", value.to_string()))?;
        let artifact_files = BTreeMap::from([
            (META_FILE.to_owned(), metadata_bytes),
            (VECTOR_FILE.to_owned(), vector_bytes),
            (GRAPH_FILE.to_owned(), graph_bytes),
        ]);
        let artifact_bytes = artifact_files
            .values()
            .map(|bytes| bytes.len() as u64)
            .sum();
        let checked_entries = self.vectors.len() as u64;
        let base_watermark = IndexWatermark {
            base_seq: self.watermark,
            delta_seq: self.watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let overlay = OverlayData {
            changes: BTreeMap::new(),
            watermark: self.watermark,
        };
        let base_resident_bytes = memory::base_resident(graph_resident_bytes, &self.vectors)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let index = AnnIndex {
            descriptor: self.descriptor,
            config: self.config,
            graph,
            base_resident_bytes,
            base: Arc::new(self.vectors),
            base_watermark,
            overlay: RwLock::new(overlay),
            artifact_bytes,
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files,
            artifact_producer: None,
            verification: IndexVerificationReport {
                checked_files: 3,
                checked_entries,
                exact_samples: recall.samples,
                recall_at_k: Some(recall.recall_at_k),
                recall_k: Some(recall.k),
            },
        })
    }
}

#[derive(Debug)]
pub struct AnnIndexProvider {
    id: ProviderId,
    algorithms: Arc<VectorAlgorithmRegistry>,
}

impl AnnIndexProvider {
    pub fn new(id: ProviderId, algorithms: Arc<VectorAlgorithmRegistry>) -> Self {
        Self { id, algorithms }
    }

    pub fn normalize_config(&self, config: &[u8]) -> Result<Vec<u8>> {
        parse_config(config).map(|(_, canonical, _)| canonical)
    }

    fn validated(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<(AnnConfig, Arc<dyn VectorAlgorithm>)> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match ANN provider",
            ));
        }
        if descriptor.format.major != 1 {
            return Err(StableError::new(
                "UNSUPPORTED_INDEX_FORMAT",
                "ANN index format major is unsupported",
            ));
        }
        if descriptor.capabilities != self.capabilities() {
            return Err(StableError::new(
                "CAPABILITY_MISMATCH",
                "descriptor capabilities do not match ANN provider",
            ));
        }
        let (config, _, digest) = parse_config(normalized_config)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "ANN config does not match descriptor digest",
            ));
        }
        let algorithm = self.algorithms.algorithm(&algorithm_id(&config)?)?;
        algorithm.validate(&config.spec())?;
        Ok((config, algorithm))
    }
}

impl IndexProvider for AnnIndexProvider {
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

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        let (config, _, digest) = parse_config(config)?;
        let algorithm = self.algorithms.algorithm(&algorithm_id(&config)?)?;
        algorithm.validate(&config.spec())?;
        Ok(digest)
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        let (config, algorithm) = self.validated(descriptor, normalized_config)?;
        memory::build(&config.spec(), algorithm.as_ref(), deltas)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        let (config, algorithm) = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(Builder {
            descriptor,
            config,
            algorithm,
            vectors: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn open(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let (config, algorithm) = self.validated(&descriptor, normalized_config)?;
        let seed = &artifact.manifest.body.seed;
        if seed.key.index_id != descriptor.id
            || seed.key.generation != descriptor.generation
            || seed.provider != descriptor.provider
            || seed.format != descriptor.format
            || seed.config_digest != descriptor.config_digest
            || seed.descriptor_digest != descriptor_digest(&descriptor)?
            || seed.watermark.base_seq != seed.watermark.delta_seq
        {
            return Err(StableError::new(
                "ARTIFACT_DESCRIPTOR_MISMATCH",
                "ANN artifact is not bound to the requested descriptor",
            ));
        }
        let expected_files = BTreeSet::from([
            META_FILE.to_owned(),
            VECTOR_FILE.to_owned(),
            GRAPH_FILE.to_owned(),
        ]);
        if artifact.files.keys().cloned().collect::<BTreeSet<_>>() != expected_files {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "ANN artifact file set is invalid",
            ));
        }
        let metadata: ArtifactMetadata = serde_json::from_slice(
            artifact
                .files
                .get(META_FILE)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "ANN metadata is missing"))?,
        )
        .map_err(|value| StableError::new("INDEX_CORRUPT", value.to_string()))?;
        let spec = config.spec();
        if metadata.format != descriptor.format
            || metadata.algorithm_id != algorithm.algorithm_id()
            || metadata.algorithm_version != algorithm.version()
            || metadata.spec != spec
            || !metadata.recall.recall_at_k.is_finite()
            || !(0.0..=1.0).contains(&metadata.recall.recall_at_k)
            || metadata.recall.recall_at_k < config.min_recall
            || metadata.recall.k != config.recall_k
            || metadata.recall.samples > config.recall_sample_size
            || (metadata.vector_count > 0 && metadata.recall.samples == 0)
        {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "ANN artifact metadata or Recall gate is invalid",
            ));
        }
        let base = Arc::new(codec::decode(
            &spec,
            artifact
                .files
                .get(VECTOR_FILE)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "ANN vectors are missing"))?,
            config.max_documents,
        )?);
        if metadata.vector_count != base.len() as u64 {
            return Err(StableError::new(
                "INDEX_CORRUPT",
                "ANN vector count does not match metadata",
            ));
        }
        let graph = algorithm.open(
            &spec,
            artifact
                .files
                .get(GRAPH_FILE)
                .ok_or_else(|| StableError::new("INDEX_CORRUPT", "ANN graph is missing"))?,
        )?;
        let graph_resident_bytes = graph.resident_memory_bytes()?;
        let watermark = seed.watermark;
        let overlay = OverlayData {
            changes: BTreeMap::new(),
            watermark: watermark.base_seq,
        };
        let base_resident_bytes = memory::base_resident(graph_resident_bytes, &base)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let index = AnnIndex {
            descriptor,
            config,
            graph,
            base_resident_bytes,
            base,
            base_watermark: watermark,
            overlay: RwLock::new(overlay),
            artifact_bytes: artifact.manifest.body.total_bytes,
            resident_bytes: AtomicU64::new(resident_bytes),
        };
        index.verify()?;
        Ok(Box::new(index))
    }

    fn open_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        artifact: &ArtifactSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let (config, algorithm) = self.validated(descriptor, normalized_config)?;
        memory::open(
            &config.spec(),
            config.max_documents,
            algorithm.as_ref(),
            artifact,
        )
    }
}

fn vector_points(vectors: &BTreeMap<DocumentKey, VectorRecord>) -> Result<Vec<VectorPoint>> {
    vectors
        .iter()
        .map(|(key, record)| {
            Ok(VectorPoint {
                tenant: TenantId::parse(key.tenant.clone())?,
                resource_id: ResourceId::parse(key.id.clone())?,
                vector: record.vector.clone(),
            })
        })
        .collect()
}

fn recall_report(
    config: &AnnConfig,
    graph: &dyn VectorCandidateIndex,
    vectors: &BTreeMap<DocumentKey, VectorRecord>,
) -> Result<RecallReport> {
    if vectors.is_empty() {
        return Ok(RecallReport {
            recall_at_k: 1.0,
            k: config.recall_k,
            samples: 0,
        });
    }
    let sample_limit = usize::try_from(config.recall_sample_size).unwrap_or(usize::MAX);
    let mut recall_sum = 0.0_f32;
    let mut samples = 0_u32;
    let mut sample_records = vectors.iter().collect::<Vec<_>>();
    sample_records.sort_by(|(left, _), (right, _)| {
        sample_hash(config.build_seed, left)
            .cmp(&sample_hash(config.build_seed, right))
            .then_with(|| left.cmp(right))
    });
    for (key, record) in sample_records.into_iter().take(sample_limit) {
        let tenant = TenantId::parse(key.tenant.clone())?;
        let exact = exact_top(
            config.spec().metric_spec()?,
            vectors,
            &tenant,
            &record.vector,
            config.recall_k,
        )?;
        if exact.is_empty() {
            continue;
        }
        let candidate_limit = config
            .recall_k
            .saturating_mul(u32::from(config.rerank_factor));
        let mut budget = ResourceBudget::new(
            config.max_visits as usize,
            0,
            Deadline::after(Duration::from_secs(300)),
        );
        let candidates = graph.search(
            &tenant,
            &record.vector,
            config.max_visits,
            candidate_limit,
            &mut budget,
        )?;
        let candidate_set = candidates.into_iter().collect::<BTreeSet<_>>();
        let matches = exact
            .iter()
            .filter(|id| candidate_set.contains(*id))
            .count();
        recall_sum += matches as f32 / exact.len() as f32;
        samples = samples.saturating_add(1);
    }
    let recall_at_k = if samples == 0 {
        1.0
    } else {
        recall_sum / samples as f32
    };
    Ok(RecallReport {
        recall_at_k,
        k: config.recall_k,
        samples,
    })
}

fn sample_hash(seed: u64, key: &DocumentKey) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64 ^ seed;
    for byte in key.tenant.bytes().chain([0xff]).chain(key.id.bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn exact_top(
    metric: VectorMetricSpec,
    vectors: &BTreeMap<DocumentKey, VectorRecord>,
    tenant: &TenantId,
    query: &[f32],
    limit: u32,
) -> Result<Vec<ResourceId>> {
    let mut ranked = vectors
        .iter()
        .filter(|(key, _)| key.tenant == tenant.as_str())
        .map(|(key, record)| {
            Ok((
                resource_id(&key.id)?,
                vector_distance_with_spec(metric, query, &record.vector)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    ranked.sort_by(|left, right| {
        left.1
            .total_cmp(&right.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    ranked.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    Ok(ranked.into_iter().map(|(id, _)| id).collect())
}

fn live_count(base: &BTreeMap<DocumentKey, VectorRecord>, overlay: &OverlayData) -> usize {
    base.keys()
        .filter(|key| !overlay.changes.contains_key(*key))
        .count()
        + overlay
            .changes
            .values()
            .filter(|value| value.is_some())
            .count()
}

fn validate_vector(spec: &VectorBuildSpec, vector: &[f32]) -> Result<()> {
    if vector.len() != usize::try_from(spec.dimension).unwrap_or(usize::MAX) {
        return Err(StableError::new(
            "VECTOR_DIMENSION_MISMATCH",
            "vector dimension does not match ANN descriptor",
        ));
    }
    spec.validate_stored_vector(vector)
}

fn vector_digest(vector: &[f32]) -> Digest {
    let bytes = vector
        .iter()
        .flat_map(|value| value.to_bits().to_le_bytes())
        .collect::<Vec<_>>();
    Digest::blake3(&bytes)
}

fn candidate_set(
    domain: cognivium_types::Domain,
    snapshot: CommitSeq,
    policy_generation: Generation,
    ranked: Vec<(ResourceId, f32)>,
) -> Result<CandidateSet> {
    let mut ids = IdSet::default();
    let scores = ranked
        .into_iter()
        .map(|(id, score)| {
            ids.insert(id.clone());
            ScoredId { id, score }
        })
        .collect();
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

fn resource_id(value: &str) -> Result<ResourceId> {
    ResourceId::parse(value.to_owned())
        .map_err(|_| StableError::new("INDEX_CORRUPT", "ANN resource ID is invalid"))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::{
        ArtifactKey, ArtifactManifestSeed, ArtifactStore, VectorAlgorithm, VectorMetric,
    };
    use cognivium_index_artifact_local::LocalArtifactStore;
    use cognivium_types::{Domain, IndexId};
    use cognivium_vector_graph::DeterministicLayeredGraph;
    use cognivium_vector_quantized::{PortableBf16, PortableFp16, PortableSq8};
    use cognivium_vector_rabitq::{
        PortableRaBitQ1, PortableRaBitQ4, PortableRaBitQ7, RaBitQKernelPolicy,
    };
    use cognivium_vector_rabitq_graph::QuantizedLayeredGraph;

    use super::*;

    fn setup(config: &[u8]) -> (AnnIndexProvider, IndexDescriptor, Vec<u8>) {
        let algorithms = Arc::new(VectorAlgorithmRegistry::default());
        algorithms
            .register(Arc::new(DeterministicLayeredGraph::stratified().unwrap()))
            .unwrap();
        algorithms
            .register(Arc::new(DeterministicLayeredGraph::new(
                ProviderId::parse("builtin.vector.graph").unwrap(),
            )))
            .unwrap();
        algorithms
            .register(Arc::new(QuantizedLayeredGraph::new(
                ProviderId::parse("builtin.vector.graph-rabitq1").unwrap(),
                Arc::new(PortableRaBitQ1::new()),
            )))
            .unwrap();
        for (algorithm_id, quantizer) in [
            (
                "builtin.vector.graph-rabitq4",
                Arc::new(PortableRaBitQ4::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )) as Arc<dyn cognivium_index_api::quantization::VectorQuantizer>,
            ),
            (
                "builtin.vector.graph-rabitq7",
                Arc::new(PortableRaBitQ7::with_kernel_policy(
                    RaBitQKernelPolicy::Auto,
                )),
            ),
        ] {
            algorithms
                .register(Arc::new(QuantizedLayeredGraph::new(
                    ProviderId::parse(algorithm_id).unwrap(),
                    quantizer,
                )))
                .unwrap();
        }
        for (algorithm_id, quantizer) in [
            (
                "builtin.vector.graph-fp16",
                Arc::new(PortableFp16::new())
                    as Arc<dyn cognivium_index_api::quantization::VectorQuantizer>,
            ),
            ("builtin.vector.graph-bf16", Arc::new(PortableBf16::new())),
            ("builtin.vector.graph-sq8", Arc::new(PortableSq8::new())),
        ] {
            algorithms
                .register(Arc::new(QuantizedLayeredGraph::new(
                    ProviderId::parse(algorithm_id).unwrap(),
                    quantizer,
                )))
                .unwrap();
        }
        let provider = AnnIndexProvider::new(ProviderId::parse("builtin.ann").unwrap(), algorithms);
        let normalized = provider.normalize_config(config).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims.vector").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&normalized).unwrap(),
        };
        (provider, descriptor, normalized)
    }

    fn delta(seq: u64, tenant: &str, id: &str, vector: Option<Vec<f32>>) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        }
    }

    fn fixture() -> Vec<IndexDelta> {
        (0..20)
            .flat_map(|value| {
                ["tenant-a", "tenant-b"].map(move |tenant| {
                    delta(
                        1,
                        tenant,
                        &format!("point-{value:02}"),
                        Some(vec![1.0, value as f32 / 20.0]),
                    )
                })
            })
            .collect()
    }

    fn build(
        provider: &AnnIndexProvider,
        descriptor: IndexDescriptor,
        config: &[u8],
        deltas: &[IndexDelta],
    ) -> IndexBuildOutput {
        let mut builder = provider.create(descriptor, config).unwrap();
        builder.ingest(deltas).unwrap();
        builder.finish().unwrap()
    }

    fn budget() -> ResourceBudget {
        ResourceBudget::new(
            10_000,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(1)),
        )
    }

    fn search(
        index: &dyn Index,
        tenant: &str,
        vector: &[f32],
        limit: usize,
        snapshot: u64,
    ) -> CandidateSet {
        index
            .search(
                &IndexQuery::VectorKnn {
                    tenant: TenantId::parse(tenant).unwrap(),
                    vector: vector.to_vec(),
                    limit,
                    snapshot: CommitSeq(snapshot),
                },
                &mut budget(),
            )
            .unwrap()
    }

    const CONFIG: &[u8] = br#"{"dimension":2}"#;

    #[test]
    fn rabitq_candidate_graphs_integrate_with_exact_rerank_and_recall_gate() {
        let documents = (0..20)
            .map(|value| {
                delta(
                    1,
                    "tenant-a",
                    &format!("quantized-{value:02}"),
                    Some(
                        (0..64)
                            .map(|dimension| (((value + 1) * (dimension + 5)) as f32 * 0.013).sin())
                            .collect(),
                    ),
                )
            })
            .collect::<Vec<_>>();
        for algorithm in [
            "builtin.vector.graph-rabitq1",
            "builtin.vector.graph-rabitq4",
            "builtin.vector.graph-rabitq7",
        ] {
            let requested = format!(
                r#"{{
                    "algorithm_id":"{algorithm}",
                    "dimension":64,
                    "max_visits":256,
                    "rerank_factor":8,
                    "min_recall":1.0,
                    "recall_sample_size":16,
                    "recall_k":5
                }}"#
            );
            let (provider, descriptor, config) = setup(requested.as_bytes());
            let output = build(&provider, descriptor, &config, &documents);
            assert_eq!(output.verification.recall_at_k, Some(1.0));
            let query = documents[7].vector.as_ref().unwrap();
            let result = search(output.index.as_ref(), "tenant-a", query, 5, 1);
            assert!(
                result
                    .ids
                    .contains(&ResourceId::parse("quantized-07").unwrap()),
                "algorithm {algorithm} lost the exact self match"
            );
            output.index.verify().unwrap();
        }
    }

    #[test]
    fn scalar_quantized_graphs_preserve_fp32_rerank_for_all_euclidean_metrics() {
        let cases = [
            ("builtin.vector.graph-fp16", "l2"),
            ("builtin.vector.graph-bf16", "l2_squared"),
            ("builtin.vector.graph-sq8", "inner_product"),
            ("builtin.vector.graph-sq8", "cosine"),
        ];
        let documents = (0..20)
            .map(|value| {
                delta(
                    1,
                    "tenant-a",
                    &format!("scalar-{value:02}"),
                    Some(
                        (0..64)
                            .map(|dimension| (((value + 2) * (dimension + 7)) as f32 * 0.009).sin())
                            .collect(),
                    ),
                )
            })
            .collect::<Vec<_>>();
        for (algorithm, metric) in cases {
            let config = format!(
                r#"{{
                    "algorithm_id":"{algorithm}",
                    "dimension":64,
                    "metric":"{metric}",
                    "max_visits":256,
                    "rerank_factor":8,
                    "min_recall":1.0,
                    "recall_sample_size":16,
                    "recall_k":5
                }}"#
            );
            let (provider, descriptor, config) = setup(config.as_bytes());
            let output = build(&provider, descriptor, &config, &documents);
            assert_eq!(output.verification.recall_at_k, Some(1.0), "{algorithm}");
            let result = search(
                output.index.as_ref(),
                "tenant-a",
                documents[7].vector.as_ref().unwrap(),
                5,
                1,
            );
            assert!(
                result
                    .ids
                    .contains(&ResourceId::parse("scalar-07").unwrap()),
                "{algorithm}"
            );
            output.index.verify().unwrap();
        }
    }

    #[test]
    fn ann_exact_rerank_matches_oracle_and_is_tenant_scoped() {
        let (provider, descriptor, config) = setup(CONFIG);
        let documents = fixture();
        let output = build(&provider, descriptor, &config, &documents);
        let query = [1.0, 0.37];
        let actual = search(output.index.as_ref(), "tenant-a", &query, 5, 1);
        let vectors = documents
            .iter()
            .map(|delta| {
                (
                    DocumentKey {
                        tenant: delta.tenant.as_str().to_owned(),
                        id: delta.resource_id.as_str().to_owned(),
                    },
                    VectorRecord {
                        vector: delta.vector.clone().unwrap(),
                        source_commit: delta.commit_seq,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            actual
                .scores
                .iter()
                .map(|item| item.id.clone())
                .collect::<Vec<_>>(),
            exact_top(
                VectorMetricSpec::canonical(VectorMetric::Cosine),
                &vectors,
                &TenantId::parse("tenant-a").unwrap(),
                &query,
                5,
            )
            .unwrap()
        );
        assert_eq!(
            search(output.index.as_ref(), "tenant-b", &query, 100, 1)
                .ids
                .len(),
            20
        );
        output.index.verify().unwrap();
    }

    #[test]
    fn delta_exact_merge_update_delete_and_transactional_limit() {
        let config = br#"{"dimension":2,"max_overlay_documents":2}"#;
        let (provider, descriptor, config) = setup(config);
        let output = build(
            &provider,
            descriptor,
            &config,
            &[
                delta(1, "tenant-a", "base", Some(vec![1.0, 1.0])),
                delta(1, "tenant-a", "removed", Some(vec![0.0, 1.0])),
            ],
        );
        let mut delete = delta(2, "tenant-a", "removed", None);
        delete.operation = DeltaOperation::Delete;
        let changes = [delta(2, "tenant-a", "new", Some(vec![1.0, 0.0])), delete];
        let apply_plan = output.index.apply_memory(&changes).unwrap();
        output.index.apply(&changes).unwrap();
        assert!(output.index.resident_memory_bytes().unwrap() <= apply_plan.retained_bytes);
        let found = search(output.index.as_ref(), "tenant-a", &[1.0, 0.0], 10, 2);
        assert_eq!(
            found
                .scores
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            vec!["new", "base"]
        );
        assert_eq!(
            output
                .index
                .apply(&[delta(3, "tenant-a", "overflow", Some(vec![1.0, 0.0]))])
                .unwrap_err()
                .code,
            "INDEX_DELTA_LIMIT"
        );
        assert_eq!(output.index.watermark().delta_seq, CommitSeq(2));
        assert_eq!(
            output
                .index
                .search(
                    &IndexQuery::VectorKnn {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        vector: vec![1.0, 0.0],
                        limit: 10,
                        snapshot: CommitSeq(1),
                    },
                    &mut budget(),
                )
                .unwrap_err()
                .code,
            "UNSUPPORTED_SNAPSHOT"
        );
    }

    #[test]
    fn hundred_thousand_known_graph_keys_fit_default_index_budget() {
        let (provider, descriptor, config) = setup(br#"{"dimension":64}"#);
        let deltas: Vec<_> = (0..100_000)
            .map(|i| {
                delta(
                    1,
                    "tenant-a",
                    &format!("claim-{i:032x}"),
                    Some(vec![1.; 64]),
                )
            })
            .collect();
        let estimate = provider
            .build_memory(&descriptor, &config, &deltas)
            .unwrap();
        eprintln!(
            "ANN_KEYS count={} peak={} retained={}",
            deltas.len(),
            estimate.peak_bytes,
            estimate.retained_bytes
        );
        assert!(estimate.peak_bytes < 2 * 1024 * 1024 * 1024);
    }

    #[test]
    fn keyed_plan_covers_replaced_and_deleted_vectors_across_tenants() {
        let (provider, descriptor, config) = setup(CONFIG);
        let mut values = fixture();
        let both = provider
            .build_memory(&descriptor, &config, &values)
            .unwrap();
        let mut deletion = delta(2, "tenant-b", "point-01", None);
        deletion.operation = DeltaOperation::Delete;
        values.extend([
            delta(2, "tenant-a", "point-01", Some(vec![0.0, 1.0])),
            deletion,
            delta(3, "tenant-a", "point-02", None),
        ]);
        let plan = provider
            .build_memory(&descriptor, &config, &values)
            .unwrap();
        assert!(plan.retained_bytes > both.retained_bytes);
        let output = build(&provider, descriptor, &config, &values);
        let actual = output.index.resident_memory_bytes().unwrap();
        assert!(actual <= plan.retained_bytes);
        let files = cognivium_index_api::memory::artifact_file_map_memory_bytes(
            output
                .artifact_files
                .iter()
                .map(|(name, bytes)| (name.len(), bytes.capacity())),
        )
        .unwrap();
        assert!(actual + files <= plan.peak_bytes);
    }

    #[test]
    fn artifact_round_trip_is_deterministic_and_query_equivalent() {
        check_artifact_round_trip(CONFIG);
    }

    #[test]
    fn stratified_round_trip_verifies_recall_and_preserves_rankings() {
        check_artifact_round_trip(
            br#"{"algorithm_id":"builtin.vector.graph.stratified","dimension":2}"#,
        );
    }

    fn check_artifact_round_trip(requested: &[u8]) {
        let (provider, descriptor, config) = setup(requested);
        let values = fixture();
        let build_plan = provider
            .build_memory(&descriptor, &config, &values)
            .unwrap();
        let output = build(&provider, descriptor.clone(), &config, &values);
        let output_ownership = cognivium_index_api::memory::checked_add(
            output.index.resident_memory_bytes().unwrap(),
            cognivium_index_api::memory::artifact_file_map_memory_bytes(
                output
                    .artifact_files
                    .iter()
                    .map(|(name, bytes)| (name.len(), bytes.capacity())),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(output.index.resident_memory_bytes().unwrap() <= build_plan.retained_bytes);
        assert!(output_ownership <= build_plan.peak_bytes);
        let original = search(output.index.as_ref(), "tenant-a", &[1.0, 0.42], 7, 1);
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: ArtifactKey {
                        index_id: descriptor.id.clone(),
                        generation: descriptor.generation,
                    },
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: output.index.watermark(),
                },
                output.artifact_files.clone(),
            )
            .unwrap();
        let artifact = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        let open_plan = provider
            .open_memory(&descriptor, &config, &artifact)
            .unwrap();
        let reopened = provider
            .open(descriptor.clone(), &config, artifact)
            .unwrap();
        assert!(reopened.resident_memory_bytes().unwrap() <= open_plan.retained_bytes);
        assert_eq!(
            original.scores,
            search(reopened.as_ref(), "tenant-a", &[1.0, 0.42], 7, 1).scores
        );

        let mut reversed = values;
        reversed.reverse();
        let second = build(&provider, descriptor, &config, &reversed);
        assert_eq!(output.artifact_files, second.artifact_files);
    }

    #[test]
    fn invalid_vectors_and_structural_corruption_fail_closed() {
        let (provider, descriptor, config) = setup(CONFIG);
        let mut builder = provider.create(descriptor.clone(), &config).unwrap();
        assert_eq!(
            builder
                .ingest(&[delta(1, "tenant-a", "bad", Some(vec![1.0]))])
                .unwrap_err()
                .code,
            "VECTOR_DIMENSION_MISMATCH"
        );
        assert_eq!(
            builder
                .ingest(&[delta(1, "tenant-a", "bad", Some(vec![f32::NAN, 1.0]),)])
                .unwrap_err()
                .code,
            "INVALID_VECTOR"
        );
        assert_eq!(
            builder
                .ingest(&[delta(1, "tenant-a", "zero", Some(vec![0.0, 0.0]))])
                .unwrap_err()
                .code,
            "INVALID_VECTOR"
        );

        let mut output = build(&provider, descriptor.clone(), &config, &fixture());
        output.artifact_files.get_mut(GRAPH_FILE).unwrap()[0] ^= 0xff;
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: ArtifactKey {
                        index_id: descriptor.id.clone(),
                        generation: descriptor.generation,
                    },
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: output.index.watermark(),
                },
                output.artifact_files,
            )
            .unwrap();
        let artifact = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        assert_eq!(
            provider
                .open(descriptor, &config, artifact)
                .unwrap_err()
                .code,
            "VECTOR_INDEX_CORRUPT"
        );
    }

    #[test]
    fn open_rejects_graph_and_rerank_vector_table_mismatch() {
        let (provider, descriptor, config) = setup(CONFIG);
        let mut output = build(&provider, descriptor.clone(), &config, &fixture());
        let mut altered_fixture = fixture();
        altered_fixture[0].vector = Some(vec![1.0, 0.99]);
        let altered = build(&provider, descriptor.clone(), &config, &altered_fixture);
        output.artifact_files.insert(
            VECTOR_FILE.to_owned(),
            altered.artifact_files.get(VECTOR_FILE).unwrap().clone(),
        );

        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: ArtifactKey {
                        index_id: descriptor.id.clone(),
                        generation: descriptor.generation,
                    },
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: output.index.watermark(),
                },
                output.artifact_files,
            )
            .unwrap();
        let artifact = store
            .open(&manifest.body.seed.key, &manifest.manifest_digest)
            .unwrap();
        assert_eq!(
            provider
                .open(descriptor, &config, artifact)
                .unwrap_err()
                .code,
            "INDEX_CORRUPT"
        );
    }

    #[derive(Debug)]
    struct EmptyCandidateIndex;

    impl VectorCandidateIndex for EmptyCandidateIndex {
        fn search(
            &self,
            _tenant: &TenantId,
            _query: &[f32],
            _max_visits: u32,
            _limit: u32,
            _budget: &mut ResourceBudget,
        ) -> Result<Vec<ResourceId>> {
            Ok(Vec::new())
        }

        fn point_count(&self) -> u64 {
            0
        }

        fn vector_digest(
            &self,
            _tenant: &TenantId,
            _resource_id: &ResourceId,
        ) -> Result<Option<Digest>> {
            Ok(None)
        }

        fn verify(&self) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct EmptyAlgorithm;

    impl VectorAlgorithm for EmptyAlgorithm {
        fn algorithm_id(&self) -> ProviderId {
            ProviderId::parse("test.empty").unwrap()
        }

        fn version(&self) -> FormatVersion {
            FormatVersion { major: 1, minor: 0 }
        }

        fn validate(&self, _spec: &VectorBuildSpec) -> Result<()> {
            Ok(())
        }

        fn build(&self, _spec: &VectorBuildSpec, _points: &[VectorPoint]) -> Result<Vec<u8>> {
            Ok(vec![1])
        }

        fn open(
            &self,
            _spec: &VectorBuildSpec,
            _artifact: &[u8],
        ) -> Result<Box<dyn VectorCandidateIndex>> {
            Ok(Box::new(EmptyCandidateIndex))
        }
    }

    #[test]
    fn recall_gate_rejects_low_quality_algorithm() {
        let algorithms = Arc::new(VectorAlgorithmRegistry::default());
        algorithms.register(Arc::new(EmptyAlgorithm)).unwrap();
        let provider = AnnIndexProvider::new(ProviderId::parse("builtin.ann").unwrap(), algorithms);
        let config = provider
            .normalize_config(br#"{"algorithm_id":"test.empty","dimension":2,"min_recall":1.0}"#)
            .unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claims.vector").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&config).unwrap(),
        };
        let mut builder = provider.create(descriptor, &config).unwrap();
        builder.ingest(&fixture()).unwrap();
        assert_eq!(builder.finish().unwrap_err().code, "RECALL_GATE_FAILED");
    }

    #[test]
    fn ann_supports_poincare_and_lorentz_build_open_search_and_recall() {
        let cases = [
            (
                br#"{"dimension":2,"metric":"poincare","curvature":4.0,"max_visits":128,"min_recall":1.0,"recall_sample_size":4,"recall_k":2}"#.as_slice(),
                vec![
                    vec![0.0, 0.0],
                    vec![0.1, 0.0],
                    vec![0.2, 0.0],
                    vec![0.0, 0.3],
                ],
            ),
            (
                br#"{"dimension":2,"metric":"lorentz","curvature":4.0,"max_visits":128,"min_recall":1.0,"recall_sample_size":4,"recall_k":2}"#.as_slice(),
                [0.0_f32, 0.25, 0.5, 0.75]
                    .into_iter()
                    .map(|value| vec![0.5 * value.cosh(), 0.5 * value.sinh()])
                    .collect(),
            ),
        ];
        for (config, vectors) in cases {
            let (provider, descriptor, normalized) = setup(config);
            let deltas = vectors
                .iter()
                .enumerate()
                .map(|(index, vector)| {
                    delta(
                        1,
                        "tenant-hyperbolic",
                        &format!("point-{index}"),
                        Some(vector.clone()),
                    )
                })
                .collect::<Vec<_>>();
            let output = build(&provider, descriptor, &normalized, &deltas);
            assert_eq!(output.verification.recall_at_k, Some(1.0));
            let nearest = search(
                output.index.as_ref(),
                "tenant-hyperbolic",
                &vectors[2],
                4,
                1,
            );
            assert_eq!(nearest.scores[0].id.as_str(), "point-2");
            output.index.verify().unwrap();
        }
    }

    #[test]
    fn ann_supports_complete_p0_metrics_and_role_normalization() {
        let vectors = [vec![10.0, 0.0], vec![1.0, 1.0], vec![-4.0, 0.0]];
        for config in [
            br#"{"dimension":2,"metric":"l2_squared","normalization":"on_write_and_query","max_visits":128,"min_recall":1.0,"recall_sample_size":3,"recall_k":2}"#.as_slice(),
            br#"{"dimension":2,"metric":"inner_product","normalization":"on_write_and_query","max_visits":128,"min_recall":1.0,"recall_sample_size":3,"recall_k":2}"#.as_slice(),
        ] {
            let (provider, descriptor, normalized) = setup(config);
            let deltas = vectors
                .iter()
                .enumerate()
                .map(|(index, vector)| {
                    delta(
                        1,
                        "tenant-euclidean",
                        &format!("point-{index}"),
                        Some(vector.clone()),
                    )
                })
                .collect::<Vec<_>>();
            let output = build(&provider, descriptor, &normalized, &deltas);
            output.index.verify().unwrap();
            let nearest = search(
                output.index.as_ref(),
                "tenant-euclidean",
                &[50.0, 0.0],
                3,
                1,
            );
            assert_eq!(nearest.scores[0].id.as_str(), "point-0");
            assert_eq!(output.verification.recall_at_k, Some(1.0));
        }
    }
}
