#![forbid(unsafe_code)]

mod config;
mod external;
mod format;
#[cfg_attr(not(test), allow(dead_code))]
mod format_v2;
mod memory;
mod model;
mod paged;
#[cfg_attr(not(test), allow(dead_code))]
mod range;

pub use paged::PagedGraphAnalyticsIndexProvider;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{
    AnalyticsOutput, AnalyticsResultRow, GraphAnalyticsKernel, GraphAnalyticsQuery,
    GraphAnalyticsResponse, GraphProjection, GraphVertex,
};
use cognivium_graph_analytics_native::NativeGraphAnalytics;
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactSnapshot, CapabilitySet, ConsistencyCapability, DeltaOperation, Index,
    IndexBuildOutput, IndexBuilder, IndexDelta, IndexDescriptor, IndexIntegrityDepth,
    IndexProvider, IndexQuery, IndexScrubReport, IndexStatistics, IndexVerificationReport,
    IndexWatermark, MutableIndex, QueryCapability, descriptor_digest,
};
use cognivium_types::{CandidateSet, CommitSeq, Domain, ProviderId};
use serde::{Deserialize, Serialize};

use crate::config::{AnalyticsConfig, parse};
use crate::format::{
    FileChecksum, checksums, decode, decoded_bytes, encode, page_count, verify_checksums,
};
use crate::model::{
    EdgeDocument, StoredJob, StoredTopology, algorithm, build_projection, job_seed, prepare,
    projection, run_jobs, split_results, topology, validation_request,
};

const META_FILE: &str = "analytics.meta.json";
const VERTICES_FILE: &str = "vertices.bin";
const TOPOLOGY_FILE: &str = "topology.bin";
const SCORES_FILE: &str = "scores.bin";
const MEMBERSHIPS_FILE: &str = "memberships.bin";
const CHECKSUMS_FILE: &str = "checksums.bin";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ArtifactMetadata {
    format_major: u16,
    format_minor: u16,
    source_generation: u64,
    source_snapshot: u64,
    vertex_count: u64,
    edge_count: u64,
    job_count: u64,
    page_bytes: u32,
    codec_id: u16,
    codec_version: u16,
}

#[derive(Debug, Clone, Copy)]
struct RuntimeState {
    observed_head: CommitSeq,
    stale_since: Option<CommitSeq>,
}

#[derive(Debug)]
pub struct GraphAnalyticsIndex {
    descriptor: IndexDescriptor,
    config: AnalyticsConfig,
    projection: Arc<GraphProjection>,
    jobs: BTreeMap<String, StoredJob>,
    base_watermark: IndexWatermark,
    runtime: RwLock<RuntimeState>,
    artifact_files: Arc<BTreeMap<String, Vec<u8>>>,
    artifact_checksums: BTreeMap<String, FileChecksum>,
    resident_bytes: u64,
}

impl GraphAnalyticsIndex {
    fn runtime(&self) -> Result<RuntimeState> {
        self.runtime
            .read()
            .map(|value| *value)
            .map_err(|_| lock_error())
    }

    fn query_page(
        &self,
        query: &GraphAnalyticsQuery,
        job: &StoredJob,
    ) -> Result<(Vec<AnalyticsResultRow>, usize)> {
        let tenant = &query.tenant;
        let start = usize::try_from(query.offset).map_err(|_| {
            StableError::new(
                "INVALID_GRAPH_ANALYTICS_QUERY",
                "query offset exceeds usize",
            )
        })?;
        let end = start.saturating_add(usize::try_from(query.limit).unwrap_or(usize::MAX));
        let mut matched = 0_usize;
        let mut rows = Vec::with_capacity(usize::try_from(query.limit).unwrap_or(0));
        let mut admit = |row: AnalyticsResultRow| {
            if (start..end).contains(&matched) {
                rows.push(row);
            }
            matched = matched.saturating_add(1);
        };
        match &job.output {
            AnalyticsOutput::Scores(scores) => {
                for score in scores {
                    let vertex = self
                        .projection
                        .vertices
                        .get(score.ordinal as usize)
                        .ok_or_else(|| corrupt("score ordinal is outside vertex table"))?;
                    if vertex.tenant == *tenant {
                        admit(AnalyticsResultRow::Score {
                            vertex: vertex.id.clone(),
                            value: score.value,
                        });
                    }
                }
            }
            AnalyticsOutput::Memberships(memberships) => {
                for membership in memberships {
                    let vertex = self
                        .projection
                        .vertices
                        .get(membership.ordinal as usize)
                        .ok_or_else(|| corrupt("membership ordinal is outside vertex table"))?;
                    if vertex.tenant == *tenant {
                        let community = self
                            .projection
                            .vertices
                            .get(membership.community as usize)
                            .ok_or_else(|| corrupt("community ordinal is outside vertex table"))?;
                        admit(AnalyticsResultRow::Membership {
                            vertex: vertex.id.clone(),
                            community: community.id.clone(),
                        });
                    }
                }
            }
            AnalyticsOutput::Similarities(values) => {
                for (value, pair) in values.iter().zip(&job.similarity_pairs) {
                    let left = self
                        .projection
                        .vertices
                        .get(pair.left as usize)
                        .ok_or_else(|| corrupt("similarity ordinal is outside vertex table"))?;
                    let right = self
                        .projection
                        .vertices
                        .get(pair.right as usize)
                        .ok_or_else(|| corrupt("similarity ordinal is outside vertex table"))?;
                    if left.tenant == *tenant && right.tenant == *tenant {
                        admit(AnalyticsResultRow::Similarity {
                            left: left.id.clone(),
                            right: right.id.clone(),
                            value: *value,
                        });
                    }
                }
            }
        }
        Ok((rows, matched))
    }

    fn verify_contents(&self) -> Result<()> {
        self.projection.verify()?;
        if self.projection.vertex_count() as u64 > self.config.max_vertices
            || self.projection.edge_count() as u64 > self.config.max_edges
            || self.jobs.len() != self.config.jobs.len()
        {
            return Err(corrupt("analytics counts exceed configuration"));
        }
        for (id, job) in &self.jobs {
            let configured = self
                .config
                .jobs
                .iter()
                .find(|configured| configured.id() == id)
                .ok_or_else(|| corrupt("analytics result has no configured job"))?;
            let configured_bytes = serde_json::to_vec(configured).map_err(format_error)?;
            if id != &job.job_id
                || job.metadata.source_snapshot != self.base_watermark.base_seq
                || job.metadata.source_generation.0 != self.config.source_generation
                || job.metadata.algorithm != algorithm(configured)
                || job.metadata.config_digest != Digest::blake3(&configured_bytes)
                || job.metadata.seed != job_seed(configured)
                || !job.metadata.converged
            {
                return Err(corrupt("analytics job metadata is inconsistent"));
            }
            match &job.output {
                AnalyticsOutput::Scores(values) => {
                    if values.iter().any(|value| {
                        value.ordinal as usize >= self.projection.vertex_count()
                            || !value.value.is_finite()
                    }) {
                        return Err(corrupt("analytics score row is invalid"));
                    }
                }
                AnalyticsOutput::Memberships(values) => {
                    if values.iter().any(|value| {
                        value.ordinal as usize >= self.projection.vertex_count()
                            || value.community as usize >= self.projection.vertex_count()
                    }) {
                        return Err(corrupt("analytics membership row is invalid"));
                    }
                }
                AnalyticsOutput::Similarities(values) => {
                    if values.len() != job.similarity_pairs.len()
                        || values.iter().any(|value| !value.is_finite())
                        || job.similarity_pairs.iter().any(|pair| {
                            pair.left as usize >= self.projection.vertex_count()
                                || pair.right as usize >= self.projection.vertex_count()
                        })
                    {
                        return Err(corrupt("analytics similarity row is invalid"));
                    }
                }
            }
        }
        Ok(())
    }
}

impl Index for GraphAnalyticsIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let observed = self
            .runtime
            .read()
            .map_or(self.base_watermark.delta_seq, |value| value.observed_head);
        IndexWatermark {
            delta_seq: observed,
            ..self.base_watermark
        }
    }

    fn search(&self, _query: &IndexQuery, _budget: &mut ResourceBudget) -> Result<CandidateSet> {
        Err(StableError::new(
            "UNSUPPORTED_CAPABILITY",
            "graph analytics provider uses the typed graph_analytics operation",
        ))
    }

    fn graph_analytics(
        &self,
        query: &GraphAnalyticsQuery,
        budget: &mut ResourceBudget,
    ) -> Result<GraphAnalyticsResponse> {
        if query.job_id.is_empty() || query.limit == 0 || query.limit > self.config.max_query_rows {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_QUERY",
                "job ID or page limit is invalid",
            ));
        }
        let runtime = self.runtime()?;
        if let Some(stale_since) = runtime.stale_since {
            return Err(StableError::new(
                "GRAPH_ANALYTICS_STALE",
                format!(
                    "analytics generation became stale at commit {}",
                    stale_since.0
                ),
            ));
        }
        let job = self.jobs.get(&query.job_id).ok_or_else(|| {
            StableError::new("GRAPH_ANALYTICS_JOB_NOT_FOUND", "analytics job is absent")
        })?;
        if query
            .expected_source_snapshot
            .is_some_and(|snapshot| snapshot != job.metadata.source_snapshot)
        {
            return Err(StableError::new(
                "GRAPH_ANALYTICS_SNAPSHOT_MISMATCH",
                "analytics job source snapshot differs from the requested snapshot",
            ));
        }
        budget.consume_candidates(usize::try_from(query.limit).unwrap_or(usize::MAX))?;
        let (rows, total_rows) = self.query_page(query, job)?;
        let start = usize::try_from(query.offset).unwrap_or(usize::MAX);
        if start > total_rows {
            return Err(StableError::new(
                "INVALID_GRAPH_ANALYTICS_QUERY",
                "query offset is beyond the result set",
            ));
        }
        let end = start.saturating_add(rows.len());
        let next_offset = (end < total_rows).then(|| u64::try_from(end).unwrap_or(u64::MAX));
        Ok(GraphAnalyticsResponse {
            result_generation: self.descriptor.generation,
            metadata: job.metadata.clone(),
            rows,
            next_offset,
            stale: false,
        })
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        Ok(IndexStatistics {
            entries: self.projection.vertex_count() as u64,
            bytes: self.artifact_files.values().fold(0_u64, |total, bytes| {
                total.saturating_add(bytes.len() as u64)
            }),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        self.verify_contents()?;
        verify_checksums(&self.artifact_files, &self.artifact_checksums)
    }

    fn stale_since(&self) -> Option<CommitSeq> {
        self.runtime.read().ok().and_then(|value| value.stale_since)
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        let bytes = self
            .artifact_files
            .values()
            .try_fold(0_u64, |total, file| {
                total
                    .checked_add(file.len() as u64)
                    .ok_or_else(|| corrupt("artifact byte count overflow"))
            })?;
        budget.consume_io(bytes)?;
        self.verify()?;
        let checked_pages = [VERTICES_FILE, TOPOLOGY_FILE, SCORES_FILE, MEMBERSHIPS_FILE]
            .into_iter()
            .try_fold(0_u64, |total, name| {
                total
                    .checked_add(u64::from(page_count(&self.artifact_files[name])?))
                    .ok_or_else(|| corrupt("artifact page count overflow"))
            })?;
        Ok(IndexScrubReport {
            depth: IndexIntegrityDepth::FullArtifact,
            checked_files: u32::try_from(self.artifact_files.len()).unwrap_or(u32::MAX),
            checked_entries: self.projection.vertex_count() as u64,
            checked_pages,
            checked_bytes: bytes,
        })
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes)
    }
}

impl MutableIndex for GraphAnalyticsIndex {
    fn apply_memory(&self, _deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        Ok(IndexMemoryEstimate::retained(self.resident_bytes))
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut runtime = self.runtime.write().map_err(|_| lock_error())?;
        for delta in deltas {
            if delta.commit_seq < runtime.observed_head {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "analytics watermark moved backwards",
                ));
            }
            runtime.observed_head = runtime.observed_head.max(delta.commit_seq);
            if delta.operation != DeltaOperation::Noop {
                runtime.stale_since.get_or_insert(delta.commit_seq);
            }
        }
        let watermark = IndexWatermark {
            delta_seq: runtime.observed_head,
            ..self.base_watermark
        };
        Ok(watermark)
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

#[derive(Debug)]
struct Builder {
    descriptor: IndexDescriptor,
    config: AnalyticsConfig,
    kernel: Arc<dyn GraphAnalyticsKernel>,
    documents: BTreeMap<(String, String), EdgeDocument>,
    watermark: CommitSeq,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        for delta in deltas {
            if delta.commit_seq < self.watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "analytics build input moved backwards",
                ));
            }
            self.watermark = self.watermark.max(delta.commit_seq);
            let key = (
                delta.tenant.as_str().to_owned(),
                delta.resource_id.as_str().to_owned(),
            );
            if let Some(document) = prepare(delta)? {
                self.documents.insert(key, document);
            } else if delta.operation == DeltaOperation::Delete {
                self.documents.remove(&key);
            }
            if self.documents.len() as u64 > self.config.max_edges {
                return Err(StableError::new(
                    "GRAPH_ANALYTICS_LIMIT",
                    "build edge count exceeds max_edges",
                ));
            }
        }
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let projection = build_projection(&self.documents, &self.config)?;
        let candidates = usize::try_from(self.config.max_result_rows)
            .map_err(|_| StableError::new("GRAPH_ANALYTICS_LIMIT", "result limit overflow"))?;
        let mut budget = ResourceBudget::new(
            candidates,
            0,
            Deadline::after(Duration::from_millis(self.config.max_build_millis)),
        );
        let jobs = run_jobs(
            &projection,
            &self.config,
            self.kernel.as_ref(),
            self.watermark,
            &mut budget,
        )?;
        let files = artifact_files(
            &self.descriptor,
            &self.config,
            &projection,
            &jobs,
            self.watermark,
        )?;
        let artifact_checksums: BTreeMap<String, FileChecksum> = serde_json::from_slice(
            files
                .get(CHECKSUMS_FILE)
                .ok_or_else(|| corrupt("checksum inventory is missing"))?,
        )
        .map_err(format_error)?;
        let resident_bytes = memory::resident(
            &projection,
            &jobs,
            files.values().map(|value| value.len() as u64).sum(),
        )?;
        let base_watermark = IndexWatermark {
            base_seq: self.watermark,
            delta_seq: self.watermark,
            schema_generation: self.descriptor.generation,
            policy_generation: self.descriptor.generation,
        };
        let index = GraphAnalyticsIndex {
            descriptor: self.descriptor,
            config: self.config,
            projection: Arc::new(projection),
            jobs: jobs
                .into_iter()
                .map(|job| (job.job_id.clone(), job))
                .collect(),
            base_watermark,
            runtime: RwLock::new(RuntimeState {
                observed_head: self.watermark,
                stale_since: None,
            }),
            artifact_files: Arc::new(files.clone()),
            artifact_checksums,
            resident_bytes,
        };
        index.verify()?;
        Ok(IndexBuildOutput {
            index: Box::new(index),
            artifact_files: files,
            artifact_producer: None,
            verification: IndexVerificationReport {
                checked_files: 6,
                checked_entries: u64::try_from(self.documents.len()).unwrap_or(u64::MAX),
                exact_samples: u32::try_from(self.documents.len()).unwrap_or(u32::MAX),
                recall_at_k: None,
                recall_k: None,
            },
        })
    }
}

#[derive(Debug)]
pub struct GraphAnalyticsIndexProvider {
    id: ProviderId,
    kernel: Arc<dyn GraphAnalyticsKernel>,
}

impl GraphAnalyticsIndexProvider {
    pub fn new(id: ProviderId) -> Self {
        Self {
            id,
            kernel: Arc::new(NativeGraphAnalytics::new()),
        }
    }

    pub fn with_kernel(id: ProviderId, kernel: Arc<dyn GraphAnalyticsKernel>) -> Self {
        Self { id, kernel }
    }

    fn validated(&self, descriptor: &IndexDescriptor, bytes: &[u8]) -> Result<AnalyticsConfig> {
        if descriptor.provider != self.id || descriptor.domain != Domain::Node {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor does not match graph analytics provider",
            ));
        }
        let (config, _, digest) = parse(bytes)?;
        for job in &config.jobs {
            self.kernel.validate(&validation_request(job))?;
        }
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "analytics config does not match descriptor digest",
            ));
        }
        Ok(config)
    }
}

impl IndexProvider for GraphAnalyticsIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([QueryCapability::GraphAnalytics]),
            consistency: ConsistencyCapability::EventuallyConsistent,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        parse(config).map(|(_, _, digest)| digest)
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, config)?;
        memory::build(deltas, &config)
    }

    fn create(&self, descriptor: IndexDescriptor, config: &[u8]) -> Result<Box<dyn IndexBuilder>> {
        let config = self.validated(&descriptor, config)?;
        Ok(Box::new(Builder {
            descriptor,
            config,
            kernel: self.kernel.clone(),
            documents: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn open(
        &self,
        descriptor: IndexDescriptor,
        config: &[u8],
        artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, config)?;
        validate_binding(&descriptor, &artifact)?;
        validate_file_set(&artifact.files)?;
        let metadata: ArtifactMetadata =
            serde_json::from_slice(&artifact.files[META_FILE]).map_err(format_error)?;
        validate_metadata(
            &descriptor,
            &config,
            &metadata,
            artifact.manifest.body.seed.watermark,
        )?;
        let artifact_checksums: BTreeMap<String, FileChecksum> =
            serde_json::from_slice(&artifact.files[CHECKSUMS_FILE]).map_err(format_error)?;
        verify_checksums(&artifact.files, &artifact_checksums)?;
        let maximum = maximum_decoded(&config)?;
        let vertices: Vec<GraphVertex> = decode(&artifact.files[VERTICES_FILE], maximum)?;
        let topology: StoredTopology = decode(&artifact.files[TOPOLOGY_FILE], maximum)?;
        let mut jobs: Vec<StoredJob> = decode(&artifact.files[SCORES_FILE], maximum)?;
        jobs.extend(decode::<Vec<StoredJob>>(
            &artifact.files[MEMBERSHIPS_FILE],
            maximum,
        )?);
        let projection = projection(vertices, topology);
        let resident_bytes = memory::resident(
            &projection,
            &jobs,
            artifact
                .files
                .values()
                .map(|value| value.len() as u64)
                .sum(),
        )?;
        let base_watermark = artifact.manifest.body.seed.watermark;
        let index = GraphAnalyticsIndex {
            descriptor,
            config,
            projection: Arc::new(projection),
            jobs: jobs
                .into_iter()
                .map(|job| (job.job_id.clone(), job))
                .collect(),
            base_watermark,
            runtime: RwLock::new(RuntimeState {
                observed_head: base_watermark.delta_seq,
                stale_since: None,
            }),
            artifact_files: Arc::new(artifact.files),
            artifact_checksums,
            resident_bytes,
        };
        index.verify()?;
        Ok(Box::new(index))
    }

    fn open_memory(
        &self,
        descriptor: &IndexDescriptor,
        config: &[u8],
        artifact: &ArtifactSnapshot,
    ) -> Result<IndexMemoryEstimate> {
        let config = self.validated(descriptor, config)?;
        validate_binding(descriptor, artifact)?;
        validate_file_set(&artifact.files)?;
        let maximum = maximum_decoded(&config)?;
        let decoded = [VERTICES_FILE, TOPOLOGY_FILE, SCORES_FILE, MEMBERSHIPS_FILE]
            .into_iter()
            .try_fold(0_u64, |total, name| {
                let bytes = decoded_bytes(&artifact.files[name])?;
                if bytes > maximum {
                    return Err(StableError::new(
                        "GRAPH_ANALYTICS_LIMIT",
                        "decoded artifact file exceeds configured limit",
                    ));
                }
                total
                    .checked_add(bytes)
                    .ok_or_else(|| corrupt("decoded artifact size overflow"))
            })?;
        memory::open(artifact, decoded)
    }
}

fn artifact_files(
    descriptor: &IndexDescriptor,
    config: &AnalyticsConfig,
    projection: &GraphProjection,
    jobs: &[StoredJob],
    snapshot: CommitSeq,
) -> Result<BTreeMap<String, Vec<u8>>> {
    let key = config.codec.key();
    let (scores, memberships) = split_results(jobs);
    let metadata = ArtifactMetadata {
        format_major: descriptor.format.major,
        format_minor: descriptor.format.minor,
        source_generation: config.source_generation,
        source_snapshot: snapshot.0,
        vertex_count: projection.vertex_count() as u64,
        edge_count: projection.edge_count() as u64,
        job_count: jobs.len() as u64,
        page_bytes: config.page_bytes,
        codec_id: key.id,
        codec_version: key.version,
    };
    let mut files = BTreeMap::from([
        (
            META_FILE.to_owned(),
            serde_json::to_vec(&metadata).map_err(format_error)?,
        ),
        (
            VERTICES_FILE.to_owned(),
            encode(&projection.vertices, key, config.page_bytes)?,
        ),
        (
            TOPOLOGY_FILE.to_owned(),
            encode(&topology(projection), key, config.page_bytes)?,
        ),
        (
            SCORES_FILE.to_owned(),
            encode(&scores, key, config.page_bytes)?,
        ),
        (
            MEMBERSHIPS_FILE.to_owned(),
            encode(&memberships, key, config.page_bytes)?,
        ),
    ]);
    let inventory = checksums(files.iter().map(|(name, bytes)| (name.as_str(), bytes)))?;
    files.insert(
        CHECKSUMS_FILE.to_owned(),
        serde_json::to_vec(&inventory).map_err(format_error)?,
    );
    Ok(files)
}

fn validate_binding(descriptor: &IndexDescriptor, artifact: &ArtifactSnapshot) -> Result<()> {
    let seed = &artifact.manifest.body.seed;
    if seed.key.index_id != descriptor.id
        || seed.key.generation != descriptor.generation
        || seed.provider != descriptor.provider
        || seed.format != descriptor.format
        || seed.config_digest != descriptor.config_digest
        || seed.descriptor_digest != descriptor_digest(descriptor)?
    {
        Err(corrupt("artifact descriptor binding differs"))
    } else {
        Ok(())
    }
}

fn validate_file_set(files: &BTreeMap<String, Vec<u8>>) -> Result<()> {
    if files.keys().map(String::as_str).collect::<BTreeSet<_>>()
        != BTreeSet::from([
            META_FILE,
            VERTICES_FILE,
            TOPOLOGY_FILE,
            SCORES_FILE,
            MEMBERSHIPS_FILE,
            CHECKSUMS_FILE,
        ])
    {
        Err(corrupt("artifact file set differs"))
    } else {
        Ok(())
    }
}

fn validate_metadata(
    descriptor: &IndexDescriptor,
    config: &AnalyticsConfig,
    metadata: &ArtifactMetadata,
    watermark: IndexWatermark,
) -> Result<()> {
    let key = config.codec.key();
    if metadata.format_major != descriptor.format.major
        || metadata.format_minor != descriptor.format.minor
        || metadata.source_generation != config.source_generation
        || metadata.source_snapshot != watermark.base_seq.0
        || watermark.base_seq != watermark.delta_seq
        || metadata.vertex_count > config.max_vertices
        || metadata.edge_count > config.max_edges
        || metadata.job_count != config.jobs.len() as u64
        || metadata.page_bytes != config.page_bytes
        || metadata.codec_id != key.id
        || metadata.codec_version != key.version
    {
        Err(corrupt("artifact metadata differs from its binding"))
    } else {
        Ok(())
    }
}

fn maximum_decoded(config: &AnalyticsConfig) -> Result<u64> {
    config
        .max_vertices
        .checked_mul(512)
        .and_then(|value| value.checked_add(config.max_edges.saturating_mul(16)))
        .and_then(|value| value.checked_add(config.max_result_rows.saturating_mul(256)))
        .and_then(|value| value.checked_add(1_048_576))
        .ok_or_else(|| StableError::new("GRAPH_ANALYTICS_LIMIT", "artifact limit overflow"))
}

fn corrupt(message: &str) -> StableError {
    StableError::new("GRAPH_ANALYTICS_ARTIFACT_CORRUPT", message)
}

fn format_error(error: serde_json::Error) -> StableError {
    StableError::new("GRAPH_ANALYTICS_FORMAT", error.to_string())
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "graph analytics runtime lock poisoned")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod performance;
