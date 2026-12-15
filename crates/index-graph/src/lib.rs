#![forbid(unsafe_code)]

mod artifact;
mod codec;
mod config;
mod memory;
mod model;
mod traversal;
mod verify;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_index_api::memory::IndexMemoryEstimate;
use cognivium_index_api::{
    ArtifactSnapshot, CapabilitySet, ConsistencyCapability, Index, IndexBuildOutput, IndexBuilder,
    IndexDelta, IndexDescriptor, IndexIntegrityDepth, IndexProvider, IndexQuery, IndexScrubReport,
    IndexStatistics, IndexVerificationReport, IndexWatermark, MutableIndex, QueryCapability,
    descriptor_digest,
};
use cognivium_types::{
    CandidateSet, CommitSeq, FilterProvenance, Generation, IdSet, ProviderId, ScoredId,
};
use serde::{Deserialize, Serialize};

use crate::codec::{decode_rows, decode_topology, encode_rows, encode_topology};
use crate::config::{GraphConfig, parse_config};
use crate::model::{BaseData, EdgeDocument, EdgeKey, OverlayData, PreparedMutation, prepare};
use crate::traversal::{TraversalRequest, traverse};

const META_FILE: &str = "graph.meta.json";
const EDGE_FILE: &str = "graph.edges.bin";
const TOPOLOGY_FILE: &str = "graph.topology.bin";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ArtifactMetadata {
    format_major: u16,
    format_minor: u16,
    edge_count: u64,
    vertex_count: u64,
    adjacency_count: u64,
}

#[derive(Debug)]
pub struct GraphIndex {
    descriptor: IndexDescriptor,
    config: GraphConfig,
    base: Arc<BaseData>,
    base_resident_bytes: u64,
    base_watermark: IndexWatermark,
    overlay: RwLock<OverlayData>,
    artifact: Option<ArtifactSnapshot>,
    artifact_bytes: u64,
    resident_bytes: AtomicU64,
}

impl GraphIndex {
    fn overlay(&self) -> Result<RwLockReadGuard<'_, OverlayData>> {
        self.overlay
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "graph overlay lock poisoned"))
    }

    fn search_graph(
        &self,
        query: &IndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        let IndexQuery::GraphExpand {
            tenant,
            seeds,
            relationship_types,
            max_hops,
            limit,
            valid_at,
            snapshot,
        } = query
        else {
            return Err(StableError::new(
                "UNSUPPORTED_CAPABILITY",
                "graph provider only supports graph expansion",
            ));
        };
        if relationship_types.iter().any(|value| {
            value.trim().is_empty()
                || value.len()
                    > usize::try_from(self.config.max_relationship_type_bytes).unwrap_or(usize::MAX)
        }) {
            return Err(StableError::new(
                "INVALID_GRAPH_QUERY",
                "relationship type filter is invalid",
            ));
        }
        let overlay = self.overlay()?;
        if *snapshot != overlay.watermark {
            return Err(StableError::new(
                "UNSUPPORTED_SNAPSHOT",
                "graph provider requires the current indexed snapshot",
            ));
        }
        let report = traverse(
            &self.base,
            &overlay,
            &self.config,
            TraversalRequest {
                tenant: tenant.as_str(),
                seeds,
                relationship_types,
                max_hops: *max_hops,
                limit: *limit,
                valid_at: *valid_at,
            },
            budget,
        )?;
        budget.consume_candidates(report.ranked.len())?;
        let mut ids = IdSet::default();
        let scores = report
            .ranked
            .into_iter()
            .map(|(id, score)| {
                ids.insert(id.clone());
                ScoredId { id, score }
            })
            .collect();
        let candidates = CandidateSet {
            domain: self.descriptor.domain,
            snapshot: *snapshot,
            ids,
            scores,
            filter_provenance: FilterProvenance {
                filters: vec![
                    "tenant".into(),
                    "valid_time".into(),
                    format!("adjacency_visits:{}", report.adjacency_visits),
                    format!("reached_hops:{}", report.reached_hops),
                ],
                policy_generation: Generation(0),
            },
            authoritative_acl_checked: false,
        };
        candidates.validate()?;
        Ok(candidates)
    }
}

impl Index for GraphIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let delta_seq = self
            .overlay()
            .map_or(self.base_watermark.delta_seq, |value| value.watermark);
        IndexWatermark {
            delta_seq,
            ..self.base_watermark
        }
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        self.search_graph(query, budget)
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        let overlay = self.overlay()?;
        let overlay_bytes = overlay
            .changes
            .iter()
            .map(|(key, document)| {
                key.tenant.len()
                    + key.id.len()
                    + document.as_ref().map_or(0, |document| {
                        document.source.id.len()
                            + document
                                .destination
                                .as_ref()
                                .map_or(0, |value| value.id.len())
                            + document.relationship_type.len()
                            + 32
                    })
            })
            .sum::<usize>();
        Ok(IndexStatistics {
            entries: overlay.live_edges,
            bytes: self
                .artifact_bytes
                .saturating_add(u64::try_from(overlay_bytes).unwrap_or(u64::MAX)),
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> Result<()> {
        verify::base(&self.base, &self.config, self.base_watermark.base_seq)?;
        let overlay = self.overlay()?;
        verify::overlay(
            &self.base,
            &overlay,
            &self.config,
            self.base_watermark.base_seq,
        )
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        self.verify()?;
        let Some(artifact) = &self.artifact else {
            return Ok(IndexScrubReport {
                depth: IndexIntegrityDepth::Structural,
                checked_files: 0,
                checked_entries: self.statistics()?.entries,
                checked_pages: 0,
                checked_bytes: 0,
            });
        };
        artifact::scrub(
            artifact,
            u64::try_from(self.base.documents.len())
                .map_err(|_| corrupt("graph edge count exceeds u64"))?,
            budget,
        )
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        Ok(self.resident_bytes.load(Ordering::Acquire))
    }
}

impl MutableIndex for GraphIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        memory::apply(
            self.resident_bytes.load(Ordering::Acquire),
            self.base_resident_bytes,
            deltas,
        )
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        let mut overlay = self
            .overlay
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "graph overlay lock poisoned"))?;
        if deltas
            .iter()
            .all(|delta| delta.operation == cognivium_index_api::DeltaOperation::Noop)
        {
            if deltas
                .iter()
                .any(|delta| delta.commit_seq < overlay.watermark)
            {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "graph delta sequence moved backwards",
                ));
            }
            if let Some(last) = deltas.last() {
                overlay.watermark = last.commit_seq;
            }
            drop(overlay);
            return Ok(self.watermark());
        }
        let (prepared, final_live_edges) = preflight(
            &self.base,
            &overlay,
            &self.config,
            self.base_watermark.base_seq,
            deltas,
        )?;
        for mutation in prepared {
            match mutation {
                PreparedMutation::Upsert(key, document) => {
                    overlay.replace(key, Some(document));
                }
                PreparedMutation::Delete(key) => overlay.replace(key, None),
                PreparedMutation::Noop => {}
            }
        }
        if let Some(last) = deltas.last() {
            overlay.watermark = last.commit_seq;
        }
        overlay.live_edges = final_live_edges;
        let resident_bytes = memory::resident_from_parts(
            self.base_resident_bytes,
            memory::overlay_bytes(&overlay)?,
        )?;
        self.resident_bytes.store(resident_bytes, Ordering::Release);
        drop(overlay);
        Ok(self.watermark())
    }

    fn flush(&self) -> Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

fn preflight(
    base: &BaseData,
    overlay: &OverlayData,
    config: &GraphConfig,
    base_watermark: CommitSeq,
    deltas: &[IndexDelta],
) -> Result<(Vec<PreparedMutation>, u64)> {
    let mut sequence = overlay.watermark;
    let mut prepared = Vec::with_capacity(deltas.len());
    for delta in deltas {
        if delta.commit_seq < sequence || delta.commit_seq < base_watermark {
            return Err(StableError::new(
                "WATERMARK_REGRESSION",
                "graph delta sequence moved backwards",
            ));
        }
        sequence = delta.commit_seq;
        prepared.push(prepare(delta, config)?);
    }

    let mut new_keys = BTreeSet::new();
    let mut live = overlay.live_edges;
    let mut simulated_live = BTreeMap::<EdgeKey, bool>::new();
    let mut simulated_documents = BTreeMap::<EdgeKey, Option<EdgeDocument>>::new();
    let mut shadow_refs = BTreeMap::new();
    let mut delta_vertex_count = overlay.vertex_refs.len();
    for mutation in &prepared {
        let Some(key) = mutation.key() else {
            continue;
        };
        if !overlay.changes.contains_key(key) {
            new_keys.insert(key.clone());
        }
        let previous_live = *simulated_live
            .entry(key.clone())
            .or_insert_with(|| overlay.current_entry(base, key).is_some());
        let next_live = mutation.document().is_some();
        if previous_live != next_live {
            live = if next_live {
                live.checked_add(1)
                    .ok_or_else(|| limit("live edge count overflow"))?
            } else {
                live.checked_sub(1)
                    .ok_or_else(|| corrupt("live edge count underflow"))?
            };
        }
        simulated_live.insert(key.clone(), next_live);

        let previous_document = simulated_documents
            .get(key)
            .cloned()
            .unwrap_or_else(|| overlay.changes.get(key).cloned().unwrap_or_default());
        if let Some(document) = previous_document {
            for endpoint in document.endpoints() {
                adjust_shadow_ref(
                    &mut shadow_refs,
                    &overlay.vertex_refs,
                    endpoint,
                    -1,
                    &mut delta_vertex_count,
                )?;
            }
        }
        if let Some(document) = mutation.document() {
            for endpoint in document.endpoints() {
                adjust_shadow_ref(
                    &mut shadow_refs,
                    &overlay.vertex_refs,
                    endpoint,
                    1,
                    &mut delta_vertex_count,
                )?;
            }
        }
        simulated_documents.insert(key.clone(), mutation.document().cloned());
    }
    let overlay_count = overlay
        .changes
        .len()
        .checked_add(new_keys.len())
        .ok_or_else(|| limit("overlay edge count overflow"))?;
    let untouched_adjacency = overlay
        .vertex_refs
        .iter()
        .filter(|(vertex, _)| !shadow_refs.contains_key(*vertex))
        .try_fold(0_u64, |total, (_, count)| total.checked_add(*count))
        .ok_or_else(|| limit("overlay adjacency count overflow"))?;
    let delta_adjacency = shadow_refs
        .values()
        .try_fold(untouched_adjacency, |total, count| {
            total.checked_add(*count)
        })
        .ok_or_else(|| limit("overlay adjacency count overflow"))?;
    let combined_adjacency = u64::try_from(base.topology.adjacency_count())
        .ok()
        .and_then(|value| value.checked_add(delta_adjacency))
        .ok_or_else(|| limit("combined adjacency count overflow"))?;
    let combined_vertices = base
        .topology
        .vertex_count()
        .checked_add(delta_vertex_count)
        .ok_or_else(|| limit("combined vertex count overflow"))?;
    if u64::try_from(overlay_count).map_or(true, |value| value > config.max_overlay_edges)
        || live > config.max_edges
        || u64::try_from(combined_vertices).map_or(true, |value| value > config.max_vertices)
        || combined_adjacency > config.max_adjacency_entries
    {
        return Err(StableError::new(
            "INDEX_DELTA_LIMIT",
            "graph delta overlay exceeds configured limits",
        ));
    }
    Ok((prepared, live))
}

fn adjust_shadow_ref(
    shadow: &mut BTreeMap<model::VertexKey, u64>,
    current: &BTreeMap<model::VertexKey, u64>,
    vertex: &model::VertexKey,
    delta: i8,
    distinct: &mut usize,
) -> Result<()> {
    let value = shadow
        .entry(vertex.clone())
        .or_insert_with(|| current.get(vertex).copied().unwrap_or(0));
    let before = *value;
    *value = if delta > 0 {
        value
            .checked_add(1)
            .ok_or_else(|| limit("vertex reference count overflow"))?
    } else {
        value
            .checked_sub(1)
            .ok_or_else(|| corrupt("vertex reference count underflow"))?
    };
    if before == 0 && *value > 0 {
        *distinct = distinct
            .checked_add(1)
            .ok_or_else(|| limit("vertex count overflow"))?;
    } else if before > 0 && *value == 0 {
        *distinct = distinct
            .checked_sub(1)
            .ok_or_else(|| corrupt("vertex count underflow"))?;
    }
    Ok(())
}

#[derive(Debug)]
struct Builder {
    descriptor: IndexDescriptor,
    config: GraphConfig,
    documents: BTreeMap<EdgeKey, EdgeDocument>,
    watermark: CommitSeq,
}

impl IndexBuilder for Builder {
    fn ingest(&mut self, deltas: &[IndexDelta]) -> Result<()> {
        let mut documents = self.documents.clone();
        let mut watermark = self.watermark;
        for delta in deltas {
            if delta.commit_seq < watermark {
                return Err(StableError::new(
                    "WATERMARK_REGRESSION",
                    "graph build sequence moved backwards",
                ));
            }
            match prepare(delta, &self.config)? {
                PreparedMutation::Upsert(key, document) => {
                    documents.insert(key, document);
                }
                PreparedMutation::Delete(key) => {
                    documents.remove(&key);
                }
                PreparedMutation::Noop => {}
            }
            watermark = delta.commit_seq;
        }
        if u64::try_from(documents.len()).map_or(true, |value| value > self.config.max_edges) {
            return Err(StableError::new(
                "INDEX_BUILD_LIMIT",
                "graph build exceeds configured edge limit",
            ));
        }
        self.documents = documents;
        self.watermark = watermark;
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<IndexBuildOutput> {
        let base = BaseData::build(self.documents)?;
        let base_watermark = IndexWatermark {
            base_seq: self.watermark,
            delta_seq: self.watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        verify::base(&base, &self.config, self.watermark)?;
        let metadata = metadata(&self.descriptor, &base)?;
        let artifact_files = BTreeMap::from([
            (
                META_FILE.to_owned(),
                serde_json::to_vec(&metadata).map_err(format_error)?,
            ),
            (EDGE_FILE.to_owned(), encode_rows(&base.documents)?),
            (TOPOLOGY_FILE.to_owned(), encode_topology(&base.topology)?),
        ]);
        let artifact_bytes = artifact_files.values().fold(0_u64, |total, bytes| {
            total.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX))
        });
        let edge_count =
            u64::try_from(base.documents.len()).map_err(|_| limit("edge count overflow"))?;
        let overlay = OverlayData::empty(self.watermark, edge_count);
        let base_resident_bytes = memory::base_resident(&base)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let index = GraphIndex {
            descriptor: self.descriptor,
            config: self.config,
            base: Arc::new(base),
            base_resident_bytes,
            base_watermark,
            overlay: RwLock::new(overlay),
            artifact: None,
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
                checked_entries: edge_count,
                exact_samples: 0,
                recall_at_k: None,
                recall_k: None,
            },
        })
    }
}

#[derive(Debug)]
pub struct GraphIndexProvider {
    id: ProviderId,
}

impl GraphIndexProvider {
    pub fn new(id: ProviderId) -> Self {
        Self { id }
    }

    fn validated(&self, descriptor: &IndexDescriptor, config: &[u8]) -> Result<GraphConfig> {
        if descriptor.provider != self.id {
            return Err(StableError::new(
                "PROVIDER_MISMATCH",
                "descriptor provider does not match graph provider",
            ));
        }
        let (config, _, digest) = parse_config(config)?;
        if digest != descriptor.config_digest {
            return Err(StableError::new(
                "CONFIG_DIGEST_MISMATCH",
                "graph config does not match descriptor digest",
            ));
        }
        Ok(config)
    }
}

impl IndexProvider for GraphIndexProvider {
    fn provider_id(&self) -> ProviderId {
        self.id.clone()
    }

    fn capabilities(&self) -> CapabilitySet {
        CapabilitySet {
            queries: BTreeSet::from([QueryCapability::GraphExpand]),
            consistency: ConsistencyCapability::DeltaAware,
            supports_pre_filter: true,
            supports_delete: true,
        }
    }

    fn validate(&self, config: &[u8]) -> Result<Digest> {
        parse_config(config).map(|(_, _, digest)| digest)
    }

    fn build_memory(
        &self,
        descriptor: &IndexDescriptor,
        normalized_config: &[u8],
        deltas: &[IndexDelta],
    ) -> Result<IndexMemoryEstimate> {
        self.validated(descriptor, normalized_config)?;
        memory::build(deltas)
    }

    fn create(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
    ) -> Result<Box<dyn IndexBuilder>> {
        let config = self.validated(&descriptor, normalized_config)?;
        Ok(Box::new(Builder {
            descriptor,
            config,
            documents: BTreeMap::new(),
            watermark: CommitSeq(0),
        }))
    }

    fn open(
        &self,
        descriptor: IndexDescriptor,
        normalized_config: &[u8],
        artifact: ArtifactSnapshot,
    ) -> Result<Box<dyn MutableIndex>> {
        let config = self.validated(&descriptor, normalized_config)?;
        artifact::validate(&artifact)?;
        let seed = &artifact.manifest.body.seed;
        if seed.key.index_id != descriptor.id
            || seed.key.generation != descriptor.generation
            || seed.provider != descriptor.provider
            || seed.format != descriptor.format
            || seed.config_digest != descriptor.config_digest
            || seed.descriptor_digest != descriptor_digest(&descriptor)?
        {
            return Err(StableError::new(
                "ARTIFACT_DESCRIPTOR_MISMATCH",
                "graph artifact is not bound to the requested descriptor",
            ));
        }
        if artifact.files.keys().cloned().collect::<BTreeSet<_>>()
            != BTreeSet::from([
                META_FILE.to_owned(),
                EDGE_FILE.to_owned(),
                TOPOLOGY_FILE.to_owned(),
            ])
        {
            return Err(corrupt("graph artifact file set is invalid"));
        }
        let decoded_metadata: ArtifactMetadata = serde_json::from_slice(
            artifact
                .files
                .get(META_FILE)
                .ok_or_else(|| corrupt("graph metadata is missing"))?,
        )
        .map_err(format_error)?;
        let documents = decode_rows(
            artifact
                .files
                .get(EDGE_FILE)
                .ok_or_else(|| corrupt("graph edge rows are missing"))?,
            &config,
        )?;
        let topology = decode_topology(
            artifact
                .files
                .get(TOPOLOGY_FILE)
                .ok_or_else(|| corrupt("graph topology is missing"))?,
            &config,
        )?;
        let base = BaseData {
            topology,
            documents,
        };
        if seed.watermark.base_seq != seed.watermark.delta_seq
            || decoded_metadata != metadata(&descriptor, &base)?
        {
            return Err(corrupt("graph metadata or base watermark is invalid"));
        }
        verify::base(&base, &config, seed.watermark.base_seq)?;
        let edge_count =
            u64::try_from(base.documents.len()).map_err(|_| corrupt("edge count overflow"))?;
        let overlay = OverlayData::empty(seed.watermark.delta_seq, edge_count);
        let base_resident_bytes = memory::base_resident(&base)?;
        let resident_bytes =
            memory::resident_from_parts(base_resident_bytes, memory::overlay_bytes(&overlay)?)?;
        let artifact_bytes = artifact.manifest.body.total_bytes;
        let index = GraphIndex {
            descriptor,
            config,
            base: Arc::new(base),
            base_resident_bytes,
            base_watermark: seed.watermark,
            overlay: RwLock::new(overlay),
            artifact: Some(artifact),
            artifact_bytes,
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
        let config = self.validated(descriptor, normalized_config)?;
        memory::open(artifact, &config)
    }
}

fn metadata(descriptor: &IndexDescriptor, base: &BaseData) -> Result<ArtifactMetadata> {
    Ok(ArtifactMetadata {
        format_major: descriptor.format.major,
        format_minor: descriptor.format.minor,
        edge_count: u64::try_from(base.documents.len())
            .map_err(|_| limit("edge count overflow"))?,
        vertex_count: u64::try_from(base.topology.vertex_count())
            .map_err(|_| limit("vertex count overflow"))?,
        adjacency_count: u64::try_from(base.topology.adjacency_count())
            .map_err(|_| limit("adjacency count overflow"))?,
    })
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_INDEX_LIMIT", message)
}

fn format_error(error: serde_json::Error) -> StableError {
    StableError::new("GRAPH_INDEX_FORMAT", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;
    use cognivium_index_api::{
        ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation, FormatVersion,
        GraphEdgeDelta,
    };
    use cognivium_index_artifact_local::LocalArtifactStore;
    use cognivium_types::{Domain, IndexId, ResourceId, TenantId};

    use super::*;

    fn provider() -> GraphIndexProvider {
        GraphIndexProvider::new(ProviderId::parse("graph.csr-csc").unwrap())
    }

    fn descriptor(provider: &GraphIndexProvider) -> IndexDescriptor {
        IndexDescriptor {
            id: IndexId::parse("claim-graph").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(2),
            config_digest: provider.validate(b"{}").unwrap(),
        }
    }

    fn delta(
        seq: u64,
        tenant: &str,
        id: &str,
        source: &str,
        destination: Option<&str>,
    ) -> IndexDelta {
        graph_delta(seq, tenant, id, source, destination, "related", 0, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn graph_delta(
        seq: u64,
        tenant: &str,
        id: &str,
        source: &str,
        destination: Option<&str>,
        relationship_type: &str,
        valid_from: i64,
        valid_to: Option<i64>,
    ) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(seq),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(id).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse(source).unwrap(),
                destination: destination.map(|value| ResourceId::parse(value).unwrap()),
                relationship_type: relationship_type.into(),
                valid_from,
                valid_to,
            }),
        }
    }

    fn query(snapshot: u64, limit: usize) -> IndexQuery {
        IndexQuery::GraphExpand {
            tenant: TenantId::parse("tenant-a").unwrap(),
            seeds: vec![ResourceId::parse("edge-1").unwrap()],
            relationship_types: BTreeSet::new(),
            max_hops: 2,
            limit,
            valid_at: 5,
            snapshot: CommitSeq(snapshot),
        }
    }

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(
            candidates,
            1024 * 1024,
            Deadline::after(Duration::from_secs(1)),
        )
    }

    fn build() -> (GraphIndexProvider, IndexDescriptor, IndexBuildOutput) {
        let provider = provider();
        let descriptor = descriptor(&provider);
        let mut builder = provider.create(descriptor.clone(), b"{}").unwrap();
        builder.ingest(&fixture()).unwrap();
        let output = builder.finish().unwrap();
        (provider, descriptor, output)
    }

    fn fixture() -> Vec<IndexDelta> {
        vec![
            delta(1, "tenant-a", "edge-1", "a", Some("b")),
            delta(1, "tenant-a", "edge-2", "a", Some("c")),
            delta(1, "tenant-a", "edge-3", "d", Some("b")),
            delta(1, "tenant-a", "edge-4", "c", Some("e")),
            delta(1, "tenant-b", "foreign", "a", Some("b")),
        ]
    }

    #[test]
    fn base_delta_traversal_is_bidirectional_tenant_stable_and_budgeted() {
        let (_, _, output) = build();
        let index = output.index;
        let result = index.search(&query(1, 10), &mut budget(10)).unwrap();
        assert_eq!(
            result
                .ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["edge-2", "edge-3", "edge-4"]
        );
        assert!(
            result
                .filter_provenance
                .filters
                .iter()
                .any(|value| value.starts_with("adjacency_visits:"))
        );

        let mut update = delta(2, "tenant-a", "edge-2", "x", Some("y"));
        let apply_plan = index.apply_memory(std::slice::from_ref(&update)).unwrap();
        index.apply(std::slice::from_ref(&update)).unwrap();
        assert!(index.resident_memory_bytes().unwrap() <= apply_plan.retained_bytes);
        let updated = index.search(&query(2, 10), &mut budget(10)).unwrap();
        assert_eq!(
            updated
                .ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["edge-3"]
        );
        update.commit_seq = CommitSeq(3);
        update.operation = DeltaOperation::Delete;
        index.apply(&[update]).unwrap();
        index.verify().unwrap();
        assert_eq!(index.statistics().unwrap().entries, 4);

        let mut narrow = budget(0);
        assert_eq!(
            index.search(&query(3, 10), &mut narrow).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(narrow.remaining_candidates(), 0);
        assert_eq!(
            index
                .search(&query(2, 10), &mut budget(10))
                .unwrap_err()
                .code,
            "UNSUPPORTED_SNAPSHOT"
        );
    }

    #[test]
    fn traversal_filters_type_and_half_open_time_and_enforces_resource_limits() {
        let provider = provider();
        let descriptor = descriptor(&provider);
        let mut builder = provider.create(descriptor, b"{}").unwrap();
        builder
            .ingest(&[
                delta(1, "tenant-a", "edge-seed", "a", Some("b")),
                graph_delta(
                    1,
                    "tenant-a",
                    "edge-live-source-only",
                    "a",
                    None,
                    "related",
                    0,
                    Some(10),
                ),
                graph_delta(
                    1,
                    "tenant-a",
                    "edge-expired",
                    "a",
                    None,
                    "related",
                    0,
                    Some(5),
                ),
                graph_delta(1, "tenant-a", "edge-future", "a", None, "related", 6, None),
                graph_delta(
                    1,
                    "tenant-a",
                    "edge-other-type",
                    "a",
                    None,
                    "different",
                    0,
                    None,
                ),
            ])
            .unwrap();
        let index = builder.finish().unwrap().index;
        let filtered = IndexQuery::GraphExpand {
            tenant: TenantId::parse("tenant-a").unwrap(),
            seeds: vec![ResourceId::parse("edge-seed").unwrap()],
            relationship_types: BTreeSet::from(["related".to_owned()]),
            max_hops: 1,
            limit: 10,
            valid_at: 5,
            snapshot: CommitSeq(1),
        };
        let result = index.search(&filtered, &mut budget(10)).unwrap();
        assert_eq!(
            result
                .ids
                .iter()
                .map(ResourceId::as_str)
                .collect::<Vec<_>>(),
            vec!["edge-live-source-only"]
        );

        let mut no_io = ResourceBudget::new(10, 0, Deadline::after(Duration::from_secs(1)));
        assert_eq!(
            index.search(&filtered, &mut no_io).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        let mut expired = ResourceBudget::new(10, 1024, Deadline::after(Duration::ZERO));
        assert_eq!(
            index.search(&filtered, &mut expired).unwrap_err().code,
            "DEADLINE_EXCEEDED"
        );
    }

    #[test]
    fn invalid_batch_and_overlay_limit_are_atomic() {
        let provider = provider();
        let mut descriptor = descriptor(&provider);
        let config = br#"{"max_overlay_edges":1}"#;
        descriptor.config_digest = provider.validate(config).unwrap();
        let mut builder = provider.create(descriptor, config).unwrap();
        builder
            .ingest(&[delta(1, "tenant-a", "edge-1", "a", Some("b"))])
            .unwrap();
        let index = builder.finish().unwrap().index;
        let before = index.statistics().unwrap();
        let mut invalid = delta(2, "tenant-a", "bad", "x", Some("y"));
        invalid.graph.as_mut().unwrap().valid_to = Some(0);
        assert!(
            index
                .apply(&[delta(2, "tenant-a", "edge-2", "a", Some("c")), invalid,])
                .is_err()
        );
        assert_eq!(index.statistics().unwrap().entries, before.entries);
        assert_eq!(index.watermark().delta_seq, CommitSeq(1));

        index
            .apply(&[delta(2, "tenant-a", "edge-2", "a", Some("c"))])
            .unwrap();
        assert_eq!(
            index
                .apply(&[delta(3, "tenant-a", "edge-3", "a", Some("d"))])
                .unwrap_err()
                .code,
            "INDEX_DELTA_LIMIT"
        );
        assert_eq!(index.watermark().delta_seq, CommitSeq(2));
        index.verify().unwrap();
    }

    #[test]
    fn artifact_round_trip_is_deterministic_and_bound() {
        let (provider, descriptor, output) = build();
        let mut ephemeral_budget = budget(10);
        let ephemeral_scrub = output.index.scrub(&mut ephemeral_budget).unwrap();
        assert_eq!(ephemeral_scrub.depth, IndexIntegrityDepth::Structural);
        assert_eq!(ephemeral_scrub.checked_files, 0);
        let build_plan = provider
            .build_memory(&descriptor, b"{}", &fixture())
            .unwrap();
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
        let mut second_builder = provider.create(descriptor.clone(), b"{}").unwrap();
        second_builder
            .ingest(&[
                delta(1, "tenant-b", "foreign", "a", Some("b")),
                delta(1, "tenant-a", "edge-4", "c", Some("e")),
                delta(1, "tenant-a", "edge-3", "d", Some("b")),
                delta(1, "tenant-a", "edge-2", "a", Some("c")),
                delta(1, "tenant-a", "edge-1", "a", Some("b")),
            ])
            .unwrap();
        let second = second_builder.finish().unwrap();
        assert_eq!(output.artifact_files, second.artifact_files);

        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let watermark = output.index.watermark();
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: key.clone(),
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark,
                },
                output.artifact_files,
            )
            .unwrap();
        let artifact = store.open(&key, &manifest.manifest_digest).unwrap();
        let artifact_bytes = artifact.manifest.body.total_bytes;
        let mut corrupt_artifact = artifact.clone();
        corrupt_artifact.files.get_mut(EDGE_FILE).unwrap()[0] ^= 0xff;
        assert_eq!(
            provider
                .open(descriptor.clone(), b"{}", corrupt_artifact)
                .unwrap_err()
                .code,
            "GRAPH_INDEX_CORRUPT"
        );
        let open_plan = provider.open_memory(&descriptor, b"{}", &artifact).unwrap();
        let reopened = provider.open(descriptor, b"{}", artifact).unwrap();
        assert!(reopened.resident_memory_bytes().unwrap() <= open_plan.retained_bytes);
        let expected = second.index.search(&query(1, 10), &mut budget(10)).unwrap();
        let actual = reopened.search(&query(1, 10), &mut budget(10)).unwrap();
        assert_eq!(actual.ids, expected.ids);
        reopened.verify().unwrap();
        let mut rejected = ResourceBudget::new(
            10,
            artifact_bytes - 1,
            Deadline::after(Duration::from_secs(1)),
        );
        let rejected_remaining = rejected.remaining_io_bytes();
        assert_eq!(
            reopened.scrub(&mut rejected).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(rejected.remaining_io_bytes(), rejected_remaining);
        let mut admitted =
            ResourceBudget::new(10, artifact_bytes, Deadline::after(Duration::from_secs(1)));
        let scrub = reopened.scrub(&mut admitted).unwrap();
        assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
        assert_eq!(scrub.checked_files, 3);
        assert_eq!(scrub.checked_entries, 5);
        assert_eq!(scrub.checked_bytes, artifact_bytes);
        assert_eq!(admitted.remaining_io_bytes(), 0);
    }

    #[test]
    fn open_memory_covers_multi_tenant_decoder_capacity_growth() {
        let provider = provider();
        let descriptor = descriptor(&provider);
        let deltas = (0..64)
            .map(|ordinal| {
                delta(
                    1,
                    &format!("tenant-{}", ordinal % 4),
                    &format!("edge-{ordinal:04}"),
                    &format!("source-{ordinal:04}"),
                    Some(&format!("destination-{ordinal:04}")),
                )
            })
            .collect::<Vec<_>>();
        let mut builder = provider.create(descriptor.clone(), b"{}").unwrap();
        builder.ingest(&deltas).unwrap();
        let output = builder.finish().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let manifest = store
            .publish(
                ArtifactManifestSeed {
                    format: descriptor.format,
                    key: key.clone(),
                    provider: descriptor.provider.clone(),
                    descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                    config_digest: descriptor.config_digest.clone(),
                    watermark: output.index.watermark(),
                },
                output.artifact_files,
            )
            .unwrap();
        let artifact = store.open(&key, &manifest.manifest_digest).unwrap();
        let plan = provider.open_memory(&descriptor, b"{}", &artifact).unwrap();
        let reopened = provider.open(descriptor, b"{}", artifact).unwrap();
        assert!(reopened.resident_memory_bytes().unwrap() <= plan.retained_bytes);
    }
}
