use std::collections::BTreeMap;
use std::sync::Arc;

use std::time::Duration;

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, ExternalBuildProjection, ExternalBuildReceipt,
    ExternalIndexBuildOutput, ExternalIndexBuilder, IndexDeltaSource, IndexDescriptor,
    IndexVerificationReport, IndexWatermark, TrackedArtifactBuildWorkspace, descriptor_digest,
};
use cognivium_integer_codec::IntegerCodecRegistry;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_types::Generation;

use super::chunk::{SpillResult, SpillRun, spill_chunks};
use super::final_control::{ArtifactMetadataV2, write_control_files};
use super::final_readback::{FinalSemantic, VerifiedFinalFile, write_verified_v2_file};
use super::final_results::{create_membership_emitter, create_score_emitter};
use super::final_topology::create_topology_emitter;
use super::final_vertices::create_vertex_emitter;
use super::job_runner::{JobExecutionPlan, execute_jobs};
use super::join::{OrdinalJoinPlan, build_ordinal_edges};
use super::merge::merge_runs;
use super::ordinal::build_vertex_ordinals;
use super::plan::{build_plan, build_profiled_plan};
use super::run::{RunEmitter, RunSpec};
use crate::format_v2::envelope::{FileKind, FileSpec};
use crate::paged::PagedAnalyticsConfig;
use crate::range::topology::TopologyRangeReader;
use crate::range::vertices::VertexRangeReader;

const RESULT_RUN_RECORD_BYTES: u32 = 4_352;
const AUXILIARY_RECORD_EXTRA_BYTES: u64 = 32 * 1024 + 64;
const RUN_CHAIN_DOMAIN: &[u8] = b"cognivium.graph-analytics.external-build.v2\0";

#[derive(Debug)]
pub(crate) struct PagedExternalBuilder {
    descriptor: IndexDescriptor,
    config: PagedAnalyticsConfig,
    canonical_config: Vec<u8>,
    plan: ExternalBuildPlan,
}

impl PagedExternalBuilder {
    pub(crate) fn new(
        descriptor: IndexDescriptor,
        config: PagedAnalyticsConfig,
        canonical_config: &[u8],
        plan: ExternalBuildPlan,
    ) -> Self {
        Self {
            descriptor,
            config,
            canonical_config: canonical_config.to_vec(),
            plan,
        }
    }
}

impl ExternalIndexBuilder for PagedExternalBuilder {
    fn build(
        self: Box<Self>,
        source: &mut dyn IndexDeltaSource,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ExternalIndexBuildOutput> {
        let shape = source.shape().validate()?;
        let projection = source.projection().cloned();
        let plan = self.plan.validate(shape)?;
        let expected = expected_plan(
            &self.config,
            &self.canonical_config,
            shape,
            projection.as_ref(),
            &self.descriptor,
        )?;
        if plan != expected {
            return Err(contract(
                "external builder plan differs from the frozen provider plan",
            ));
        }
        let primary_spec = run_spec(
            &self.config,
            &self.canonical_config,
            shape.snapshot,
            self.config.analytics.page_bytes,
        )?;
        let result_spec = run_spec(
            &self.config,
            &self.canonical_config,
            shape.snapshot,
            RESULT_RUN_RECORD_BYTES,
        )?;
        let codecs = PageCodecRuntime::isolated_with_builtins();
        let integers = Arc::new(IntegerCodecRegistry::with_builtins());
        let deadline = Deadline::after(Duration::from_millis(
            self.config.analytics.max_build_millis,
        ));
        let mut workspace = TrackedArtifactBuildWorkspace::new(workspace, plan.workspace_plan())?;

        let spilled = spill_chunks(
            source,
            &mut workspace,
            &self.config,
            primary_spec,
            plan,
            Some(deadline),
        )?;
        deadline.check()?;
        validate_projection(&spilled, projection.as_ref())?;
        let spill_runs = u32::try_from(spilled.runs.len())
            .map_err(|_| limit("graph spill run count exceeds u32"))?;
        let merged = merge_runs(spilled.runs, &mut workspace, primary_spec, plan)?;
        deadline.check()?;
        let source_passes = merged.as_ref().map_or(0, |value| value.passes);
        let source_chain = merged
            .as_ref()
            .map(|value| value.chain_digest.clone())
            .unwrap_or_else(|| empty_chain(shape.snapshot.0, primary_spec.config_digest));
        let primary = match merged {
            Some(value) => value.run,
            None => empty_run(&mut workspace, primary_spec)?,
        };

        let vertices = build_vertex_ordinals(
            &primary,
            &mut workspace,
            primary_spec,
            self.config.analytics.max_vertices,
        )?;
        deadline.check()?;
        let (maximum_auxiliary_records, maximum_auxiliary_payload_bytes) = join_bounds(
            shape.maximum_records.min(self.config.analytics.max_edges),
            shape.maximum_record_bytes,
            projection.as_ref(),
        )?;
        let edges = build_ordinal_edges(
            &primary,
            &vertices,
            &mut workspace,
            OrdinalJoinPlan {
                run: primary_spec,
                build: plan,
                maximum_edges: self.config.analytics.max_edges,
                maximum_auxiliary_records,
                maximum_auxiliary_payload_bytes,
            },
        )?;
        deadline.check()?;

        let mut vertex_emitter = create_vertex_emitter(
            &vertices,
            &workspace,
            &self.config,
            primary_spec,
            codecs.clone(),
        )?;
        let vertex_spec = vertex_emitter.plan().header.spec;
        let vertex_final = write_verified_v2_file(
            "vertices.bin",
            &mut vertex_emitter,
            &mut workspace,
            &self.config,
            codecs.clone(),
        )?;
        require_vertex_semantic(&vertex_final, vertices.vertices)?;

        let mut topology_emitter = create_topology_emitter(
            &edges,
            &workspace,
            vertices.vertices,
            &self.config,
            primary_spec,
            codecs.clone(),
            integers.clone(),
        )?;
        let topology_spec = topology_emitter.plan().header.spec;
        let topology_final = write_verified_v2_file(
            "topology.bin",
            &mut topology_emitter,
            &mut workspace,
            &self.config,
            codecs.clone(),
        )?;
        deadline.check()?;
        require_topology_semantic(&topology_final, vertices.vertices, edges.edges)?;

        let (vertex_reader, _) = VertexRangeReader::open(
            vertex_final.source.clone(),
            vertex_spec,
            codecs.clone(),
            self.config.layout.maximum_extent_bytes,
            self.config.layout.maximum_root_bytes,
        )?;
        let (topology_reader, _) = TopologyRangeReader::open(
            topology_final.source.clone(),
            topology_spec,
            codecs.clone(),
            integers,
            self.config.layout.maximum_extent_bytes,
            self.config.layout.maximum_root_bytes,
        )?;

        workspace.remove_scratch(primary.artifact.id)?;
        workspace.remove_scratch(vertices.run.artifact.id)?;
        if let Some(run) = &edges.forward {
            workspace.remove_scratch(run.artifact.id)?;
        }
        if let Some(run) = &edges.reverse {
            workspace.remove_scratch(run.artifact.id)?;
        }

        let jobs = execute_jobs(
            &vertex_reader,
            Arc::new(topology_reader),
            &mut workspace,
            &self.config.analytics,
            JobExecutionPlan {
                external: plan,
                result_run_spec: result_spec,
                weighted_run_spec: primary_spec,
                weighted_file_spec: FileSpec {
                    kind: FileKind::WeightedLevel,
                    page_payload_bytes: self.config.analytics.page_bytes,
                    default_codec: self.config.analytics.codec.key(),
                    snapshot: shape.snapshot.0,
                    config_digest: primary_spec.config_digest,
                },
                codecs: codecs.clone(),
                maximum_root_bytes: self.config.layout.maximum_root_bytes,
                extent_bytes: self.config.layout.maximum_extent_bytes,
                deadline,
            },
        )?;
        deadline.check()?;

        let mut score_emitter = create_score_emitter(
            jobs.scores.as_ref(),
            &workspace,
            vertices.vertices,
            &self.config,
            result_spec,
            codecs.clone(),
        )?;
        let score_final = write_verified_v2_file(
            "scores.bin",
            &mut score_emitter,
            &mut workspace,
            &self.config,
            codecs.clone(),
        )?;
        let mut membership_emitter = create_membership_emitter(
            jobs.memberships.as_ref(),
            &workspace,
            vertices.vertices,
            &self.config,
            result_spec,
            codecs.clone(),
        )?;
        let membership_final = write_verified_v2_file(
            "memberships.bin",
            &mut membership_emitter,
            &mut workspace,
            &self.config,
            codecs,
        )?;
        deadline.check()?;
        require_result_semantics(
            &score_final,
            &membership_final,
            vertices.vertices,
            jobs.rows,
        )?;
        if let Some(run) = &jobs.scores {
            workspace.remove_scratch(run.artifact.id)?;
        }
        if let Some(run) = &jobs.memberships {
            workspace.remove_scratch(run.artifact.id)?;
        }

        let mut files = BTreeMap::new();
        files.insert("vertices.bin".to_owned(), vertex_final.control.clone());
        files.insert("topology.bin".to_owned(), topology_final.control.clone());
        files.insert("scores.bin".to_owned(), score_final.control.clone());
        files.insert(
            "memberships.bin".to_owned(),
            membership_final.control.clone(),
        );
        let metadata = ArtifactMetadataV2 {
            schema: 1,
            format: self.descriptor.format,
            provider: self.descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&self.descriptor)?,
            config_digest: self.descriptor.config_digest.clone(),
            source_generation: self.config.analytics.source_generation,
            source_snapshot: shape.snapshot.0,
            projection_digest: spilled.projection_digest.clone(),
            vertices: vertices.vertices,
            edges: edges.edges,
            result_rows: jobs.rows,
            topology_proof_digest: edges.proof_digest.clone(),
            files,
            jobs: jobs.jobs,
        };
        let control = write_control_files(&metadata, &mut workspace)?;
        if workspace.has_scratch() {
            return Err(contract(
                "graph external builder retained scratch after finalization",
            ));
        }
        let usage = workspace.usage();
        if usage.final_files != plan.final_file_count
            || usage.final_bytes > plan.maximum_final_bytes
        {
            return Err(contract(
                "graph final output differs from the frozen workspace plan",
            ));
        }
        let merge_passes = merge_passes(
            source_passes,
            edges.merge_passes,
            jobs.score_compaction.merge_passes,
            jobs.membership_compaction.merge_passes,
            plan.maximum_merge_passes,
        )?;
        let run_chain_digest = combined_chain(
            &source_chain,
            &edges.proof_digest,
            &jobs.score_compaction.chain_digest,
            &jobs.membership_compaction.chain_digest,
            &control.verification_digest,
        );
        let receipt = ExternalBuildReceipt {
            source_snapshot: shape.snapshot,
            source_records: spilled.source_records,
            source_bytes: spilled.source_bytes,
            output_records: spilled.accepted_source_records,
            spill_runs,
            merge_passes,
            scratch_peak_bytes: usage.scratch_peak_bytes,
            scratch_peak_entries: usage.scratch_peak_entries,
            final_bytes: usage.final_bytes,
            final_file_count: usage.final_files,
            run_chain_digest,
        };
        receipt.validate(shape, plan)?;
        Ok(ExternalIndexBuildOutput {
            watermark: IndexWatermark {
                base_seq: shape.snapshot,
                delta_seq: shape.snapshot,
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
            verification: IndexVerificationReport {
                checked_files: usage.final_files,
                checked_entries: checked_entries(&metadata)?,
                exact_samples: u32::try_from(metadata.vertices).unwrap_or(u32::MAX),
                recall_at_k: Some(1.0),
                recall_k: Some(1),
            },
            receipt,
        })
    }
}

fn expected_plan(
    config: &PagedAnalyticsConfig,
    canonical: &[u8],
    shape: cognivium_index_api::ExternalBuildSourceShape,
    projection: Option<&ExternalBuildProjection>,
    descriptor: &IndexDescriptor,
) -> Result<ExternalBuildPlan> {
    match projection {
        Some(projection) => build_profiled_plan(
            config,
            canonical,
            shape,
            projection,
            &descriptor.provider,
            &descriptor.config_digest,
        ),
        None => build_plan(config, canonical, shape),
    }
}

fn run_spec(
    config: &PagedAnalyticsConfig,
    canonical: &[u8],
    snapshot: cognivium_types::CommitSeq,
    maximum_record_bytes: u32,
) -> Result<RunSpec> {
    RunSpec::new_with_extent(
        config.analytics.page_bytes,
        maximum_record_bytes,
        config.layout.extent_bytes,
        snapshot,
        canonical,
    )
}

fn empty_run(workspace: &mut TrackedArtifactBuildWorkspace<'_>, spec: RunSpec) -> Result<SpillRun> {
    let mut emitter = RunEmitter::from_records(spec, Vec::new())?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("empty graph run returned no summary"))?;
    Ok(SpillRun { artifact, summary })
}

fn validate_projection(
    spilled: &SpillResult,
    projection: Option<&ExternalBuildProjection>,
) -> Result<()> {
    if let Some(projection) = projection
        && (spilled.projection_digest.as_ref() != Some(&projection.projection_digest)
            || spilled.primary_records > projection.maximum_primary_records
            || spilled.primary_payload_bytes > projection.maximum_primary_payload_bytes)
    {
        return Err(contract(
            "graph expansion changed after its authority profile",
        ));
    }
    Ok(())
}

fn join_bounds(
    eligible: u64,
    source_record_bytes: u64,
    projection: Option<&ExternalBuildProjection>,
) -> Result<(u64, u64)> {
    if let Some(projection) = projection {
        return Ok((
            projection.maximum_auxiliary_records,
            projection.maximum_auxiliary_payload_bytes,
        ));
    }
    let records = mul(eligible, 4)?;
    let record_bytes = source_record_bytes
        .checked_add(AUXILIARY_RECORD_EXTRA_BYTES)
        .ok_or_else(|| limit("graph auxiliary record bound overflows"))?;
    Ok((records, mul(records, record_bytes)?))
}

fn require_vertex_semantic(file: &VerifiedFinalFile, vertices: u64) -> Result<()> {
    if file.semantic != (FinalSemantic::Vertices { vertices }) {
        return Err(corrupt("final vertex semantic total differs"));
    }
    Ok(())
}

fn require_topology_semantic(file: &VerifiedFinalFile, vertices: u64, edges: u64) -> Result<()> {
    if file.semantic != (FinalSemantic::Topology { vertices, edges }) {
        return Err(corrupt("final topology semantic totals differ"));
    }
    Ok(())
}

fn require_result_semantics(
    scores: &VerifiedFinalFile,
    memberships: &VerifiedFinalFile,
    vertices: u64,
    rows: u64,
) -> Result<()> {
    let FinalSemantic::Scores {
        vertices: score_vertices,
        rows: score_rows,
    } = scores.semantic
    else {
        return Err(corrupt("score final file has another semantic kind"));
    };
    let FinalSemantic::Memberships {
        vertices: membership_vertices,
        rows: membership_rows,
    } = memberships.semantic
    else {
        return Err(corrupt("membership final file has another semantic kind"));
    };
    if score_vertices != vertices
        || membership_vertices != vertices
        || score_rows.checked_add(membership_rows) != Some(rows)
    {
        return Err(corrupt("final result semantic totals differ"));
    }
    Ok(())
}

fn merge_passes(
    source: u16,
    join: u16,
    scores: u16,
    memberships: u16,
    maximum: u16,
) -> Result<u16> {
    source
        .checked_add(join)
        .and_then(|value| value.checked_add(scores))
        .and_then(|value| value.checked_add(memberships))
        .filter(|value| *value <= maximum)
        .ok_or_else(|| limit("graph total merge passes exceed the frozen plan"))
}

fn checked_entries(metadata: &ArtifactMetadataV2) -> Result<u64> {
    metadata
        .vertices
        .checked_add(
            metadata
                .edges
                .checked_mul(2)
                .ok_or_else(|| limit("graph checked edge total overflows"))?,
        )
        .and_then(|value| value.checked_add(metadata.result_rows))
        .ok_or_else(|| limit("graph verification entry total overflows"))
}

fn empty_chain(snapshot: u64, config_digest: [u8; 32]) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(RUN_CHAIN_DOMAIN);
    hasher.update(&snapshot.to_le_bytes());
    hasher.update(&config_digest);
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn combined_chain(
    source: &Digest,
    topology: &Digest,
    scores: &Digest,
    memberships: &Digest,
    control: &Digest,
) -> Digest {
    let mut hasher = blake3::Hasher::new();
    hasher.update(RUN_CHAIN_DOMAIN);
    for digest in [source, topology, scores, memberships, control] {
        hasher.update(&(digest.algorithm.len() as u64).to_le_bytes());
        hasher.update(digest.algorithm.as_bytes());
        hasher.update(&(digest.value.len() as u64).to_le_bytes());
        hasher.update(digest.value.as_bytes());
    }
    Digest::from_blake3_bytes(*hasher.finalize().as_bytes())
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph producer byte bound overflows"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_EXTERNAL_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_graph_analytics_api::{CentralityKind, CentralityMode, GraphAnalyticsQuery};
    use cognivium_index_api::memory::index_delta_memory_bytes;
    use cognivium_index_api::{
        ArtifactKey, ArtifactManifestSeed, ArtifactStore, CapabilitySet, ConsistencyCapability,
        DeltaOperation, FormatVersion, GraphEdgeDelta, IndexDelta, IndexIntegrityDepth,
        IndexProvider, QueryCapability,
    };
    use cognivium_index_artifact_local::LocalArtifactStore;
    use cognivium_index_runtime::IndexMemoryRuntime;
    use cognivium_types::{CommitSeq, Domain, IndexId, ResourceId, TenantId};

    use super::*;
    use crate::config::{JobConfig, NamedPair, NamedWeight};
    use crate::paged::PagedGraphAnalyticsIndexProvider;

    #[derive(Debug)]
    struct VecSource {
        shape: cognivium_index_api::ExternalBuildSourceShape,
        values: std::vec::IntoIter<IndexDelta>,
    }

    impl IndexDeltaSource for VecSource {
        fn shape(&self) -> cognivium_index_api::ExternalBuildSourceShape {
            self.shape
        }

        fn next(&mut self) -> Result<Option<IndexDelta>> {
            Ok(self.values.next())
        }
    }

    #[derive(Debug)]
    struct NeverReadSource {
        shape: cognivium_index_api::ExternalBuildSourceShape,
    }

    impl IndexDeltaSource for NeverReadSource {
        fn shape(&self) -> cognivium_index_api::ExternalBuildSourceShape {
            self.shape
        }

        fn next(&mut self) -> Result<Option<IndexDelta>> {
            panic!("capacity admission must reject before consuming the graph source")
        }
    }

    fn delta(tenant: &str, claim: &str, source: &str, destination: &str) -> IndexDelta {
        IndexDelta {
            commit_seq: CommitSeq(9),
            tenant: TenantId::parse(tenant).unwrap(),
            resource_id: ResourceId::parse(claim).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: Some(GraphEdgeDelta {
                source: ResourceId::parse(source).unwrap(),
                destination: Some(ResourceId::parse(destination).unwrap()),
                relationship_type: "related".into(),
                valid_from: 0,
                valid_to: None,
            }),
        }
    }

    #[test]
    fn persistent_external_build_publishes_opens_and_queries_all_result_families() {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.max_vertices = 100;
        config.analytics.max_edges = 100;
        config.analytics.max_result_rows = 100;
        config.analytics.jobs = vec![
            JobConfig::PageRank {
                job_id: "rank".into(),
                config: Default::default(),
            },
            JobConfig::PersonalizedPageRank {
                job_id: "ppr".into(),
                tenant: "tenant-a".into(),
                config: Default::default(),
                seeds: vec![NamedWeight {
                    vertex: "a".into(),
                    weight: 1.0,
                }],
            },
            JobConfig::WeaklyConnectedComponents {
                job_id: "wcc".into(),
            },
            JobConfig::Louvain {
                job_id: "community".into(),
                config: Default::default(),
            },
            JobConfig::Leiden {
                job_id: "leiden".into(),
                config: Default::default(),
            },
            JobConfig::Centrality {
                job_id: "degree".into(),
                kind: CentralityKind::TotalDegree,
                mode: CentralityMode::Exact,
            },
            JobConfig::Similarity {
                job_id: "similarity".into(),
                tenant: "tenant-b".into(),
                metric: cognivium_graph_analytics_api::SimilarityMetric::Jaccard,
                pairs: vec![NamedPair {
                    left: "x".into(),
                    right: "y".into(),
                }],
            },
        ];
        config.external.run_memory_bytes = 4 * 1024 * 1024;
        config.external.fan_in = 2;
        config.external.maximum_runs = 128;
        config.external.maximum_scratch_bytes = 256 * 1024 * 1024;
        config.external.maximum_final_bytes = 128 * 1024 * 1024;
        let requested = serde_json::to_vec(&config).unwrap();
        let canonical = provider.normalize_config(&requested).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("paged-graph-e2e").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: std::collections::BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&canonical).unwrap(),
        };
        let values = vec![
            delta("tenant-a", "a-b", "a", "b"),
            delta("tenant-a", "b-a", "b", "a"),
            delta("tenant-b", "x-y", "x", "y"),
            delta("tenant-b", "y-x", "y", "x"),
        ];
        let bytes = values
            .iter()
            .map(index_delta_memory_bytes)
            .collect::<Result<Vec<_>>>()
            .unwrap();
        let shape = cognivium_index_api::ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: values.len() as u64,
            maximum_input_bytes: bytes.iter().sum(),
            maximum_record_bytes: *bytes.iter().max().unwrap(),
            maximum_text_bytes: 0,
        };
        let mut source = VecSource {
            shape,
            values: values.into_iter(),
        };
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let watermark = IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let seed = ArtifactManifestSeed {
            format: descriptor.format,
            key: key.clone(),
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark,
        };
        let directory = tempfile::Builder::new()
            .prefix("paged-graph-external-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
        let published = runtime
            .build_external_and_publish(
                &provider,
                descriptor.clone(),
                &canonical,
                &store,
                seed,
                &mut source,
            )
            .unwrap();
        assert_eq!(published.manifest.body.files.len(), 6);
        assert_eq!(published.output.receipt.output_records, 4);
        assert_eq!(published.output.verification.checked_files, 6);
        let snapshot = store
            .open_range(&key, &published.manifest.manifest_digest)
            .unwrap();
        let index = provider
            .open_range(descriptor, &canonical, snapshot)
            .unwrap();
        for (job, tenant, rows) in [
            ("rank", "tenant-a", 2),
            ("wcc", "tenant-a", 2),
            ("community", "tenant-b", 2),
            ("leiden", "tenant-a", 2),
            ("degree", "tenant-b", 2),
            ("ppr", "tenant-a", 2),
            ("similarity", "tenant-b", 1),
        ] {
            let response = index
                .graph_analytics(
                    &GraphAnalyticsQuery {
                        tenant: TenantId::parse(tenant).unwrap(),
                        job_id: job.into(),
                        offset: 0,
                        limit: 10,
                        expected_source_snapshot: Some(CommitSeq(9)),
                    },
                    &mut ResourceBudget::new(
                        10,
                        1024 * 1024 * 1024,
                        Deadline::after(Duration::from_secs(10)),
                    ),
                )
                .unwrap();
            assert_eq!(response.rows.len(), rows);
        }
        let artifact_bytes = index.statistics().unwrap().bytes;
        let mut scrub_budget = ResourceBudget::new(
            1,
            1024 * 1024 * 1024,
            Deadline::after(Duration::from_secs(10)),
        );
        let scrub = index.scrub(&mut scrub_budget).unwrap();
        assert_eq!(scrub.depth, IndexIntegrityDepth::FullArtifact);
        assert_eq!(scrub.checked_files, 6);
        assert_eq!(scrub.checked_entries, 4);
        assert_eq!(scrub.checked_bytes, artifact_bytes);
        assert!(scrub.checked_pages > 4);
    }

    #[test]
    fn empty_external_build_publishes_complete_verified_generation() {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.max_vertices = 1;
        config.analytics.max_edges = 1;
        config.analytics.max_result_rows = 1;
        config.analytics.jobs = vec![JobConfig::WeaklyConnectedComponents {
            job_id: "wcc".into(),
        }];
        config.external.run_memory_bytes = 4 * 1024 * 1024;
        config.external.fan_in = 2;
        config.external.maximum_runs = 128;
        config.external.maximum_scratch_bytes = 256 * 1024 * 1024;
        config.external.maximum_final_bytes = 128 * 1024 * 1024;
        let requested = serde_json::to_vec(&config).unwrap();
        let canonical = provider.normalize_config(&requested).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("paged-graph-empty-e2e").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: std::collections::BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&canonical).unwrap(),
        };
        let shape = cognivium_index_api::ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: 0,
            maximum_input_bytes: 0,
            maximum_record_bytes: 0,
            maximum_text_bytes: 0,
        };
        let mut source = VecSource {
            shape,
            values: Vec::new().into_iter(),
        };
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let watermark = IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let seed = ArtifactManifestSeed {
            format: descriptor.format,
            key: key.clone(),
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark,
        };
        let directory = tempfile::Builder::new()
            .prefix("paged-graph-empty-external-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
        let published = runtime
            .build_external_and_publish(
                &provider,
                descriptor.clone(),
                &canonical,
                &store,
                seed,
                &mut source,
            )
            .unwrap();
        let receipt = &published.output.receipt;
        assert_eq!(receipt.source_records, 0);
        assert_eq!(receipt.source_bytes, 0);
        assert_eq!(receipt.output_records, 0);
        assert_eq!(receipt.spill_runs, 0);
        assert_eq!(receipt.merge_passes, 0);
        assert_eq!(receipt.final_file_count, 6);
        assert_eq!(published.output.verification.checked_files, 6);
        assert_eq!(
            published
                .manifest
                .body
                .files
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            vec![
                "analytics.meta.json",
                "checksums.bin",
                "memberships.bin",
                "scores.bin",
                "topology.bin",
                "vertices.bin",
            ]
        );

        let snapshot = store
            .open_range(&key, &published.manifest.manifest_digest)
            .unwrap();
        let index = provider
            .open_range(descriptor, &canonical, snapshot)
            .unwrap();
        index.verify().unwrap();
        assert_eq!(index.statistics().unwrap().entries, 0);
    }

    #[test]
    fn missing_scoped_tenant_fails_without_publishing_generation() {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.max_vertices = 2;
        config.analytics.max_edges = 2;
        config.analytics.max_result_rows = 2;
        config.analytics.jobs = vec![JobConfig::PersonalizedPageRank {
            job_id: "ppr".into(),
            tenant: "tenant-b".into(),
            config: Default::default(),
            seeds: vec![NamedWeight {
                vertex: "ghost".into(),
                weight: 1.0,
            }],
        }];
        config.external.run_memory_bytes = 4 * 1024 * 1024;
        config.external.fan_in = 2;
        config.external.maximum_runs = 128;
        config.external.maximum_scratch_bytes = 256 * 1024 * 1024;
        config.external.maximum_final_bytes = 128 * 1024 * 1024;
        let requested = serde_json::to_vec(&config).unwrap();
        let canonical = provider.normalize_config(&requested).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("paged-graph-missing-tenant-e2e").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: std::collections::BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&canonical).unwrap(),
        };
        let values = vec![delta("tenant-a", "a-a", "a", "a")];
        let source_bytes = index_delta_memory_bytes(&values[0]).unwrap();
        let shape = cognivium_index_api::ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: 1,
            maximum_input_bytes: source_bytes,
            maximum_record_bytes: source_bytes,
            maximum_text_bytes: 0,
        };
        let mut source = VecSource {
            shape,
            values: values.into_iter(),
        };
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let watermark = IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let seed = ArtifactManifestSeed {
            format: descriptor.format,
            key: key.clone(),
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark,
        };
        let directory = tempfile::Builder::new()
            .prefix("paged-graph-missing-tenant-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
        let error = runtime
            .build_external_and_publish(
                &provider,
                descriptor,
                &canonical,
                &store,
                seed,
                &mut source,
            )
            .unwrap_err();
        assert_eq!(error.code, "INVALID_GRAPH_ANALYTICS_JOB");
        assert!(!store.contains(&key).unwrap());
        assert_eq!(runtime.snapshot().external_build.successful_builds, 0);
        assert_eq!(runtime.snapshot().external_build.rejected_builds, 1);
    }

    #[test]
    fn device_capacity_rejects_graph_plan_before_source_or_staging() {
        let provider = PagedGraphAnalyticsIndexProvider::default();
        let mut config = PagedAnalyticsConfig::default();
        config.analytics.max_vertices = 2;
        config.analytics.max_edges = 2;
        config.analytics.max_result_rows = 2;
        config.analytics.jobs = vec![JobConfig::WeaklyConnectedComponents {
            job_id: "wcc".into(),
        }];
        config.external.run_memory_bytes = 4 * 1024 * 1024;
        config.external.fan_in = 2;
        config.external.maximum_runs = 128;
        config.external.maximum_scratch_bytes = 256 * 1024 * 1024;
        config.external.maximum_final_bytes = 128 * 1024 * 1024;
        let requested = serde_json::to_vec(&config).unwrap();
        let canonical = provider.normalize_config(&requested).unwrap();
        let descriptor = IndexDescriptor {
            id: IndexId::parse("paged-graph-capacity-e2e").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Node,
            capabilities: CapabilitySet {
                queries: std::collections::BTreeSet::from([QueryCapability::GraphAnalytics]),
                consistency: ConsistencyCapability::EventuallyConsistent,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 2, minor: 0 },
            generation: Generation(1),
            config_digest: provider.validate(&canonical).unwrap(),
        };
        let shape = cognivium_index_api::ExternalBuildSourceShape {
            snapshot: CommitSeq(9),
            maximum_records: 1,
            maximum_input_bytes: 4 * 1024,
            maximum_record_bytes: 4 * 1024,
            maximum_text_bytes: 0,
        };
        let mut source = NeverReadSource { shape };
        let key = ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        };
        let watermark = IndexWatermark {
            base_seq: shape.snapshot,
            delta_seq: shape.snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let seed = ArtifactManifestSeed {
            format: descriptor.format,
            key: key.clone(),
            provider: descriptor.provider.clone(),
            descriptor_digest: descriptor_digest(&descriptor).unwrap(),
            config_digest: descriptor.config_digest.clone(),
            watermark,
        };
        let directory = tempfile::Builder::new()
            .prefix("paged-graph-capacity-")
            .tempdir_in(env!("CARGO_MANIFEST_DIR"))
            .unwrap();
        let store = LocalArtifactStore::open(directory.path())
            .unwrap()
            .with_capacity_emergency_reserve_bytes(u64::MAX);
        let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
        let error = runtime
            .build_external_and_publish(
                &provider,
                descriptor,
                &canonical,
                &store,
                seed,
                &mut source,
            )
            .unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY");
        assert!(error.retryable);
        assert!(!store.contains(&key).unwrap());
        assert_eq!(store.capacity_snapshot().external_admissions, 0);
        assert_eq!(store.capacity_snapshot().rejections, 1);
        assert_eq!(runtime.snapshot().memory.used, 0);
        assert_eq!(runtime.snapshot().external_build.rejected_builds, 1);
    }
}
