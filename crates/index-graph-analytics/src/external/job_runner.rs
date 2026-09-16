use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_graph_analytics_api::{
    AdjacencyVisitor, CentralityKind, CentralityMode, GraphAccess, GraphDirection,
    GraphNeighborBatch, GraphOrdinalRange, GraphReadBudget, GraphReadReceipt, Membership,
    PageRankConfig, ResultSink, ResultStreamDeclaration, ResultStreamKind, SeedWeight,
    SimilarityMetric, SimilarityPair,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ExternalBuildPlan, TrackedArtifactBuildWorkspace,
};
use cognivium_page_codec::PageCodecRuntime;

use super::algorithm::centrality::{CentralityTask, centrality};
use super::algorithm::pagerank::{PageRankTask, page_rank};
use super::algorithm::similarity::{SimilarityTask, similarity};
use super::algorithm::{
    CommunityHierarchyPlan, DiskAlgorithmBudget, DiskAlgorithmReceipt, DiskCommunityKind,
    compute_community_memberships, degree_centrality, weakly_connected_components,
};
use super::chunk::SpillRun;
use super::final_control::JobControl;
use super::job_budget::job_budget;
use super::result_compactor::{ResultCompactionReceipt, ResultRunCompactor};
use super::result_sink::{ResultRunEmitter, ResultStreamProducer, StagingResultKind};
use super::run::RunSpec;
use super::tenant::{
    TenantSpan, build_tenant_catalog, for_each_tenant_span, resolve_vertex_ordinals,
};
use crate::config::{AnalyticsConfig, JobConfig};
use crate::format_v2::envelope::FileSpec;
use crate::range::topology::TopologyRangeReader;
use crate::range::vertices::{VertexRangeReader, VertexReadBudget};

const MAXIMUM_SIMILARITY_BATCH_PAIRS: u32 = 65_536;

#[derive(Debug, Clone)]
#[cfg_attr(test, allow(dead_code))]
pub(crate) struct JobExecutionPlan {
    pub(crate) external: ExternalBuildPlan,
    pub(crate) result_run_spec: RunSpec,
    pub(crate) weighted_run_spec: RunSpec,
    pub(crate) weighted_file_spec: FileSpec,
    pub(crate) codecs: PageCodecRuntime,
    pub(crate) maximum_root_bytes: u32,
    pub(crate) extent_bytes: u32,
    pub(crate) deadline: Deadline,
}

#[derive(Debug)]
#[cfg_attr(test, allow(dead_code))]
pub(crate) struct JobExecution {
    pub(crate) scores: Option<SpillRun>,
    pub(crate) memberships: Option<SpillRun>,
    pub(crate) jobs: Vec<JobControl>,
    pub(crate) rows: u64,
    pub(crate) score_compaction: ResultCompactionReceipt,
    pub(crate) membership_compaction: ResultCompactionReceipt,
}

#[cfg_attr(test, allow(dead_code))]
pub(crate) fn execute_jobs(
    vertices: &VertexRangeReader,
    topology: Arc<TopologyRangeReader>,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    config: &AnalyticsConfig,
    plan: JobExecutionPlan,
) -> Result<JobExecution> {
    let targets = scoped_tenants(&config.jobs);
    let vertex_budget = vertex_budget(vertices, config.page_bytes)?;
    let (catalog, _) = build_tenant_catalog(vertices, &targets, vertex_budget)?;
    plan.deadline.check()?;
    if catalog.vertices != topology.root().vertices {
        return Err(corrupt(
            "tenant catalog vertex total differs from topology root",
        ));
    }
    let planned_rows = planned_result_rows(&config.jobs, &catalog, catalog.vertices)?;
    if planned_rows > config.max_result_rows {
        return Err(limit(
            "planned graph job results exceed max_result_rows before execution",
        ));
    }
    let graph = Arc::new(DeadlineGraph {
        inner: topology.clone(),
        deadline: plan.deadline,
    });
    let mut score_runs = ResultRunCompactor::new(
        plan.result_run_spec,
        plan.external.fan_in,
        config.max_result_rows,
        plan.external.maximum_merge_passes,
    )?;
    let mut membership_runs = ResultRunCompactor::new(
        plan.result_run_spec,
        plan.external.fan_in,
        config.max_result_rows,
        plan.external.maximum_merge_passes,
    )?;
    let mut jobs = config.jobs.iter().collect::<Vec<_>>();
    jobs.sort_unstable_by(|left, right| canonical_cmp(left.id(), right.id()));
    let mut controls = Vec::new();
    controls
        .try_reserve_exact(jobs.len())
        .map_err(|_| limit("job control directory allocation failed"))?;
    let mut total_rows = 0_u64;

    for job in jobs {
        plan.deadline.check()?;
        let mut accumulator = JobAccumulator::new(job)?;
        match job {
            JobConfig::PersonalizedPageRank { tenant, .. }
            | JobConfig::Similarity { tenant, .. } => {
                let span = catalog.require(tenant)?.clone();
                execute_span(
                    job,
                    span,
                    vertices,
                    &graph,
                    vertex_budget,
                    workspace,
                    &plan,
                    &mut score_runs,
                    &mut membership_runs,
                    &mut accumulator,
                )?;
            }
            _ => {
                let mut visit = |span| {
                    execute_span(
                        job,
                        span,
                        vertices,
                        &graph,
                        vertex_budget,
                        workspace,
                        &plan,
                        &mut score_runs,
                        &mut membership_runs,
                        &mut accumulator,
                    )
                };
                for_each_tenant_span(vertices, vertex_budget, &mut visit)?;
            }
        }
        total_rows = add(total_rows, accumulator.output_rows)?;
        if total_rows > config.max_result_rows {
            return Err(limit("graph job results exceed max_result_rows"));
        }
        controls.push(accumulator.finish()?);
    }

    if total_rows != planned_rows {
        return Err(corrupt(
            "executed graph job rows differ from the preflight total",
        ));
    }

    let scores = score_runs.finish(workspace)?;
    let memberships = membership_runs.finish(workspace)?;
    let compacted_rows = add(scores.receipt.records, memberships.receipt.records)?;
    if compacted_rows != total_rows {
        return Err(corrupt(
            "compacted result rows differ from job control totals",
        ));
    }
    Ok(JobExecution {
        scores: scores.run,
        memberships: memberships.run,
        jobs: controls,
        rows: total_rows,
        score_compaction: scores.receipt,
        membership_compaction: memberships.receipt,
    })
}

#[allow(clippy::too_many_arguments)]
fn execute_span(
    job: &JobConfig,
    span: TenantSpan,
    vertices: &VertexRangeReader,
    topology: &Arc<DeadlineGraph>,
    vertex_budget: VertexReadBudget,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &JobExecutionPlan,
    score_runs: &mut ResultRunCompactor,
    membership_runs: &mut ResultRunCompactor,
    accumulator: &mut JobAccumulator,
) -> Result<()> {
    let budget = job_budget(
        job,
        &span,
        topology.inner.as_ref(),
        plan.result_run_spec.page_payload_bytes,
        plan.external,
    )?;
    let task = resolved_task(job, &span, vertices, vertex_budget)?;
    let rows = task.rows(span.rows())?;
    let result_kind = task.result_kind();
    let metrics = match task {
        ResolvedTask::Community { kind, config } => write_community_run(
            topology,
            &span,
            job.id(),
            kind,
            config,
            rows,
            budget,
            workspace,
            plan,
            membership_runs,
        )?,
        task => write_algorithm_run(
            topology.clone(),
            span.clone(),
            job.id(),
            task,
            rows,
            budget,
            workspace,
            plan.result_run_spec,
            match result_kind {
                StagingResultKind::Scores => score_runs,
                StagingResultKind::Memberships => membership_runs,
            },
        )?,
    };
    accumulator.observe(&span, metrics)
}

#[allow(clippy::too_many_arguments)]
fn write_algorithm_run(
    graph: Arc<DeadlineGraph>,
    span: TenantSpan,
    job_id: &str,
    task: ResolvedTask,
    rows: u64,
    budget: DiskAlgorithmBudget,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    run_spec: RunSpec,
    compactor: &mut ResultRunCompactor,
) -> Result<TenantMetrics> {
    let result_kind = task.result_kind();
    let state = Arc::new(Mutex::new(None));
    let producer = AlgorithmProducer {
        graph,
        span,
        job_id: job_id.to_owned(),
        task,
        budget,
        state: state.clone(),
    };
    let mut emitter = ResultRunEmitter::new(run_spec, result_kind, 1, rows, Box::new(producer))?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("algorithm result emitter returned no summary"))?;
    if artifact.bytes != summary.file_bytes {
        return Err(contract(
            "algorithm result run differs from workspace receipt",
        ));
    }
    let metrics = take_metrics(&state)?;
    compactor.push(SpillRun { artifact, summary }, workspace)?;
    Ok(metrics)
}

#[allow(clippy::too_many_arguments)]
fn write_community_run(
    graph: &Arc<DeadlineGraph>,
    span: &TenantSpan,
    job_id: &str,
    kind: DiskCommunityKind,
    config: cognivium_graph_analytics_api::CommunityConfig,
    rows: u64,
    budget: DiskAlgorithmBudget,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &JobExecutionPlan,
    compactor: &mut ResultRunCompactor,
) -> Result<TenantMetrics> {
    let hierarchy = CommunityHierarchyPlan {
        maximum_batch_vertices: 65_536,
        algorithm: budget,
        external: plan.external,
        run_spec: plan.weighted_run_spec,
        weighted_file_spec: plan.weighted_file_spec,
        codecs: plan.codecs.clone(),
        maximum_root_bytes: plan.maximum_root_bytes,
        extent_bytes: plan.extent_bytes,
    };
    let output = compute_community_memberships(
        graph.as_ref(),
        span.range,
        kind,
        config,
        workspace,
        &hierarchy,
    )?;
    if output.receipt.algorithm.output_rows != rows || output.memberships.len() as u64 != rows {
        return Err(contract("community result rows differ from declaration"));
    }
    let mut emitter = ResultRunEmitter::new(
        plan.result_run_spec,
        StagingResultKind::Memberships,
        1,
        rows,
        Box::new(CommunityProducer {
            tenant: span.clone(),
            job_id: job_id.to_owned(),
            memberships: output.memberships,
        }),
    )?;
    let artifact = workspace.write_scratch(&mut emitter)?;
    let summary = emitter
        .summary()
        .cloned()
        .ok_or_else(|| contract("community result emitter returned no summary"))?;
    compactor.push(SpillRun { artifact, summary }, workspace)?;
    Ok(TenantMetrics {
        graph: output.receipt.algorithm.graph,
        output_rows: output.receipt.algorithm.output_rows,
        scratch_peak_bytes: output.receipt.algorithm.scratch_peak_bytes,
        iterations: output.receipt.local_passes,
        levels: output.receipt.levels,
        initial_runs: output.receipt.initial_runs,
        merge_passes: output.receipt.merge_passes,
    })
}

#[derive(Debug)]
struct DeadlineGraph {
    inner: Arc<TopologyRangeReader>,
    deadline: Deadline,
}

impl GraphAccess for DeadlineGraph {
    fn vertex_count(&self) -> u64 {
        self.inner.vertex_count()
    }

    fn edge_count(&self) -> u64 {
        self.inner.edge_count()
    }

    fn scan(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt> {
        self.deadline.check()?;
        let receipt = self.inner.scan(direction, range, budget, visitor)?;
        self.deadline.check()?;
        Ok(receipt)
    }

    fn neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinal: u32,
        budget: GraphReadBudget,
    ) -> Result<GraphNeighborBatch> {
        self.deadline.check()?;
        let batch = self.inner.neighbors(direction, range, ordinal, budget)?;
        self.deadline.check()?;
        Ok(batch)
    }

    fn scan_neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt> {
        self.deadline.check()?;
        let receipt = self
            .inner
            .scan_neighbors(direction, range, ordinals, budget, visitor)?;
        self.deadline.check()?;
        Ok(receipt)
    }
}

#[derive(Debug)]
struct CommunityProducer {
    tenant: TenantSpan,
    job_id: String,
    memberships: Vec<u32>,
}

impl ResultStreamProducer for CommunityProducer {
    fn produce(&mut self, sink: &mut dyn ResultSink) -> Result<()> {
        let declaration = ResultStreamDeclaration {
            job_id: self.job_id.clone(),
            tenant: self.tenant.tenant.clone(),
            kind: ResultStreamKind::Membership,
            tenant_range: self.tenant.range,
            expected_rows: self.memberships.len() as u64,
        };
        sink.begin_stream(&declaration)?;
        for (offset, community) in self.memberships.drain(..).enumerate() {
            let ordinal = self
                .tenant
                .range
                .first
                .checked_add(
                    u32::try_from(offset)
                        .map_err(|_| limit("community output ordinal exceeds u32"))?,
                )
                .ok_or_else(|| limit("community output ordinal overflows"))?;
            sink.emit_membership(
                &self.job_id,
                &self.tenant.tenant,
                Membership { ordinal, community },
            )?;
        }
        sink.end_stream()
    }
}

#[derive(Debug)]
struct AlgorithmProducer {
    graph: Arc<DeadlineGraph>,
    span: TenantSpan,
    job_id: String,
    task: ResolvedTask,
    budget: DiskAlgorithmBudget,
    state: Arc<Mutex<Option<TenantMetrics>>>,
}

impl ResultStreamProducer for AlgorithmProducer {
    fn produce(&mut self, sink: &mut dyn ResultSink) -> Result<()> {
        let metrics = match &self.task {
            ResolvedTask::PageRank { config, seeds } => {
                let receipt = page_rank(
                    self.graph.as_ref(),
                    PageRankTask {
                        tenant: &self.span.tenant,
                        range: self.span.range,
                        job_id: &self.job_id,
                        config: *config,
                        seeds: seeds.as_deref(),
                    },
                    sink,
                    self.budget,
                )?;
                TenantMetrics::algorithm(receipt.work, u64::from(receipt.iterations))
            }
            ResolvedTask::WeaklyConnectedComponents => TenantMetrics::algorithm(
                weakly_connected_components(
                    self.graph.as_ref(),
                    &self.span.tenant,
                    self.span.range,
                    &self.job_id,
                    sink,
                    self.budget,
                )?,
                1,
            ),
            ResolvedTask::Degree { kind } => TenantMetrics::algorithm(
                degree_centrality(
                    self.graph.as_ref(),
                    &self.span.tenant,
                    self.span.range,
                    &self.job_id,
                    *kind,
                    sink,
                    self.budget,
                )?,
                1,
            ),
            ResolvedTask::Centrality { kind, mode } => {
                let receipt = centrality(
                    self.graph.as_ref(),
                    CentralityTask {
                        tenant: &self.span.tenant,
                        range: self.span.range,
                        job_id: &self.job_id,
                        kind: *kind,
                        mode: *mode,
                    },
                    sink,
                    self.budget,
                )?;
                TenantMetrics::algorithm(receipt.work, u64::from(receipt.sources))
            }
            ResolvedTask::Similarity { metric, pairs } => TenantMetrics::algorithm(
                similarity(
                    self.graph.as_ref(),
                    SimilarityTask {
                        tenant: &self.span.tenant,
                        range: self.span.range,
                        job_id: &self.job_id,
                        metric: *metric,
                        pairs,
                        maximum_batch_pairs: MAXIMUM_SIMILARITY_BATCH_PAIRS,
                    },
                    sink,
                    self.budget,
                )?,
                1,
            ),
            ResolvedTask::Community { .. } => {
                return Err(contract("community task entered workspace emitter"));
            }
        };
        let mut state = self
            .state
            .lock()
            .map_err(|_| contract("algorithm result state lock is poisoned"))?;
        if state.replace(metrics).is_some() {
            return Err(contract("algorithm result state was written twice"));
        }
        Ok(())
    }
}

#[derive(Debug)]
enum ResolvedTask {
    PageRank {
        config: PageRankConfig,
        seeds: Option<Vec<SeedWeight>>,
    },
    WeaklyConnectedComponents,
    Community {
        kind: DiskCommunityKind,
        config: cognivium_graph_analytics_api::CommunityConfig,
    },
    Degree {
        kind: CentralityKind,
    },
    Centrality {
        kind: CentralityKind,
        mode: CentralityMode,
    },
    Similarity {
        metric: SimilarityMetric,
        pairs: Vec<SimilarityPair>,
    },
}

impl ResolvedTask {
    fn result_kind(&self) -> StagingResultKind {
        match self {
            Self::WeaklyConnectedComponents | Self::Community { .. } => {
                StagingResultKind::Memberships
            }
            _ => StagingResultKind::Scores,
        }
    }

    fn rows(&self, tenant_rows: u64) -> Result<u64> {
        match self {
            Self::Similarity { pairs, .. } => {
                u64::try_from(pairs.len()).map_err(|_| limit("similarity result rows exceed u64"))
            }
            _ => Ok(tenant_rows),
        }
    }
}

fn resolved_task(
    job: &JobConfig,
    span: &TenantSpan,
    vertices: &VertexRangeReader,
    budget: VertexReadBudget,
) -> Result<ResolvedTask> {
    match job {
        JobConfig::PageRank { config, .. } => Ok(ResolvedTask::PageRank {
            config: *config,
            seeds: None,
        }),
        JobConfig::PersonalizedPageRank { config, seeds, .. } => {
            let names = seeds
                .iter()
                .map(|seed| seed.vertex.clone())
                .collect::<BTreeSet<_>>();
            let (ordinals, _) = resolve_vertex_ordinals(vertices, span, &names, budget)?;
            let seeds = seeds
                .iter()
                .map(|seed| {
                    Ok(SeedWeight {
                        ordinal: *ordinals.get(&seed.vertex).ok_or_else(|| {
                            contract("resolved PPR seed disappeared from ordinal map")
                        })?,
                        weight: seed.weight,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(ResolvedTask::PageRank {
                config: *config,
                seeds: Some(seeds),
            })
        }
        JobConfig::WeaklyConnectedComponents { .. } => Ok(ResolvedTask::WeaklyConnectedComponents),
        JobConfig::Louvain { config, .. } => Ok(ResolvedTask::Community {
            kind: DiskCommunityKind::Louvain,
            config: *config,
        }),
        JobConfig::Leiden { config, .. } => Ok(ResolvedTask::Community {
            kind: DiskCommunityKind::Leiden,
            config: *config,
        }),
        JobConfig::Centrality { kind, .. }
            if matches!(
                kind,
                CentralityKind::InDegree | CentralityKind::OutDegree | CentralityKind::TotalDegree
            ) =>
        {
            Ok(ResolvedTask::Degree { kind: *kind })
        }
        JobConfig::Centrality { kind, mode, .. } => Ok(ResolvedTask::Centrality {
            kind: *kind,
            mode: *mode,
        }),
        JobConfig::Similarity { metric, pairs, .. } => {
            let names = pairs
                .iter()
                .flat_map(|pair| [pair.left.clone(), pair.right.clone()])
                .collect::<BTreeSet<_>>();
            let (ordinals, _) = resolve_vertex_ordinals(vertices, span, &names, budget)?;
            let pairs = pairs
                .iter()
                .map(|pair| {
                    Ok(SimilarityPair {
                        left: *ordinals
                            .get(&pair.left)
                            .ok_or_else(|| contract("resolved similarity endpoint disappeared"))?,
                        right: *ordinals
                            .get(&pair.right)
                            .ok_or_else(|| contract("resolved similarity endpoint disappeared"))?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(ResolvedTask::Similarity {
                metric: *metric,
                pairs,
            })
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct TenantMetrics {
    graph: GraphReadReceipt,
    output_rows: u64,
    scratch_peak_bytes: u64,
    iterations: u64,
    levels: u32,
    initial_runs: u64,
    merge_passes: u64,
}

impl TenantMetrics {
    fn algorithm(receipt: DiskAlgorithmReceipt, iterations: u64) -> Self {
        Self {
            graph: receipt.graph,
            output_rows: receipt.output_rows,
            scratch_peak_bytes: receipt.scratch_peak_bytes,
            iterations,
            ..Self::default()
        }
    }
}

#[derive(Debug)]
struct JobAccumulator {
    job_id: String,
    algorithm: String,
    config_digest: Digest,
    output_file: String,
    approximate: bool,
    output_rows: u64,
    iterations: u64,
    processed_vertices: u64,
    graph: GraphReadReceipt,
    scratch_peak_bytes: u64,
    levels: u32,
    initial_runs: u64,
    merge_passes: u64,
}

impl JobAccumulator {
    fn new(job: &JobConfig) -> Result<Self> {
        let bytes = serde_json::to_vec(job)
            .map_err(|error| StableError::new("GRAPH_ANALYTICS_FORMAT", error.to_string()))?;
        let membership = matches!(
            job,
            JobConfig::WeaklyConnectedComponents { .. }
                | JobConfig::Louvain { .. }
                | JobConfig::Leiden { .. }
        );
        Ok(Self {
            job_id: job.id().to_owned(),
            algorithm: crate::model::algorithm(job).id.as_str().to_owned(),
            config_digest: Digest::blake3(&bytes),
            output_file: if membership {
                "memberships.bin"
            } else {
                "scores.bin"
            }
            .to_owned(),
            approximate: matches!(
                job,
                JobConfig::Centrality {
                    mode: CentralityMode::Sampled { .. },
                    ..
                }
            ),
            output_rows: 0,
            iterations: 0,
            processed_vertices: 0,
            graph: GraphReadReceipt::default(),
            scratch_peak_bytes: 0,
            levels: 0,
            initial_runs: 0,
            merge_passes: 0,
        })
    }

    fn observe(&mut self, span: &TenantSpan, metrics: TenantMetrics) -> Result<()> {
        self.output_rows = add(self.output_rows, metrics.output_rows)?;
        self.iterations = add(self.iterations, metrics.iterations)?;
        self.processed_vertices = add(self.processed_vertices, span.rows())?;
        self.graph = self.graph.checked_add(metrics.graph)?;
        self.scratch_peak_bytes = self.scratch_peak_bytes.max(metrics.scratch_peak_bytes);
        self.levels = self
            .levels
            .checked_add(metrics.levels)
            .ok_or_else(|| limit("job community level count overflows"))?;
        self.initial_runs = add(self.initial_runs, metrics.initial_runs)?;
        self.initial_runs = add(self.initial_runs, 1)?;
        self.merge_passes = add(self.merge_passes, metrics.merge_passes)?;
        Ok(())
    }

    fn finish(self) -> Result<JobControl> {
        Ok(JobControl {
            job_id: self.job_id,
            algorithm: self.algorithm,
            config_digest: self.config_digest,
            output_file: self.output_file,
            output_rows: self.output_rows,
            iterations: self.iterations,
            converged: true,
            approximate: self.approximate,
            processed_vertices: self.processed_vertices,
            processed_edges: self.graph.matched_edges,
            graph_io_units: self.graph.checked_io_units,
            graph_decoded_bytes: self.graph.decoded_bytes,
            graph_decoded_edges: self.graph.decoded_edges,
            scratch_peak_bytes: self.scratch_peak_bytes,
            levels: self.levels,
            initial_runs: self.initial_runs,
            merge_passes: self.merge_passes,
        })
    }
}

fn take_metrics(state: &Arc<Mutex<Option<TenantMetrics>>>) -> Result<TenantMetrics> {
    state
        .lock()
        .map_err(|_| contract("algorithm result state lock is poisoned"))?
        .take()
        .ok_or_else(|| contract("algorithm result producer returned no receipt"))
}

fn scoped_tenants(jobs: &[JobConfig]) -> BTreeSet<String> {
    jobs.iter()
        .filter_map(|job| match job {
            JobConfig::PersonalizedPageRank { tenant, .. }
            | JobConfig::Similarity { tenant, .. } => Some(tenant.clone()),
            _ => None,
        })
        .collect()
}

fn planned_result_rows(
    jobs: &[JobConfig],
    catalog: &super::tenant::TenantCatalog,
    vertices: u64,
) -> Result<u64> {
    jobs.iter().try_fold(0_u64, |total, job| {
        let rows = match job {
            JobConfig::PersonalizedPageRank { tenant, .. } => catalog.require(tenant)?.rows(),
            JobConfig::Similarity { tenant, pairs, .. } => {
                catalog.require(tenant)?;
                u64::try_from(pairs.len())
                    .map_err(|_| limit("similarity result rows exceed u64"))?
            }
            _ => vertices,
        };
        add(total, rows)
    })
}

fn vertex_budget(vertices: &VertexRangeReader, page_bytes: u32) -> Result<VertexReadBudget> {
    let pages = (vertices.root().routes.len() as u64).max(1);
    Ok(VertexReadBudget {
        maximum_pages: pages,
        maximum_decoded_bytes: mul(pages, u64::from(page_bytes))?.max(1),
        maximum_records: vertices.root().vertices.max(1),
    })
}

fn canonical_cmp(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph job execution total overflows"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph job execution budget overflows"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_JOB_EXECUTION_CONTRACT", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_JOB_EXECUTION_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_graph_analytics_api::GraphOrdinalRange;
    use cognivium_types::TenantId;

    use super::*;
    use crate::external::record::RecordKind;
    use crate::external::result_sink::StagingResultSink;

    #[test]
    fn community_rows_stream_without_expanded_record_ownership() {
        let tenant = TenantSpan {
            tenant: TenantId::parse("tenant-a").unwrap(),
            range: GraphOrdinalRange::new(10, 12).unwrap(),
        };
        let mut producer = CommunityProducer {
            tenant,
            job_id: "community".into(),
            memberships: vec![10, 10, 12],
        };
        let mut records = Vec::new();
        let mut append = |record| {
            records.push(record);
            Ok(())
        };
        let mut sink =
            StagingResultSink::new(StagingResultKind::Memberships, 3, &mut append).unwrap();
        producer.produce(&mut sink).unwrap();
        assert_eq!(sink.finish().unwrap().memberships, 3);
        drop(sink);
        assert!(producer.memberships.is_empty());
        assert_eq!(records.len(), 3);
        assert!(
            records
                .iter()
                .all(|record| record.kind() == RecordKind::MembershipResult)
        );
    }

    #[test]
    fn job_controls_and_target_catalogs_are_canonical() {
        let jobs = vec![
            JobConfig::Similarity {
                job_id: "zz".into(),
                tenant: "tenant-z".into(),
                metric: SimilarityMetric::Jaccard,
                pairs: vec![],
            },
            JobConfig::PersonalizedPageRank {
                job_id: "a".into(),
                tenant: "tenant-a".into(),
                config: PageRankConfig::default(),
                seeds: vec![],
            },
        ];
        assert_eq!(
            scoped_tenants(&jobs),
            BTreeSet::from(["tenant-a".to_owned(), "tenant-z".to_owned()])
        );
        let mut sorted = jobs.iter().collect::<Vec<_>>();
        sorted.sort_unstable_by(|left, right| canonical_cmp(left.id(), right.id()));
        assert_eq!(sorted[0].id(), "a");

        let mut accumulator = JobAccumulator::new(sorted[0]).unwrap();
        let span = TenantSpan {
            tenant: TenantId::parse("tenant-a").unwrap(),
            range: GraphOrdinalRange::new(4, 5).unwrap(),
        };
        accumulator
            .observe(
                &span,
                TenantMetrics {
                    output_rows: 2,
                    iterations: 7,
                    scratch_peak_bytes: 64,
                    ..TenantMetrics::default()
                },
            )
            .unwrap();
        let control = accumulator.finish().unwrap();
        assert_eq!(control.job_id, "a");
        assert_eq!(control.output_rows, 2);
        assert_eq!(control.processed_vertices, 2);
        assert_eq!(control.initial_runs, 1);
    }
}
