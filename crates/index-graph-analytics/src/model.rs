use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Digest, ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{
    AlgorithmDescriptor, AnalyticsOutput, AnalyticsRequest, CentralityMode, ExecutionMetadata,
    GraphAnalyticsKernel, GraphProjection, GraphVertex, KernelExecution,
    PersonalizedPageRankRequest, SeedWeight, SimilarityPair, SimilarityRequest,
};
use cognivium_index_api::{DeltaOperation, GraphEdgeDelta, IndexDelta};
use cognivium_types::{CommitSeq, Generation, ProviderId, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::config::{AnalyticsConfig, JobConfig};

#[derive(Debug, Clone)]
pub(crate) struct EdgeDocument {
    pub tenant: String,
    pub source: String,
    pub destination: Option<String>,
    pub relationship_type: String,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct StoredTopology {
    pub outgoing_offsets: Vec<u64>,
    pub outgoing_neighbors: Vec<u32>,
    pub incoming_offsets: Vec<u64>,
    pub incoming_neighbors: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct StoredJob {
    pub job_id: String,
    pub metadata: ExecutionMetadata,
    pub output: AnalyticsOutput,
    #[serde(default)]
    pub similarity_pairs: Vec<SimilarityPair>,
}

pub(crate) fn prepare(delta: &IndexDelta) -> Result<Option<EdgeDocument>> {
    match delta.operation {
        DeltaOperation::Delete | DeltaOperation::Noop => Ok(None),
        DeltaOperation::Upsert => {
            let graph = delta.graph.as_ref().ok_or_else(|| {
                StableError::new(
                    "INVALID_GRAPH_ANALYTICS_DELTA",
                    "graph analytics upsert requires typed edge data",
                )
            })?;
            validate_graph_delta(graph)?;
            Ok(Some(EdgeDocument {
                tenant: delta.tenant.as_str().to_owned(),
                source: graph.source.as_str().to_owned(),
                destination: graph
                    .destination
                    .as_ref()
                    .map(|value| value.as_str().to_owned()),
                relationship_type: graph.relationship_type.clone(),
                valid_from: graph.valid_from,
                valid_to: graph.valid_to,
            }))
        }
    }
}

fn validate_graph_delta(graph: &GraphEdgeDelta) -> Result<()> {
    if graph.relationship_type.is_empty()
        || graph.relationship_type.len() > 4_096
        || graph.valid_to.is_some_and(|end| end <= graph.valid_from)
    {
        Err(StableError::new(
            "INVALID_GRAPH_ANALYTICS_DELTA",
            "edge relationship or valid interval is invalid",
        ))
    } else {
        Ok(())
    }
}

pub(crate) fn build_projection(
    documents: &BTreeMap<(String, String), EdgeDocument>,
    config: &AnalyticsConfig,
) -> Result<GraphProjection> {
    let eligible = documents
        .values()
        .filter(|document| {
            document.valid_from <= config.valid_at
                && document.valid_to.is_none_or(|end| config.valid_at < end)
                && (config.relationship_types.is_empty()
                    || config
                        .relationship_types
                        .contains(&document.relationship_type))
        })
        .collect::<Vec<_>>();
    if eligible.len() as u64 > config.max_edges {
        return Err(limit("eligible edge count exceeds max_edges"));
    }
    let vertices = eligible
        .iter()
        .flat_map(|document| {
            let source = GraphVertex {
                tenant: TenantId::parse(&document.tenant)
                    .expect("ingested tenant was already validated"),
                id: ResourceId::parse(&document.source)
                    .expect("ingested graph source was already validated"),
            };
            let destination = document
                .destination
                .as_ref()
                .map(|destination| GraphVertex {
                    tenant: TenantId::parse(&document.tenant)
                        .expect("ingested tenant was already validated"),
                    id: ResourceId::parse(destination)
                        .expect("ingested graph destination was already validated"),
                });
            std::iter::once(source).chain(destination)
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if vertices.len() as u64 > config.max_vertices {
        return Err(limit("vertex count exceeds max_vertices"));
    }
    let lookup = vertices
        .iter()
        .enumerate()
        .map(|(ordinal, vertex)| {
            Ok((
                vertex.clone(),
                u32::try_from(ordinal).map_err(|_| limit("vertex ordinal exceeds u32"))?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let mut outgoing = vec![Vec::new(); vertices.len()];
    let mut incoming = vec![Vec::new(); vertices.len()];
    for document in eligible {
        let Some(destination) = &document.destination else {
            continue;
        };
        let source = lookup[&GraphVertex {
            tenant: TenantId::parse(&document.tenant)?,
            id: ResourceId::parse(&document.source)?,
        }];
        let destination = lookup[&GraphVertex {
            tenant: TenantId::parse(&document.tenant)?,
            id: ResourceId::parse(destination)?,
        }];
        outgoing[source as usize].push(destination);
        incoming[destination as usize].push(source);
    }
    for values in outgoing.iter_mut().chain(&mut incoming) {
        values.sort_unstable();
    }
    let (outgoing_offsets, outgoing_neighbors) = flatten(outgoing)?;
    let (incoming_offsets, incoming_neighbors) = flatten(incoming)?;
    let projection = GraphProjection {
        vertices,
        outgoing_offsets,
        outgoing_neighbors,
        incoming_offsets,
        incoming_neighbors,
    };
    projection.verify()?;
    Ok(projection)
}

pub(crate) fn run_jobs(
    projection: &GraphProjection,
    config: &AnalyticsConfig,
    kernel: &dyn GraphAnalyticsKernel,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<Vec<StoredJob>> {
    let tenant_graphs = tenant_graphs(projection)?;
    let mut jobs = Vec::with_capacity(config.jobs.len());
    let mut result_rows = 0_u64;
    for job in &config.jobs {
        budget.check_deadline()?;
        let stored = if let Some(tenant) = scoped_tenant(job) {
            let graph = tenant_graphs
                .iter()
                .find(|graph| graph.tenant.as_str() == tenant)
                .ok_or_else(|| invalid_job("job tenant has no visible graph vertices"))?;
            run_scoped_job(graph, job, config, kernel, snapshot, budget)?
        } else {
            run_global_job(&tenant_graphs, job, config, kernel, snapshot, budget)?
        };
        result_rows = result_rows
            .checked_add(output_len(&stored.output)?)
            .ok_or_else(|| limit("result row count overflow"))?;
        if result_rows > config.max_result_rows {
            return Err(limit("analytics results exceed max_result_rows"));
        }
        jobs.push(stored);
    }
    Ok(jobs)
}

pub(crate) fn validation_request(job: &JobConfig) -> AnalyticsRequest {
    match job {
        JobConfig::PageRank { config, .. } => AnalyticsRequest::PageRank(*config),
        JobConfig::PersonalizedPageRank { config, seeds, .. } => {
            AnalyticsRequest::PersonalizedPageRank(PersonalizedPageRankRequest {
                config: *config,
                seeds: seeds
                    .iter()
                    .map(|seed| SeedWeight {
                        ordinal: 0,
                        weight: seed.weight,
                    })
                    .collect(),
            })
        }
        JobConfig::WeaklyConnectedComponents { .. } => AnalyticsRequest::WeaklyConnectedComponents,
        JobConfig::Louvain { config, .. } => AnalyticsRequest::Louvain(*config),
        JobConfig::Leiden { config, .. } => AnalyticsRequest::Leiden(*config),
        JobConfig::Centrality { kind, mode, .. } => AnalyticsRequest::Centrality {
            kind: *kind,
            mode: *mode,
        },
        JobConfig::Similarity { metric, pairs, .. } => {
            AnalyticsRequest::Similarity(SimilarityRequest {
                metric: *metric,
                pairs: pairs
                    .iter()
                    .map(|_| SimilarityPair { left: 0, right: 0 })
                    .collect(),
            })
        }
    }
}

#[derive(Debug)]
struct TenantGraph {
    tenant: TenantId,
    global_start: u32,
    graph: GraphProjection,
}

fn tenant_graphs(projection: &GraphProjection) -> Result<Vec<TenantGraph>> {
    let mut output = Vec::new();
    let mut start = 0;
    while start < projection.vertices.len() {
        let tenant = projection.vertices[start].tenant.clone();
        let mut end = start + 1;
        while end < projection.vertices.len() && projection.vertices[end].tenant == tenant {
            end += 1;
        }
        let start_u32 = u32::try_from(start).map_err(|_| limit("tenant start exceeds u32"))?;
        let vertices = projection.vertices[start..end].to_vec();
        let mut outgoing = Vec::with_capacity(vertices.len());
        let mut incoming = Vec::with_capacity(vertices.len());
        for global in start..end {
            outgoing.push(
                projection
                    .outgoing(u32::try_from(global).map_err(|_| limit("ordinal overflow"))?)?
                    .iter()
                    .map(|value| {
                        value
                            .checked_sub(start_u32)
                            .ok_or_else(|| invalid_job("cross-tenant outgoing edge"))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            incoming.push(
                projection
                    .incoming(u32::try_from(global).map_err(|_| limit("ordinal overflow"))?)?
                    .iter()
                    .map(|value| {
                        value
                            .checked_sub(start_u32)
                            .ok_or_else(|| invalid_job("cross-tenant incoming edge"))
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
        }
        let (outgoing_offsets, outgoing_neighbors) = flatten(outgoing)?;
        let (incoming_offsets, incoming_neighbors) = flatten(incoming)?;
        let graph = GraphProjection {
            vertices,
            outgoing_offsets,
            outgoing_neighbors,
            incoming_offsets,
            incoming_neighbors,
        };
        graph.verify()?;
        output.push(TenantGraph {
            tenant,
            global_start: start_u32,
            graph,
        });
        start = end;
    }
    Ok(output)
}

fn run_global_job(
    graphs: &[TenantGraph],
    job: &JobConfig,
    config: &AnalyticsConfig,
    kernel: &dyn GraphAnalyticsKernel,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<StoredJob> {
    let mut combined: Option<AnalyticsOutput> = None;
    let mut iterations = 0;
    let mut approximate = false;
    let mut processed_vertices = 0_u64;
    let mut processed_edges = 0_u64;
    for graph in graphs {
        let request = request_for(job, graph)?;
        let execution = kernel.execute(&graph.graph, &request, budget)?;
        iterations = iterations.max(execution.iterations);
        approximate |= execution.approximate;
        processed_vertices = processed_vertices.saturating_add(execution.processed_vertices);
        processed_edges = processed_edges.saturating_add(execution.processed_edges);
        append_output(&mut combined, execution.output, graph.global_start)?;
    }
    let output = combined.unwrap_or_else(|| empty_output(job));
    stored_job(
        job,
        config,
        snapshot,
        output,
        Vec::new(),
        KernelExecution {
            output: empty_output(job),
            iterations,
            converged: true,
            approximate,
            processed_vertices,
            processed_edges,
        },
    )
}

fn run_scoped_job(
    graph: &TenantGraph,
    job: &JobConfig,
    config: &AnalyticsConfig,
    kernel: &dyn GraphAnalyticsKernel,
    snapshot: CommitSeq,
    budget: &mut ResourceBudget,
) -> Result<StoredJob> {
    let request = request_for(job, graph)?;
    let execution = kernel.execute(&graph.graph, &request, budget)?;
    let pairs = match &request {
        AnalyticsRequest::Similarity(value) => value
            .pairs
            .iter()
            .map(|pair| {
                Ok(SimilarityPair {
                    left: pair
                        .left
                        .checked_add(graph.global_start)
                        .ok_or_else(|| limit("similarity ordinal overflow"))?,
                    right: pair
                        .right
                        .checked_add(graph.global_start)
                        .ok_or_else(|| limit("similarity ordinal overflow"))?,
                })
            })
            .collect::<Result<Vec<_>>>()?,
        _ => Vec::new(),
    };
    let mut output = execution.output.clone();
    shift_output(&mut output, graph.global_start)?;
    stored_job(job, config, snapshot, output, pairs, execution)
}

fn stored_job(
    job: &JobConfig,
    config: &AnalyticsConfig,
    snapshot: CommitSeq,
    output: AnalyticsOutput,
    similarity_pairs: Vec<SimilarityPair>,
    execution: KernelExecution,
) -> Result<StoredJob> {
    let config_bytes = serde_json::to_vec(job)
        .map_err(|error| StableError::new("GRAPH_ANALYTICS_FORMAT", error.to_string()))?;
    Ok(StoredJob {
        job_id: job.id().to_owned(),
        metadata: ExecutionMetadata {
            algorithm: algorithm(job),
            source_snapshot: snapshot,
            source_generation: Generation(config.source_generation),
            config_digest: Digest::blake3(&config_bytes),
            seed: job_seed(job),
            iterations: execution.iterations,
            converged: execution.converged,
            approximate: execution.approximate,
            processed_vertices: execution.processed_vertices,
            processed_edges: execution.processed_edges,
        },
        output,
        similarity_pairs,
    })
}

fn request_for(job: &JobConfig, graph: &TenantGraph) -> Result<AnalyticsRequest> {
    match job {
        JobConfig::PageRank { config, .. } => Ok(AnalyticsRequest::PageRank(*config)),
        JobConfig::PersonalizedPageRank { config, seeds, .. } => {
            let seeds = seeds
                .iter()
                .map(|seed| {
                    Ok(SeedWeight {
                        ordinal: find_vertex(&graph.graph, &seed.vertex)?,
                        weight: seed.weight,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(AnalyticsRequest::PersonalizedPageRank(
                PersonalizedPageRankRequest {
                    config: *config,
                    seeds,
                },
            ))
        }
        JobConfig::WeaklyConnectedComponents { .. } => {
            Ok(AnalyticsRequest::WeaklyConnectedComponents)
        }
        JobConfig::Louvain { config, .. } => Ok(AnalyticsRequest::Louvain(*config)),
        JobConfig::Leiden { config, .. } => Ok(AnalyticsRequest::Leiden(*config)),
        JobConfig::Centrality { kind, mode, .. } => Ok(AnalyticsRequest::Centrality {
            kind: *kind,
            mode: *mode,
        }),
        JobConfig::Similarity { metric, pairs, .. } => {
            let pairs = pairs
                .iter()
                .map(|pair| {
                    Ok(SimilarityPair {
                        left: find_vertex(&graph.graph, &pair.left)?,
                        right: find_vertex(&graph.graph, &pair.right)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(AnalyticsRequest::Similarity(SimilarityRequest {
                metric: *metric,
                pairs,
            }))
        }
    }
}

fn find_vertex(graph: &GraphProjection, id: &str) -> Result<u32> {
    graph
        .vertices
        .binary_search_by(|vertex| vertex.id.as_str().cmp(id))
        .map_err(|_| invalid_job("configured vertex is absent from the filtered graph"))
        .and_then(|index| u32::try_from(index).map_err(|_| limit("vertex ordinal overflow")))
}

fn append_output(
    combined: &mut Option<AnalyticsOutput>,
    mut output: AnalyticsOutput,
    offset: u32,
) -> Result<()> {
    shift_output(&mut output, offset)?;
    match (combined, output) {
        (slot @ None, value) => *slot = Some(value),
        (Some(AnalyticsOutput::Scores(left)), AnalyticsOutput::Scores(mut right)) => {
            left.append(&mut right);
        }
        (Some(AnalyticsOutput::Memberships(left)), AnalyticsOutput::Memberships(mut right)) => {
            left.append(&mut right)
        }
        (Some(AnalyticsOutput::Similarities(left)), AnalyticsOutput::Similarities(mut right)) => {
            left.append(&mut right)
        }
        _ => return Err(invalid_job("job output types disagree across tenants")),
    }
    Ok(())
}

fn shift_output(output: &mut AnalyticsOutput, offset: u32) -> Result<()> {
    match output {
        AnalyticsOutput::Scores(values) => {
            for value in values {
                value.ordinal = value
                    .ordinal
                    .checked_add(offset)
                    .ok_or_else(|| limit("score ordinal overflow"))?;
            }
        }
        AnalyticsOutput::Memberships(values) => {
            for value in values {
                value.ordinal = value
                    .ordinal
                    .checked_add(offset)
                    .ok_or_else(|| limit("membership ordinal overflow"))?;
                value.community = value
                    .community
                    .checked_add(offset)
                    .ok_or_else(|| limit("community ordinal overflow"))?;
            }
        }
        AnalyticsOutput::Similarities(_) => {}
    }
    Ok(())
}

fn empty_output(job: &JobConfig) -> AnalyticsOutput {
    match job {
        JobConfig::WeaklyConnectedComponents { .. }
        | JobConfig::Louvain { .. }
        | JobConfig::Leiden { .. } => AnalyticsOutput::Memberships(Vec::new()),
        JobConfig::Similarity { .. } => AnalyticsOutput::Similarities(Vec::new()),
        _ => AnalyticsOutput::Scores(Vec::new()),
    }
}

fn scoped_tenant(job: &JobConfig) -> Option<&str> {
    match job {
        JobConfig::PersonalizedPageRank { tenant, .. } | JobConfig::Similarity { tenant, .. } => {
            Some(tenant)
        }
        _ => None,
    }
}

pub(crate) fn algorithm(job: &JobConfig) -> AlgorithmDescriptor {
    let id = match job {
        JobConfig::PageRank { .. } => "builtin.graph.pagerank",
        JobConfig::PersonalizedPageRank { .. } => "builtin.graph.ppr",
        JobConfig::WeaklyConnectedComponents { .. } => "builtin.graph.wcc",
        JobConfig::Louvain { .. } => "builtin.graph.louvain",
        JobConfig::Leiden { .. } => "builtin.graph.leiden",
        JobConfig::Centrality { .. } => "builtin.graph.centrality",
        JobConfig::Similarity { .. } => "builtin.graph.similarity",
    };
    AlgorithmDescriptor {
        id: ProviderId::parse(id).expect("built-in graph algorithm ID is valid"),
        major: 1,
        minor: 0,
    }
}

pub(crate) fn job_seed(job: &JobConfig) -> Option<u64> {
    match job {
        JobConfig::Louvain { config, .. } | JobConfig::Leiden { config, .. } => Some(config.seed),
        JobConfig::Centrality {
            mode: CentralityMode::Sampled { seed, .. },
            ..
        } => Some(*seed),
        _ => None,
    }
}

fn flatten(values: Vec<Vec<u32>>) -> Result<(Vec<u64>, Vec<u32>)> {
    let mut offsets = Vec::with_capacity(values.len().saturating_add(1));
    let mut neighbors = Vec::new();
    offsets.push(0);
    for mut value in values {
        neighbors.append(&mut value);
        offsets
            .push(u64::try_from(neighbors.len()).map_err(|_| limit("adjacency count overflow"))?);
    }
    Ok((offsets, neighbors))
}

fn output_len(output: &AnalyticsOutput) -> Result<u64> {
    let length = match output {
        AnalyticsOutput::Scores(values) => values.len(),
        AnalyticsOutput::Memberships(values) => values.len(),
        AnalyticsOutput::Similarities(values) => values.len(),
    };
    u64::try_from(length).map_err(|_| limit("result row count overflow"))
}

pub(crate) fn split_results(jobs: &[StoredJob]) -> (Vec<StoredJob>, Vec<StoredJob>) {
    jobs.iter()
        .cloned()
        .partition(|job| !matches!(job.output, AnalyticsOutput::Memberships(_)))
}

pub(crate) fn topology(projection: &GraphProjection) -> StoredTopology {
    StoredTopology {
        outgoing_offsets: projection.outgoing_offsets.clone(),
        outgoing_neighbors: projection.outgoing_neighbors.clone(),
        incoming_offsets: projection.incoming_offsets.clone(),
        incoming_neighbors: projection.incoming_neighbors.clone(),
    }
}

pub(crate) fn projection(vertices: Vec<GraphVertex>, topology: StoredTopology) -> GraphProjection {
    GraphProjection {
        vertices,
        outgoing_offsets: topology.outgoing_offsets,
        outgoing_neighbors: topology.outgoing_neighbors,
        incoming_offsets: topology.incoming_offsets,
        incoming_neighbors: topology.incoming_neighbors,
    }
}

fn invalid_job(message: &str) -> StableError {
    StableError::new("INVALID_GRAPH_ANALYTICS_JOB", message)
}

fn limit(message: &str) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}
