#![forbid(unsafe_code)]

mod centrality;
mod community;
mod components;
mod pagerank;
mod similarity;
mod util;

use cognivium_common::{ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{
    AlgorithmDescriptor, AnalyticsOutput, AnalyticsRequest, CentralityKind, CentralityMode,
    GraphAnalyticsKernel, GraphProjection, KernelExecution,
};
use cognivium_types::ProviderId;

#[derive(Debug, Default)]
pub struct NativeGraphAnalytics;

impl NativeGraphAnalytics {
    pub fn new() -> Self {
        Self
    }
}

impl GraphAnalyticsKernel for NativeGraphAnalytics {
    fn kernel_id(&self) -> ProviderId {
        ProviderId::parse("builtin.graph.analytics.native")
            .expect("built-in graph analytics kernel ID is valid")
    }

    fn algorithms(&self) -> Vec<AlgorithmDescriptor> {
        [
            "builtin.graph.pagerank",
            "builtin.graph.ppr",
            "builtin.graph.wcc",
            "builtin.graph.louvain",
            "builtin.graph.leiden",
            "builtin.graph.centrality",
            "builtin.graph.similarity",
        ]
        .into_iter()
        .map(descriptor)
        .collect()
    }

    fn validate(&self, request: &AnalyticsRequest) -> Result<()> {
        match request {
            AnalyticsRequest::PageRank(config) => pagerank::validate_config(config),
            AnalyticsRequest::PersonalizedPageRank(request) => {
                pagerank::validate_config(&request.config)?;
                if request.seeds.is_empty()
                    || request.seeds.len() > 1_000_000
                    || request
                        .seeds
                        .iter()
                        .any(|seed| !seed.weight.is_finite() || seed.weight <= 0.0)
                {
                    return Err(invalid("PPR seeds or weights are invalid"));
                }
                Ok(())
            }
            AnalyticsRequest::WeaklyConnectedComponents => Ok(()),
            AnalyticsRequest::Louvain(config) | AnalyticsRequest::Leiden(config) => {
                community::validate_config(config)
            }
            AnalyticsRequest::Centrality { kind, mode } => match mode {
                CentralityMode::Exact => Ok(()),
                CentralityMode::Sampled { sample_count, .. }
                    if *kind == cognivium_graph_analytics_api::CentralityKind::Betweenness
                        && *sample_count > 0 =>
                {
                    Ok(())
                }
                CentralityMode::Sampled { .. } => Err(invalid(
                    "sampled mode is only valid for betweenness with a positive sample count",
                )),
            },
            AnalyticsRequest::Similarity(request) => {
                if request.pairs.is_empty() || request.pairs.len() > 1_000_000 {
                    Err(invalid("similarity pair count is outside allowed bounds"))
                } else {
                    Ok(())
                }
            }
        }
    }

    fn execute(
        &self,
        graph: &GraphProjection,
        request: &AnalyticsRequest,
        budget: &mut ResourceBudget,
    ) -> Result<KernelExecution> {
        graph.verify()?;
        self.validate(request)?;
        let (output, iterations, approximate) = match request {
            AnalyticsRequest::PageRank(config) => {
                let (scores, iterations) = pagerank::page_rank(graph, config, None, budget)?;
                (AnalyticsOutput::Scores(scores), iterations, false)
            }
            AnalyticsRequest::PersonalizedPageRank(request) => {
                let (scores, iterations) =
                    pagerank::page_rank(graph, &request.config, Some(&request.seeds), budget)?;
                (AnalyticsOutput::Scores(scores), iterations, false)
            }
            AnalyticsRequest::WeaklyConnectedComponents => {
                let memberships = components::wcc(graph, budget)?;
                (AnalyticsOutput::Memberships(memberships), 1, false)
            }
            AnalyticsRequest::Louvain(config) => {
                let (memberships, iterations) = community::louvain(graph, config, budget)?;
                (AnalyticsOutput::Memberships(memberships), iterations, false)
            }
            AnalyticsRequest::Leiden(config) => {
                let (memberships, iterations) = community::leiden(graph, config, budget)?;
                (AnalyticsOutput::Memberships(memberships), iterations, false)
            }
            AnalyticsRequest::Centrality { kind, mode } => {
                let scores = centrality::centrality(graph, *kind, *mode, budget)?;
                let approximate = *kind == CentralityKind::Betweenness
                    && matches!(mode, CentralityMode::Sampled { .. });
                let iterations = match mode {
                    CentralityMode::Exact => {
                        u32::try_from(graph.vertex_count()).unwrap_or(u32::MAX)
                    }
                    CentralityMode::Sampled { sample_count, .. } => {
                        (*sample_count).min(u32::try_from(graph.vertex_count()).unwrap_or(u32::MAX))
                    }
                };
                (AnalyticsOutput::Scores(scores), iterations, approximate)
            }
            AnalyticsRequest::Similarity(request) => {
                let values = similarity::similarity(graph, request, budget)?;
                (AnalyticsOutput::Similarities(values), 1, false)
            }
        };
        Ok(KernelExecution {
            output,
            iterations,
            converged: true,
            approximate,
            processed_vertices: u64::try_from(graph.vertex_count()).unwrap_or(u64::MAX),
            processed_edges: u64::try_from(graph.edge_count()).unwrap_or(u64::MAX),
        })
    }
}

fn descriptor(id: &str) -> AlgorithmDescriptor {
    AlgorithmDescriptor {
        id: ProviderId::parse(id).expect("built-in graph algorithm ID is valid"),
        major: 1,
        minor: 0,
    }
}

fn invalid(message: &str) -> StableError {
    StableError::new("INVALID_GRAPH_ANALYTICS_REQUEST", message)
}

#[cfg(test)]
mod tests;
