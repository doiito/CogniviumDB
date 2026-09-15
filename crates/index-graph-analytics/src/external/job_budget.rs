use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::{CentralityKind, CentralityMode, GraphReadBudget};
use cognivium_index_api::ExternalBuildPlan;

use super::algorithm::DiskAlgorithmBudget;
use super::tenant::TenantSpan;
use crate::config::JobConfig;
use crate::range::topology::TopologyRangeReader;

const MAXIMUM_SIMILARITY_BATCH_PAIRS: u64 = 65_536;

/// Derives a fail-closed algorithm budget from the verified topology root.
/// The result may be conservative, but every multiplication is checked and
/// the heap bound must already be represented by the provider build plan.
#[cfg_attr(test, allow(dead_code))]
pub(crate) fn job_budget(
    job: &JobConfig,
    span: &TenantSpan,
    topology: &TopologyRangeReader,
    page_bytes: u32,
    plan: ExternalBuildPlan,
) -> Result<DiskAlgorithmBudget> {
    let rows = span.rows();
    let edges = topology.root().edges;
    let scan_factor = scan_factor(job, rows)?;
    let routes = (topology.root().routes.len() as u64).max(1);
    let maximum_io_units = mul(routes, scan_factor)?.max(1);
    let maximum_decoded_bytes = mul(maximum_io_units, u64::from(page_bytes))?.max(1);
    let maximum_edges = mul(edges.max(1), scan_factor)?.max(1);
    let maximum_scratch_bytes = scratch_bytes(job, rows, edges, plan.run_memory_bytes)?.max(1);
    if maximum_scratch_bytes > plan.memory.peak_bytes {
        return Err(limit(
            "graph job heap scratch exceeds the frozen provider memory plan",
        ));
    }
    Ok(DiskAlgorithmBudget {
        graph: GraphReadBudget {
            maximum_io_units,
            maximum_decoded_bytes,
            maximum_edges,
        },
        maximum_scratch_bytes,
    })
}

fn scan_factor(job: &JobConfig, rows: u64) -> Result<u64> {
    let factor = match job {
        JobConfig::PageRank { config, .. } | JobConfig::PersonalizedPageRank { config, .. } => {
            u64::from(config.max_iterations)
                .checked_add(1)
                .ok_or_else(|| limit("PageRank scan factor overflows"))?
        }
        JobConfig::WeaklyConnectedComponents { .. } => 1,
        JobConfig::Louvain { config, .. } => community_factor(*config, rows, false)?,
        JobConfig::Leiden { config, .. } => community_factor(*config, rows, true)?,
        JobConfig::Centrality { kind, mode, .. } => match kind {
            CentralityKind::InDegree | CentralityKind::OutDegree => 1,
            CentralityKind::TotalDegree => 2,
            CentralityKind::HarmonicCloseness | CentralityKind::Betweenness => {
                let sources = source_count(*mode, rows)?;
                mul(mul(sources, rows.max(1))?, 2)?
            }
        },
        JobConfig::Similarity { pairs, .. } => {
            let pairs = pairs.len() as u64;
            let batches = pairs.div_ceil(MAXIMUM_SIMILARITY_BATCH_PAIRS).max(1);
            mul(
                batches,
                rows.checked_add(2)
                    .ok_or_else(|| limit("similarity scan factor overflows"))?,
            )?
        }
    };
    Ok(factor.max(1))
}

fn community_factor(
    config: cognivium_graph_analytics_api::CommunityConfig,
    rows: u64,
    leiden: bool,
) -> Result<u64> {
    let per_level = u64::from(config.max_local_passes)
        .checked_add(8)
        .ok_or_else(|| limit("community per-level scan factor overflows"))?;
    let hierarchy = mul(u64::from(config.max_levels), per_level)?;
    if leiden {
        hierarchy
            .checked_add(rows.max(1))
            .ok_or_else(|| limit("Leiden scan factor overflows"))
    } else {
        Ok(hierarchy)
    }
}

fn source_count(mode: CentralityMode, rows: u64) -> Result<u64> {
    match mode {
        CentralityMode::Exact => Ok(rows),
        CentralityMode::Sampled { sample_count, .. } => {
            if sample_count == 0 {
                return Err(limit("centrality sample count is zero"));
            }
            Ok(rows.min(u64::from(sample_count)))
        }
    }
}

fn scratch_bytes(job: &JobConfig, rows: u64, edges: u64, run_memory: u64) -> Result<u64> {
    match job {
        JobConfig::PageRank { .. } | JobConfig::PersonalizedPageRank { .. } => mul(rows, 32),
        JobConfig::WeaklyConnectedComponents { .. } => mul(rows, 4),
        JobConfig::Louvain { .. } | JobConfig::Leiden { .. } => {
            add(add(mul(rows, 256)?, mul(edges, 32)?)?, mul(run_memory, 3)?)
        }
        JobConfig::Centrality { kind, .. } => match kind {
            CentralityKind::InDegree | CentralityKind::OutDegree | CentralityKind::TotalDegree => {
                mul(rows, 8)
            }
            CentralityKind::HarmonicCloseness | CentralityKind::Betweenness => {
                add(mul(rows, 128)?, mul(edges, 16)?)
            }
        },
        JobConfig::Similarity { pairs, .. } => add(
            add(mul(rows, 64)?, mul(pairs.len() as u64, 32)?)?,
            mul(edges, 16)?,
        ),
    }
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph job budget addition overflows"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph job budget multiplication overflows"))
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_graph_analytics_api::{GraphOrdinalRange, PageRankConfig};

    use super::*;

    fn span(rows: u32) -> TenantSpan {
        TenantSpan {
            tenant: cognivium_types::TenantId::parse("tenant").unwrap(),
            range: GraphOrdinalRange::new(0, rows - 1).unwrap(),
        }
    }

    #[test]
    fn factors_are_monotonic_and_checked() {
        let rank = JobConfig::PageRank {
            job_id: "rank".into(),
            config: PageRankConfig {
                damping: 0.85,
                tolerance: 1.0e-10,
                max_iterations: 17,
            },
        };
        assert_eq!(scan_factor(&rank, 10).unwrap(), 18);
        let exact = JobConfig::Centrality {
            job_id: "centrality".into(),
            kind: CentralityKind::Betweenness,
            mode: CentralityMode::Exact,
        };
        let sampled = JobConfig::Centrality {
            job_id: "sampled".into(),
            kind: CentralityKind::Betweenness,
            mode: CentralityMode::Sampled {
                sample_count: 3,
                seed: 7,
            },
        };
        assert!(scan_factor(&exact, span(10).rows()).unwrap() > scan_factor(&sampled, 10).unwrap());
        assert!(mul(u64::MAX, 2).is_err());
    }

    #[test]
    fn scratch_models_each_algorithm_family() {
        let rows = 100;
        let edges = 1_000;
        let run = 4 * 1024 * 1024;
        let rank = JobConfig::PageRank {
            job_id: "rank".into(),
            config: PageRankConfig::default(),
        };
        let community = JobConfig::Louvain {
            job_id: "community".into(),
            config: Default::default(),
        };
        assert_eq!(scratch_bytes(&rank, rows, edges, run).unwrap(), rows * 32);
        assert!(scratch_bytes(&community, rows, edges, run).unwrap() > run);
    }
}
