use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, CentralityKind, CommunityConfig, GraphAccess, GraphDirection,
    GraphOrdinalRange, GraphReadBudget, GraphReadReceipt, Membership, ResultSink,
    ResultStreamDeclaration, ResultStreamKind, Score,
};
use cognivium_index_api::TrackedArtifactBuildWorkspace;
use cognivium_types::TenantId;

pub(crate) use self::hierarchy::CommunityHierarchyPlan;
use self::hierarchy::{hierarchical_leiden, hierarchical_louvain};
use self::weighted::OriginalWeightedLevel;

pub(crate) mod centrality;
mod community;
mod hierarchy;
mod materialized;
pub(crate) mod pagerank;
mod refinement;
mod scratch;
pub(crate) mod similarity;
pub(crate) mod weighted;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiskAlgorithmBudget {
    pub(crate) graph: GraphReadBudget,
    pub(crate) maximum_scratch_bytes: u64,
}

impl DiskAlgorithmBudget {
    pub(super) fn validate(self) -> Result<Self> {
        self.graph.validate()?;
        if self.maximum_scratch_bytes == 0 {
            return Err(limit("disk algorithm scratch budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DiskAlgorithmReceipt {
    pub(crate) graph: GraphReadReceipt,
    pub(crate) output_rows: u64,
    pub(crate) scratch_peak_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskCommunityKind {
    Louvain,
    Leiden,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DiskCommunityReceipt {
    pub(crate) algorithm: DiskAlgorithmReceipt,
    pub(crate) levels: u32,
    pub(crate) local_passes: u64,
    pub(crate) initial_runs: u64,
    pub(crate) merge_passes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommunityMembershipOutput {
    pub(crate) memberships: Vec<u32>,
    pub(crate) receipt: DiskCommunityReceipt,
}

pub(crate) fn compute_community_memberships(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    kind: DiskCommunityKind,
    config: CommunityConfig,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &CommunityHierarchyPlan,
) -> Result<CommunityMembershipOutput> {
    let initial = OriginalWeightedLevel::new(graph, range)?;
    let result = match kind {
        DiskCommunityKind::Louvain => hierarchical_louvain(&initial, config, workspace, plan)?,
        DiskCommunityKind::Leiden => {
            hierarchical_leiden(&initial, graph, range, config, workspace, plan)?
        }
    };
    let rows = u64::from(range.last - range.first) + 1;
    if result.memberships.len() as u64 != rows {
        return Err(corrupt(
            "community result row count differs from tenant range",
        ));
    }
    let mut memberships = result.memberships;
    for community in &mut memberships {
        *community = range
            .first
            .checked_add(*community)
            .ok_or_else(|| limit("community result ordinal overflow"))?;
    }
    Ok(CommunityMembershipOutput {
        memberships,
        receipt: DiskCommunityReceipt {
            algorithm: DiskAlgorithmReceipt {
                graph: result.graph,
                output_rows: rows,
                scratch_peak_bytes: result.scratch_peak_bytes,
            },
            levels: result.levels,
            local_passes: result.local_passes,
            initial_runs: result.initial_runs,
            merge_passes: result.merge_passes,
        },
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn community_memberships(
    graph: &dyn GraphAccess,
    tenant: &TenantId,
    range: GraphOrdinalRange,
    job_id: &str,
    kind: DiskCommunityKind,
    config: CommunityConfig,
    sink: &mut dyn ResultSink,
    workspace: &mut TrackedArtifactBuildWorkspace<'_>,
    plan: &CommunityHierarchyPlan,
) -> Result<DiskCommunityReceipt> {
    let output = compute_community_memberships(graph, range, kind, config, workspace, plan)?;
    let rows = u64::from(range.last - range.first) + 1;
    let declaration = ResultStreamDeclaration {
        job_id: job_id.to_owned(),
        tenant: tenant.clone(),
        kind: ResultStreamKind::Membership,
        tenant_range: range,
        expected_rows: rows,
    };
    sink.begin_stream(&declaration)?;
    for (local, community) in output.memberships.into_iter().enumerate() {
        let ordinal = global_ordinal(range.first, local)?;
        sink.emit_membership(job_id, tenant, Membership { ordinal, community })?;
    }
    sink.end_stream()?;
    Ok(output.receipt)
}

pub(crate) fn degree_centrality(
    graph: &dyn GraphAccess,
    tenant: &TenantId,
    range: GraphOrdinalRange,
    job_id: &str,
    kind: CentralityKind,
    sink: &mut dyn ResultSink,
    budget: DiskAlgorithmBudget,
) -> Result<DiskAlgorithmReceipt> {
    let budget = budget.validate()?;
    GraphOrdinalRange::new(range.first, range.last)?;
    if u64::from(range.last) >= graph.vertex_count()
        || !matches!(
            kind,
            CentralityKind::InDegree | CentralityKind::OutDegree | CentralityKind::TotalDegree
        )
    {
        return Err(invalid("degree centrality range or kind is invalid"));
    }
    let rows = u64::from(range.last - range.first) + 1;
    let scratch_bytes = rows
        .checked_mul(8)
        .ok_or_else(|| limit("degree vector byte count overflow"))?;
    if scratch_bytes > budget.maximum_scratch_bytes {
        return Err(limit("degree vector exceeds scratch budget"));
    }
    let length =
        usize::try_from(rows).map_err(|_| limit("degree vector length exceeds address space"))?;
    let mut degrees = Vec::new();
    degrees
        .try_reserve_exact(length)
        .map_err(|_| limit("degree vector allocation failed"))?;
    degrees.resize(length, 0_u64);

    let directions: &[GraphDirection] = match kind {
        CentralityKind::InDegree => &[GraphDirection::Incoming],
        CentralityKind::OutDegree => &[GraphDirection::Outgoing],
        CentralityKind::TotalDegree => &[GraphDirection::Incoming, GraphDirection::Outgoing],
        _ => return Err(invalid("degree centrality kind is unsupported")),
    };
    let mut graph_receipt = GraphReadReceipt::default();
    for direction in directions {
        let mut visitor = DegreeVisitor {
            range,
            degrees: &mut degrees,
            order: AdjacencyOrder::default(),
        };
        let receipt = graph.scan(
            *direction,
            range,
            remaining_graph_budget(budget.graph, graph_receipt)?,
            &mut visitor,
        )?;
        visitor.finish()?;
        graph_receipt = graph_receipt.checked_add(receipt)?;
        enforce_graph_budget(budget.graph, graph_receipt)?;
    }

    let declaration = ResultStreamDeclaration {
        job_id: job_id.to_owned(),
        tenant: tenant.clone(),
        kind: ResultStreamKind::VertexScore,
        tenant_range: range,
        expected_rows: rows,
    };
    sink.begin_stream(&declaration)?;
    for (offset, degree) in degrees.into_iter().enumerate() {
        let ordinal = range
            .first
            .checked_add(
                u32::try_from(offset).map_err(|_| limit("degree result ordinal exceeds u32"))?,
            )
            .ok_or_else(|| limit("degree result ordinal overflow"))?;
        sink.emit_score(
            job_id,
            tenant,
            Score {
                ordinal,
                value: degree as f64,
            },
        )?;
    }
    sink.end_stream()?;
    Ok(DiskAlgorithmReceipt {
        graph: graph_receipt,
        output_rows: rows,
        scratch_peak_bytes: scratch_bytes,
    })
}

pub(crate) fn weakly_connected_components(
    graph: &dyn GraphAccess,
    tenant: &TenantId,
    range: GraphOrdinalRange,
    job_id: &str,
    sink: &mut dyn ResultSink,
    budget: DiskAlgorithmBudget,
) -> Result<DiskAlgorithmReceipt> {
    let budget = budget.validate()?;
    GraphOrdinalRange::new(range.first, range.last)?;
    if u64::from(range.last) >= graph.vertex_count() {
        return Err(invalid("WCC range exceeds graph vertex count"));
    }
    let rows = u64::from(range.last - range.first) + 1;
    let scratch_bytes = rows
        .checked_mul(4)
        .ok_or_else(|| limit("WCC parent vector byte count overflow"))?;
    if scratch_bytes > budget.maximum_scratch_bytes {
        return Err(limit("WCC parent vector exceeds scratch budget"));
    }
    let length =
        usize::try_from(rows).map_err(|_| limit("WCC parent vector exceeds address space"))?;
    let mut parents = Vec::new();
    parents
        .try_reserve_exact(length)
        .map_err(|_| limit("WCC parent vector allocation failed"))?;
    for ordinal in 0..length {
        parents.push(u32::try_from(ordinal).map_err(|_| limit("WCC local ordinal exceeds u32"))?);
    }
    let mut visitor = WccVisitor {
        range,
        parents: &mut parents,
        order: AdjacencyOrder::default(),
    };
    let graph_receipt = graph.scan(GraphDirection::Outgoing, range, budget.graph, &mut visitor)?;
    visitor.order.finish()?;
    enforce_graph_budget(budget.graph, graph_receipt)?;

    let declaration = ResultStreamDeclaration {
        job_id: job_id.to_owned(),
        tenant: tenant.clone(),
        kind: ResultStreamKind::Membership,
        tenant_range: range,
        expected_rows: rows,
    };
    sink.begin_stream(&declaration)?;
    for local in 0..length {
        let root = find(&mut parents, local)?;
        let ordinal = global_ordinal(range.first, local)?;
        let community = global_ordinal(range.first, root)?;
        sink.emit_membership(job_id, tenant, Membership { ordinal, community })?;
    }
    sink.end_stream()?;
    Ok(DiskAlgorithmReceipt {
        graph: graph_receipt,
        output_rows: rows,
        scratch_peak_bytes: scratch_bytes,
    })
}

#[derive(Debug)]
struct DegreeVisitor<'a> {
    range: GraphOrdinalRange,
    degrees: &'a mut [u64],
    order: AdjacencyOrder,
}

impl DegreeVisitor<'_> {
    fn finish(&self) -> Result<()> {
        self.order.finish()
    }
}

impl AdjacencyVisitor for DegreeVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let index = usize::try_from(slice.primary - self.range.first)
            .map_err(|_| corrupt("degree primary index exceeds address space"))?;
        self.degrees[index] = self.degrees[index]
            .checked_add(slice.neighbors.len() as u64)
            .ok_or_else(|| limit("degree count overflow"))?;
        Ok(())
    }
}

#[derive(Debug)]
struct WccVisitor<'a> {
    range: GraphOrdinalRange,
    parents: &'a mut [u32],
    order: AdjacencyOrder,
}

impl AdjacencyVisitor for WccVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let left = local_ordinal(self.range, slice.primary)?;
        for neighbor in slice.neighbors {
            union(self.parents, left, local_ordinal(self.range, *neighbor)?)?;
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(super) struct AdjacencyOrder {
    prior: Option<(u32, bool)>,
}

impl AdjacencyOrder {
    pub(super) fn observe(
        &mut self,
        range: GraphOrdinalRange,
        slice: AdjacencySlice<'_>,
    ) -> Result<()> {
        if !range.contains(slice.primary) {
            return Err(corrupt("adjacency primary leaves tenant range"));
        }
        if let Some((prior, continues)) = self.prior {
            if slice.primary == prior {
                if !continues || !slice.continues_from_previous {
                    return Err(corrupt("adjacency continuation chain is broken"));
                }
            } else if slice.primary < prior || continues || slice.continues_from_previous {
                return Err(corrupt("adjacency primary order is invalid"));
            }
        } else if slice.continues_from_previous {
            return Err(corrupt("first adjacency starts as continuation"));
        }
        self.prior = Some((slice.primary, slice.continues_to_next));
        Ok(())
    }

    pub(super) fn finish(&self) -> Result<()> {
        if self.prior.is_some_and(|(_, continues)| continues) {
            return Err(corrupt("adjacency continuation remains open"));
        }
        Ok(())
    }
}

pub(super) fn local_ordinal(range: GraphOrdinalRange, ordinal: u32) -> Result<usize> {
    if !range.contains(ordinal) {
        return Err(corrupt("adjacency neighbor leaves tenant range"));
    }
    usize::try_from(ordinal - range.first)
        .map_err(|_| corrupt("local graph ordinal exceeds address space"))
}

fn global_ordinal(first: u32, local: usize) -> Result<u32> {
    first
        .checked_add(u32::try_from(local).map_err(|_| limit("local ordinal exceeds u32"))?)
        .ok_or_else(|| limit("global ordinal overflow"))
}

fn find(parents: &mut [u32], mut value: usize) -> Result<usize> {
    loop {
        let parent = usize::try_from(
            *parents
                .get(value)
                .ok_or_else(|| corrupt("WCC parent index is outside vector"))?,
        )
        .map_err(|_| corrupt("WCC parent exceeds address space"))?;
        if parent == value {
            return Ok(value);
        }
        let grandparent = usize::try_from(
            *parents
                .get(parent)
                .ok_or_else(|| corrupt("WCC grandparent index is outside vector"))?,
        )
        .map_err(|_| corrupt("WCC grandparent exceeds address space"))?;
        parents[value] =
            u32::try_from(grandparent).map_err(|_| corrupt("WCC compressed parent exceeds u32"))?;
        value = grandparent;
    }
}

fn union(parents: &mut [u32], left: usize, right: usize) -> Result<()> {
    let left = find(parents, left)?;
    let right = find(parents, right)?;
    if left != right {
        let (minimum, maximum) = if left < right {
            (left, right)
        } else {
            (right, left)
        };
        parents[maximum] = u32::try_from(minimum).map_err(|_| corrupt("WCC root exceeds u32"))?;
    }
    Ok(())
}

pub(super) fn remaining_graph_budget(
    budget: GraphReadBudget,
    used: GraphReadReceipt,
) -> Result<GraphReadBudget> {
    Ok(GraphReadBudget {
        maximum_io_units: remaining(budget.maximum_io_units, used.checked_io_units, "I/O")?,
        maximum_decoded_bytes: remaining(
            budget.maximum_decoded_bytes,
            used.decoded_bytes,
            "decoded-byte",
        )?,
        maximum_edges: remaining(budget.maximum_edges, used.decoded_edges, "edge")?,
    })
}

fn remaining(maximum: u64, used: u64, name: &str) -> Result<u64> {
    maximum
        .checked_sub(used)
        .filter(|value| *value > 0)
        .ok_or_else(|| limit(format!("disk algorithm {name} budget exhausted")))
}

pub(super) fn enforce_graph_budget(budget: GraphReadBudget, used: GraphReadReceipt) -> Result<()> {
    if used.checked_io_units > budget.maximum_io_units
        || used.decoded_bytes > budget.maximum_decoded_bytes
        || used.decoded_edges > budget.maximum_edges
    {
        return Err(limit("disk algorithm graph read exceeded budget"));
    }
    Ok(())
}

pub(super) fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_DISK_GRAPH_ALGORITHM", message)
}

pub(super) fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("DISK_GRAPH_ACCESS_CORRUPT", message)
}

pub(super) fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_graph_analytics_api::{
        AnalyticsOutput, AnalyticsRequest, CentralityMode, GraphAnalyticsKernel, GraphProjection,
        GraphVertex, Membership, PageRankConfig, ResultSinkReceipt, SeedWeight, SimilarityMetric,
        SimilarityPair, SimilarityRequest, SimilarityResult,
    };
    use cognivium_graph_analytics_native::NativeGraphAnalytics;
    use cognivium_types::ResourceId;

    use super::centrality::{CentralityTask, centrality};
    use super::pagerank::{IterativeAlgorithmReceipt, PageRankTask, page_rank};
    use super::similarity::{SimilarityTask, similarity};
    use super::*;

    #[derive(Debug, Default)]
    struct ScoreSink {
        active: bool,
        rows: Vec<Score>,
        similarities: Vec<SimilarityResult>,
        memberships: Vec<Membership>,
    }

    impl ResultSink for ScoreSink {
        fn begin_stream(&mut self, declaration: &ResultStreamDeclaration) -> Result<()> {
            declaration.validate()?;
            self.active = true;
            Ok(())
        }

        fn emit_score(&mut self, _job: &str, _tenant: &TenantId, row: Score) -> Result<()> {
            if !self.active {
                return Err(corrupt("test score sink is inactive"));
            }
            self.rows.push(row);
            Ok(())
        }

        fn emit_similarity(
            &mut self,
            _job: &str,
            _tenant: &TenantId,
            row: SimilarityResult,
        ) -> Result<()> {
            if !self.active {
                return Err(corrupt("test similarity sink is inactive"));
            }
            self.similarities.push(row);
            Ok(())
        }

        fn emit_membership(
            &mut self,
            _job: &str,
            _tenant: &TenantId,
            row: Membership,
        ) -> Result<()> {
            if !self.active {
                return Err(corrupt("test membership sink is inactive"));
            }
            self.memberships.push(row);
            Ok(())
        }

        fn end_stream(&mut self) -> Result<()> {
            self.active = false;
            Ok(())
        }

        fn finish(&mut self) -> Result<ResultSinkReceipt> {
            Ok(ResultSinkReceipt {
                streams: 1,
                rows: (self.rows.len() + self.similarities.len() + self.memberships.len()) as u64,
                scores: self.rows.len() as u64,
                similarities: self.similarities.len() as u64,
                memberships: self.memberships.len() as u64,
            })
        }
    }

    fn graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant-a").unwrap();
        GraphProjection {
            vertices: (0..4)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("v{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: vec![0, 2, 2, 3, 3],
            outgoing_neighbors: vec![1, 2, 1],
            incoming_offsets: vec![0, 0, 2, 3, 3],
            incoming_neighbors: vec![0, 2, 0],
        }
    }

    fn similarity_graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant-a").unwrap();
        GraphProjection {
            vertices: (0..5)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("s{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: vec![0, 3, 4, 6, 6, 6],
            outgoing_neighbors: vec![0, 2, 2, 2, 0, 3],
            incoming_offsets: vec![0, 2, 2, 5, 6, 6],
            incoming_neighbors: vec![0, 2, 0, 0, 1, 2],
        }
    }

    fn budget(edges: u64, scratch: u64) -> DiskAlgorithmBudget {
        DiskAlgorithmBudget {
            graph: GraphReadBudget {
                maximum_io_units: 10,
                maximum_decoded_bytes: 1_024,
                maximum_edges: edges,
            },
            maximum_scratch_bytes: scratch,
        }
    }

    #[test]
    fn total_degree_matches_multiedge_oracle_and_conserves_budget() {
        let mut sink = ScoreSink::default();
        let receipt = degree_centrality(
            &graph(),
            &TenantId::parse("tenant-a").unwrap(),
            GraphOrdinalRange::new(0, 3).unwrap(),
            "degree",
            CentralityKind::TotalDegree,
            &mut sink,
            budget(6, 32),
        )
        .unwrap();
        assert_eq!(
            sink.rows.iter().map(|row| row.value).collect::<Vec<_>>(),
            [2.0, 2.0, 2.0, 0.0]
        );
        assert_eq!(receipt.graph.decoded_edges, 6);
        assert_eq!(receipt.scratch_peak_bytes, 32);
        assert_eq!(receipt.output_rows, 4);
    }

    #[test]
    fn degree_rejects_exact_budget_minus_one_before_output() {
        let mut sink = ScoreSink::default();
        assert!(
            degree_centrality(
                &graph(),
                &TenantId::parse("tenant-a").unwrap(),
                GraphOrdinalRange::new(0, 3).unwrap(),
                "degree",
                CentralityKind::TotalDegree,
                &mut sink,
                budget(5, 32),
            )
            .is_err()
        );
        assert!(sink.rows.is_empty());
        assert!(
            degree_centrality(
                &graph(),
                &TenantId::parse("tenant-a").unwrap(),
                GraphOrdinalRange::new(0, 3).unwrap(),
                "degree",
                CentralityKind::OutDegree,
                &mut sink,
                budget(3, 31),
            )
            .is_err()
        );
        assert!(sink.rows.is_empty());
    }

    #[test]
    fn wcc_matches_minimum_ordinal_oracle_and_hard_scratch_bound() {
        let mut sink = ScoreSink::default();
        let receipt = weakly_connected_components(
            &graph(),
            &TenantId::parse("tenant-a").unwrap(),
            GraphOrdinalRange::new(0, 3).unwrap(),
            "wcc",
            &mut sink,
            budget(3, 16),
        )
        .unwrap();
        assert_eq!(
            sink.memberships
                .iter()
                .map(|row| row.community)
                .collect::<Vec<_>>(),
            [0, 0, 0, 3]
        );
        assert_eq!(receipt.graph.decoded_edges, 3);
        assert_eq!(receipt.scratch_peak_bytes, 16);

        let mut rejected = ScoreSink::default();
        assert!(
            weakly_connected_components(
                &graph(),
                &TenantId::parse("tenant-a").unwrap(),
                GraphOrdinalRange::new(0, 3).unwrap(),
                "wcc",
                &mut rejected,
                budget(3, 15),
            )
            .is_err()
        );
        assert!(rejected.memberships.is_empty());
    }

    fn pagerank_budget(maximum_edges: u64) -> DiskAlgorithmBudget {
        DiskAlgorithmBudget {
            graph: GraphReadBudget {
                maximum_io_units: 1_024,
                maximum_decoded_bytes: maximum_edges * 4,
                maximum_edges,
            },
            maximum_scratch_bytes: 128,
        }
    }

    fn oracle_scores(graph: &GraphProjection, request: AnalyticsRequest) -> (Vec<Score>, u32) {
        let execution = NativeGraphAnalytics::new()
            .execute(
                graph,
                &request,
                &mut ResourceBudget::new(10_000, 0, Deadline::after(Duration::from_secs(10))),
            )
            .unwrap();
        let AnalyticsOutput::Scores(scores) = execution.output else {
            panic!("oracle returned another output kind");
        };
        (scores, execution.iterations)
    }

    #[test]
    fn pagerank_and_ppr_match_memory_oracle_in_iteration_and_bits() {
        let graph = graph();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let range = GraphOrdinalRange::new(0, 3).unwrap();
        let config = PageRankConfig {
            damping: 0.85,
            tolerance: 1.0e-12,
            max_iterations: 256,
        };
        for seeds in [
            None,
            Some(vec![SeedWeight {
                ordinal: 2,
                weight: 1.0,
            }]),
        ] {
            let request = match &seeds {
                None => AnalyticsRequest::PageRank(config),
                Some(seeds) => AnalyticsRequest::PersonalizedPageRank(
                    cognivium_graph_analytics_api::PersonalizedPageRankRequest {
                        config,
                        seeds: seeds.clone(),
                    },
                ),
            };
            let (oracle, oracle_iterations) = oracle_scores(&graph, request);
            let mut sink = ScoreSink::default();
            let receipt = page_rank(
                &graph,
                PageRankTask {
                    tenant: &tenant,
                    range,
                    job_id: "rank",
                    config,
                    seeds: seeds.as_deref(),
                },
                &mut sink,
                pagerank_budget(3 * 257),
            )
            .unwrap();
            assert_eq!(receipt.iterations, oracle_iterations);
            assert_eq!(sink.rows, oracle);
            assert_eq!(
                receipt.work.graph.decoded_edges,
                3 * (u64::from(receipt.iterations) + 1)
            );
            assert_eq!(receipt.work.scratch_peak_bytes, 128);
        }
    }

    #[test]
    fn pagerank_budget_and_nonconvergence_fail_before_output() {
        let graph = graph();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let task = PageRankTask {
            tenant: &tenant,
            range: GraphOrdinalRange::new(0, 3).unwrap(),
            job_id: "rank",
            config: PageRankConfig {
                damping: 0.85,
                tolerance: 1.0e-12,
                max_iterations: 256,
            },
            seeds: None,
        };
        let mut baseline = ScoreSink::default();
        let receipt: IterativeAlgorithmReceipt =
            page_rank(&graph, task, &mut baseline, pagerank_budget(3 * 257)).unwrap();
        let used = receipt.work.graph.decoded_edges;
        let mut rejected = ScoreSink::default();
        assert!(page_rank(&graph, task, &mut rejected, pagerank_budget(used - 1),).is_err());
        assert!(rejected.rows.is_empty());

        let mut nonconverged = ScoreSink::default();
        assert!(
            page_rank(
                &graph,
                PageRankTask {
                    config: PageRankConfig {
                        max_iterations: 1,
                        tolerance: f64::MIN_POSITIVE,
                        ..task.config
                    },
                    ..task
                },
                &mut nonconverged,
                pagerank_budget(6),
            )
            .is_err()
        );
        assert!(nonconverged.rows.is_empty());
    }

    fn oracle_similarities(
        graph: &GraphProjection,
        metric: SimilarityMetric,
        pairs: &[SimilarityPair],
    ) -> Vec<f64> {
        let execution = NativeGraphAnalytics::new()
            .execute(
                graph,
                &AnalyticsRequest::Similarity(SimilarityRequest {
                    metric,
                    pairs: pairs.to_vec(),
                }),
                &mut ResourceBudget::new(10_000, 0, Deadline::after(Duration::from_secs(10))),
            )
            .unwrap();
        let AnalyticsOutput::Similarities(values) = execution.output else {
            panic!("oracle returned another output kind");
        };
        values
    }

    fn similarity_budget(edges: u64, scratch: u64) -> DiskAlgorithmBudget {
        DiskAlgorithmBudget {
            graph: GraphReadBudget {
                maximum_io_units: 1_024,
                maximum_decoded_bytes: edges * 4,
                maximum_edges: edges,
            },
            maximum_scratch_bytes: scratch,
        }
    }

    #[test]
    fn disk_similarity_matches_all_memory_oracles_and_original_pair_order() {
        let graph = similarity_graph();
        graph.verify().unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let pairs = [
            SimilarityPair { left: 0, right: 1 },
            SimilarityPair { left: 1, right: 0 },
            SimilarityPair { left: 0, right: 4 },
            SimilarityPair { left: 0, right: 0 },
        ];
        for metric in [
            SimilarityMetric::Jaccard,
            SimilarityMetric::Cosine,
            SimilarityMetric::AdamicAdar,
        ] {
            let oracle = oracle_similarities(&graph, metric, &pairs);
            let mut sink = ScoreSink::default();
            let receipt = similarity(
                &graph,
                SimilarityTask {
                    tenant: &tenant,
                    range: GraphOrdinalRange::new(0, 4).unwrap(),
                    job_id: "similarity",
                    metric,
                    pairs: &pairs,
                    maximum_batch_pairs: 2,
                },
                &mut sink,
                similarity_budget(128, 16 * 1024),
            )
            .unwrap();
            assert_eq!(
                sink.similarities
                    .iter()
                    .map(|row| row.value)
                    .collect::<Vec<_>>(),
                oracle
            );
            assert_eq!(
                sink.similarities
                    .iter()
                    .map(|row| (row.pair_ordinal, row.left, row.right))
                    .collect::<Vec<_>>(),
                vec![(0, 0, 1), (1, 1, 0), (2, 0, 4), (3, 0, 0)]
            );
            assert_eq!(receipt.output_rows, pairs.len() as u64);
            assert!(receipt.scratch_peak_bytes <= 16 * 1024);
        }
    }

    #[test]
    fn disk_similarity_exact_minus_one_budgets_fail_before_output() {
        let graph = graph();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let pairs = [SimilarityPair { left: 0, right: 1 }];
        let task = SimilarityTask {
            tenant: &tenant,
            range: GraphOrdinalRange::new(0, 3).unwrap(),
            job_id: "similarity",
            metric: SimilarityMetric::AdamicAdar,
            pairs: &pairs,
            maximum_batch_pairs: 1,
        };
        let mut baseline = ScoreSink::default();
        let receipt = similarity(
            &graph,
            task,
            &mut baseline,
            similarity_budget(128, 16 * 1024),
        )
        .unwrap();

        let mut graph_rejected = ScoreSink::default();
        assert!(
            similarity(
                &graph,
                task,
                &mut graph_rejected,
                similarity_budget(
                    receipt.graph.decoded_edges.saturating_sub(1),
                    receipt.scratch_peak_bytes,
                ),
            )
            .is_err()
        );
        assert!(graph_rejected.similarities.is_empty());

        let mut scratch_rejected = ScoreSink::default();
        assert!(
            similarity(
                &graph,
                task,
                &mut scratch_rejected,
                similarity_budget(128, receipt.scratch_peak_bytes - 1),
            )
            .is_err()
        );
        assert!(scratch_rejected.similarities.is_empty());
    }

    #[test]
    fn disk_bfs_centralities_match_exact_and_sampled_memory_oracles() {
        let graph = graph();
        let tenant = TenantId::parse("tenant-a").unwrap();
        for (kind, mode, expected_sources) in [
            (CentralityKind::HarmonicCloseness, CentralityMode::Exact, 4),
            (CentralityKind::Betweenness, CentralityMode::Exact, 4),
            (
                CentralityKind::Betweenness,
                CentralityMode::Sampled {
                    sample_count: 2,
                    seed: 99,
                },
                2,
            ),
        ] {
            let (oracle, _) = oracle_scores(&graph, AnalyticsRequest::Centrality { kind, mode });
            let mut sink = ScoreSink::default();
            let receipt = centrality(
                &graph,
                CentralityTask {
                    tenant: &tenant,
                    range: GraphOrdinalRange::new(0, 3).unwrap(),
                    job_id: "centrality",
                    kind,
                    mode,
                },
                &mut sink,
                similarity_budget(256, 64 * 1024),
            )
            .unwrap();
            assert_eq!(sink.rows, oracle);
            assert_eq!(receipt.sources, expected_sources);
            assert_eq!(receipt.work.output_rows, 4);
            assert!(receipt.work.scratch_peak_bytes <= 64 * 1024);
        }
    }

    #[test]
    fn disk_bfs_centrality_scratch_gate_fails_before_output() {
        let graph = graph();
        let tenant = TenantId::parse("tenant-a").unwrap();
        let task = CentralityTask {
            tenant: &tenant,
            range: GraphOrdinalRange::new(0, 3).unwrap(),
            job_id: "centrality",
            kind: CentralityKind::Betweenness,
            mode: CentralityMode::Exact,
        };
        let mut baseline = ScoreSink::default();
        let receipt = centrality(
            &graph,
            task,
            &mut baseline,
            similarity_budget(256, 64 * 1024),
        )
        .unwrap();
        let mut rejected = ScoreSink::default();
        assert!(
            centrality(
                &graph,
                task,
                &mut rejected,
                similarity_budget(256, receipt.work.scratch_peak_bytes - 1),
            )
            .is_err()
        );
        assert!(rejected.rows.is_empty());
    }
}
