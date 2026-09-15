use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, CentralityKind, GraphAccess, GraphDirection,
    GraphOrdinalRange, GraphReadBudget, GraphReadReceipt, ResultSink, ResultStreamDeclaration,
    ResultStreamKind, Score,
};
use cognivium_types::TenantId;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DiskAlgorithmBudget {
    pub(crate) graph: GraphReadBudget,
    pub(crate) maximum_scratch_bytes: u64,
}

impl DiskAlgorithmBudget {
    fn validate(self) -> Result<Self> {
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
            prior: None,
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

#[derive(Debug)]
struct DegreeVisitor<'a> {
    range: GraphOrdinalRange,
    degrees: &'a mut [u64],
    prior: Option<(u32, bool)>,
}

impl DegreeVisitor<'_> {
    fn finish(&self) -> Result<()> {
        if self.prior.is_some_and(|(_, continues)| continues) {
            return Err(corrupt("degree adjacency continuation remains open"));
        }
        Ok(())
    }
}

impl AdjacencyVisitor for DegreeVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        if !self.range.contains(slice.primary) {
            return Err(corrupt("degree adjacency primary leaves tenant range"));
        }
        if let Some((prior, continues)) = self.prior {
            if slice.primary == prior {
                if !continues || !slice.continues_from_previous {
                    return Err(corrupt("degree adjacency continuation chain is broken"));
                }
            } else if slice.primary < prior || continues || slice.continues_from_previous {
                return Err(corrupt("degree adjacency primary order is invalid"));
            }
        } else if slice.continues_from_previous {
            return Err(corrupt("degree first adjacency starts as continuation"));
        }
        let index = usize::try_from(slice.primary - self.range.first)
            .map_err(|_| corrupt("degree primary index exceeds address space"))?;
        self.degrees[index] = self.degrees[index]
            .checked_add(slice.neighbors.len() as u64)
            .ok_or_else(|| limit("degree count overflow"))?;
        self.prior = Some((slice.primary, slice.continues_to_next));
        Ok(())
    }
}

fn remaining_graph_budget(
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

fn enforce_graph_budget(budget: GraphReadBudget, used: GraphReadReceipt) -> Result<()> {
    if used.checked_io_units > budget.maximum_io_units
        || used.decoded_bytes > budget.maximum_decoded_bytes
        || used.decoded_edges > budget.maximum_edges
    {
        return Err(limit("disk algorithm graph read exceeded budget"));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_DISK_GRAPH_ALGORITHM", message)
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("DISK_GRAPH_ACCESS_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_graph_analytics_api::{
        GraphProjection, GraphVertex, Membership, ResultSinkReceipt, SimilarityResult,
    };
    use cognivium_types::ResourceId;

    use super::*;

    #[derive(Debug, Default)]
    struct ScoreSink {
        active: bool,
        rows: Vec<Score>,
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
            _row: SimilarityResult,
        ) -> Result<()> {
            Err(corrupt("unexpected similarity"))
        }

        fn emit_membership(
            &mut self,
            _job: &str,
            _tenant: &TenantId,
            _row: Membership,
        ) -> Result<()> {
            Err(corrupt("unexpected membership"))
        }

        fn end_stream(&mut self) -> Result<()> {
            self.active = false;
            Ok(())
        }

        fn finish(&mut self) -> Result<ResultSinkReceipt> {
            Ok(ResultSinkReceipt {
                streams: 1,
                rows: self.rows.len() as u64,
                scores: self.rows.len() as u64,
                similarities: 0,
                memberships: 0,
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
}
