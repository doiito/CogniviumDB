use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphOrdinalRange,
    GraphReadBudget, GraphReadReceipt,
};

use crate::format_v2::weighted::WeightedLevelRecord;
use crate::range::weighted::{
    WeightedRangeReader, WeightedReadBudget as RangeReadBudget, WeightedRecordVisitor,
};

use super::{
    AdjacencyOrder, corrupt, enforce_graph_budget, invalid, limit, remaining_graph_budget,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WeightedEdge {
    pub(crate) source: u32,
    pub(crate) destination: u32,
    pub(crate) weight: u64,
}

pub(crate) trait WeightedEdgeVisitor: std::fmt::Debug {
    fn visit(&mut self, edge: WeightedEdge) -> Result<()>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WeightedReadReceipt {
    pub(crate) graph: GraphReadReceipt,
    pub(crate) records: u64,
    pub(crate) total_weight: u64,
}

impl WeightedReadReceipt {
    pub(super) fn checked_add(self, other: Self) -> Result<Self> {
        Ok(Self {
            graph: self.graph.checked_add(other.graph)?,
            records: add(
                self.records,
                other.records,
                "weighted record count overflow",
            )?,
            total_weight: add(
                self.total_weight,
                other.total_weight,
                "weighted total overflow",
            )?,
        })
    }
}

pub(crate) trait WeightedLevelAccess: std::fmt::Debug + Send + Sync {
    fn vertex_count(&self) -> u32;
    fn maximum_records(&self) -> u64;

    fn scan(
        &self,
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt>;

    fn scan_vertices(
        &self,
        sorted_local_ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt>;
}

#[derive(Debug)]
pub(crate) struct OriginalWeightedLevel<'a> {
    graph: &'a dyn GraphAccess,
    range: GraphOrdinalRange,
    vertices: u32,
    maximum_records: u64,
}

impl<'a> OriginalWeightedLevel<'a> {
    pub(crate) fn new(graph: &'a dyn GraphAccess, range: GraphOrdinalRange) -> Result<Self> {
        GraphOrdinalRange::new(range.first, range.last)?;
        if u64::from(range.last) >= graph.vertex_count() {
            return Err(invalid("weighted level range exceeds graph vertex count"));
        }
        let vertices = range
            .last
            .checked_sub(range.first)
            .and_then(|difference| difference.checked_add(1))
            .ok_or_else(|| limit("weighted level vertex count overflow"))?;
        let maximum_records = graph
            .edge_count()
            .checked_mul(2)
            .ok_or_else(|| limit("weighted level record bound overflow"))?;
        Ok(Self {
            graph,
            range,
            vertices,
            maximum_records,
        })
    }

    fn execute(
        &self,
        sorted_global_ordinals: Option<&[u32]>,
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        let budget = budget.validate()?;
        let mut total = WeightedReadReceipt::default();
        for direction in [GraphDirection::Outgoing, GraphDirection::Incoming] {
            let mut adapter = OriginalVisitor {
                range: self.range,
                visitor,
                order: AdjacencyOrder::default(),
                records: 0,
                total_weight: 0,
            };
            let graph = match sorted_global_ordinals {
                Some(ordinals) => self.graph.scan_neighbors(
                    direction,
                    self.range,
                    ordinals,
                    remaining_graph_budget(budget, total.graph)?,
                    &mut adapter,
                )?,
                None => self.graph.scan(
                    direction,
                    self.range,
                    remaining_graph_budget(budget, total.graph)?,
                    &mut adapter,
                )?,
            };
            adapter.order.finish()?;
            if adapter.records != graph.matched_edges || adapter.total_weight != adapter.records {
                return Err(corrupt(
                    "weighted level adapter differs from graph access receipt",
                ));
            }
            total = total.checked_add(WeightedReadReceipt {
                graph,
                records: adapter.records,
                total_weight: adapter.total_weight,
            })?;
            enforce_graph_budget(budget, total.graph)?;
        }
        Ok(total)
    }

    fn global_ordinals(&self, locals: &[u32]) -> Result<Vec<u32>> {
        if locals.windows(2).any(|pair| pair[0] >= pair[1])
            || locals.iter().any(|ordinal| *ordinal >= self.vertices)
        {
            return Err(invalid(
                "weighted sparse ordinals must be unique, increasing and in range",
            ));
        }
        let mut globals = Vec::new();
        globals
            .try_reserve_exact(locals.len())
            .map_err(|_| limit("weighted sparse ordinal allocation failed"))?;
        for local in locals {
            globals.push(
                self.range
                    .first
                    .checked_add(*local)
                    .ok_or_else(|| limit("weighted sparse ordinal overflow"))?,
            );
        }
        Ok(globals)
    }
}

impl WeightedLevelAccess for OriginalWeightedLevel<'_> {
    fn vertex_count(&self) -> u32 {
        self.vertices
    }

    fn maximum_records(&self) -> u64 {
        self.maximum_records
    }

    fn scan(
        &self,
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        self.execute(None, budget, visitor)
    }

    fn scan_vertices(
        &self,
        sorted_local_ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        let globals = self.global_ordinals(sorted_local_ordinals)?;
        self.execute(Some(&globals), budget, visitor)
    }
}

#[derive(Debug)]
pub(crate) struct DiskWeightedLevel {
    reader: WeightedRangeReader,
}

impl DiskWeightedLevel {
    pub(crate) const fn new(reader: WeightedRangeReader) -> Self {
        Self { reader }
    }

    fn execute(
        &self,
        sorted_ordinals: Option<&[u32]>,
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        let budget = budget.validate()?;
        let range_budget = RangeReadBudget {
            maximum_pages: budget.maximum_io_units,
            maximum_decoded_bytes: budget.maximum_decoded_bytes,
            maximum_records: budget.maximum_edges,
        };
        let mut adapter = DiskVisitor { visitor };
        let receipt = match sorted_ordinals {
            Some(ordinals) => self
                .reader
                .scan_vertices(ordinals, range_budget, &mut adapter)?,
            None => self.reader.scan(range_budget, &mut adapter)?,
        };
        let graph = GraphReadReceipt {
            adjacency_slices: receipt.adjacency_slices,
            decoded_edges: receipt.file.records,
            matched_edges: receipt.matched_records,
            decoded_bytes: receipt.file.decoded_page_bytes,
            checked_io_units: receipt.file.checked_pages,
            backend_reads: receipt.file.range.backend_reads,
            backend_bytes: receipt.file.range.backend_bytes,
        };
        enforce_graph_budget(budget, graph)?;
        if sorted_ordinals.is_none()
            && (receipt.matched_records != self.reader.root().records
                || receipt.matched_weight != self.reader.root().total_weight)
        {
            return Err(corrupt("disk weighted full scan differs from root totals"));
        }
        Ok(WeightedReadReceipt {
            graph,
            records: receipt.matched_records,
            total_weight: receipt.matched_weight,
        })
    }
}

impl WeightedLevelAccess for DiskWeightedLevel {
    fn vertex_count(&self) -> u32 {
        self.reader.root().vertices
    }

    fn maximum_records(&self) -> u64 {
        self.reader.root().records
    }

    fn scan(
        &self,
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        self.execute(None, budget, visitor)
    }

    fn scan_vertices(
        &self,
        sorted_local_ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn WeightedEdgeVisitor,
    ) -> Result<WeightedReadReceipt> {
        self.execute(Some(sorted_local_ordinals), budget, visitor)
    }
}

#[derive(Debug)]
struct DiskVisitor<'a> {
    visitor: &'a mut dyn WeightedEdgeVisitor,
}

impl WeightedRecordVisitor for DiskVisitor<'_> {
    fn visit(&mut self, record: WeightedLevelRecord) -> Result<()> {
        self.visitor.visit(WeightedEdge {
            source: record.source,
            destination: record.destination,
            weight: record.weight,
        })
    }
}

#[derive(Debug)]
struct OriginalVisitor<'a> {
    range: GraphOrdinalRange,
    visitor: &'a mut dyn WeightedEdgeVisitor,
    order: AdjacencyOrder,
    records: u64,
    total_weight: u64,
}

impl AdjacencyVisitor for OriginalVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let source = slice
            .primary
            .checked_sub(self.range.first)
            .ok_or_else(|| corrupt("weighted source ordinal underflows tenant range"))?;
        for destination in slice.neighbors {
            let destination = destination
                .checked_sub(self.range.first)
                .ok_or_else(|| corrupt("weighted destination underflows tenant range"))?;
            self.visitor.visit(WeightedEdge {
                source,
                destination,
                weight: 1,
            })?;
            self.records = add(self.records, 1, "weighted record count overflow")?;
            self.total_weight = add(self.total_weight, 1, "weighted total overflow")?;
        }
        Ok(())
    }
}

fn add(left: u64, right: u64, message: &str) -> Result<u64> {
    left.checked_add(right).ok_or_else(|| limit(message))
}

#[cfg(test)]
mod tests {
    use cognivium_graph_analytics_api::{GraphProjection, GraphVertex};
    use cognivium_types::{ResourceId, TenantId};

    use super::*;

    #[derive(Debug, Default)]
    struct Collect(Vec<WeightedEdge>);

    impl WeightedEdgeVisitor for Collect {
        fn visit(&mut self, edge: WeightedEdge) -> Result<()> {
            self.0.push(edge);
            Ok(())
        }
    }

    fn graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant").unwrap();
        GraphProjection {
            vertices: (0..3)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("v{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: vec![0, 3, 4, 4],
            outgoing_neighbors: vec![0, 1, 1, 2],
            incoming_offsets: vec![0, 1, 3, 4],
            incoming_neighbors: vec![0, 0, 0, 1],
        }
    }

    fn budget(edges: u64) -> GraphReadBudget {
        GraphReadBudget {
            maximum_io_units: 16,
            maximum_decoded_bytes: edges * 4,
            maximum_edges: edges,
        }
    }

    #[test]
    fn original_level_makes_symmetric_integer_weights_and_sparse_local_ordinals() {
        let graph = graph();
        graph.verify().unwrap();
        let level =
            OriginalWeightedLevel::new(&graph, GraphOrdinalRange::new(0, 2).unwrap()).unwrap();
        assert_eq!(level.vertex_count(), 3);
        assert_eq!(level.maximum_records(), 8);
        let mut all = Collect::default();
        let receipt = level.scan(budget(8), &mut all).unwrap();
        assert_eq!(receipt.records, 8);
        assert_eq!(receipt.total_weight, 8);
        assert_eq!(receipt.graph.decoded_edges, 8);
        all.0
            .sort_unstable_by_key(|edge| (edge.source, edge.destination));
        assert_eq!(
            all.0,
            vec![
                WeightedEdge {
                    source: 0,
                    destination: 0,
                    weight: 1
                },
                WeightedEdge {
                    source: 0,
                    destination: 0,
                    weight: 1
                },
                WeightedEdge {
                    source: 0,
                    destination: 1,
                    weight: 1
                },
                WeightedEdge {
                    source: 0,
                    destination: 1,
                    weight: 1
                },
                WeightedEdge {
                    source: 1,
                    destination: 0,
                    weight: 1
                },
                WeightedEdge {
                    source: 1,
                    destination: 0,
                    weight: 1
                },
                WeightedEdge {
                    source: 1,
                    destination: 2,
                    weight: 1
                },
                WeightedEdge {
                    source: 2,
                    destination: 1,
                    weight: 1
                },
            ]
        );

        let mut sparse = Collect::default();
        let receipt = level
            .scan_vertices(&[0, 2], budget(6), &mut sparse)
            .unwrap();
        assert_eq!(receipt.records, 5);
        assert!(sparse.0.iter().all(|edge| matches!(edge.source, 0 | 2)));
        assert!(
            level
                .scan_vertices(&[2, 2], budget(1), &mut sparse)
                .is_err()
        );
    }
}
