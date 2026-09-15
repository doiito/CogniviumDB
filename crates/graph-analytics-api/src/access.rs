use std::fmt::Debug;

use cognivium_common::{Result, StableError};

use crate::GraphProjection;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphDirection {
    Outgoing,
    Incoming,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphOrdinalRange {
    pub first: u32,
    pub last: u32,
}

impl GraphOrdinalRange {
    pub fn new(first: u32, last: u32) -> Result<Self> {
        if first > last {
            return Err(invalid("graph ordinal range is reversed"));
        }
        Ok(Self { first, last })
    }

    pub fn contains(self, ordinal: u32) -> bool {
        (self.first..=self.last).contains(&ordinal)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphReadBudget {
    pub maximum_io_units: u64,
    pub maximum_decoded_bytes: u64,
    pub maximum_edges: u64,
}

impl GraphReadBudget {
    pub fn validate(self) -> Result<Self> {
        if self.maximum_io_units == 0 || self.maximum_decoded_bytes == 0 || self.maximum_edges == 0
        {
            return Err(limit("graph read budget must be non-zero"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GraphReadReceipt {
    pub adjacency_slices: u64,
    pub decoded_edges: u64,
    pub matched_edges: u64,
    pub decoded_bytes: u64,
    pub checked_io_units: u64,
    pub backend_reads: u64,
    pub backend_bytes: u64,
}

impl GraphReadReceipt {
    pub fn checked_add(self, other: Self) -> Result<Self> {
        Ok(Self {
            adjacency_slices: add(self.adjacency_slices, other.adjacency_slices)?,
            decoded_edges: add(self.decoded_edges, other.decoded_edges)?,
            matched_edges: add(self.matched_edges, other.matched_edges)?,
            decoded_bytes: add(self.decoded_bytes, other.decoded_bytes)?,
            checked_io_units: add(self.checked_io_units, other.checked_io_units)?,
            backend_reads: add(self.backend_reads, other.backend_reads)?,
            backend_bytes: add(self.backend_bytes, other.backend_bytes)?,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AdjacencySlice<'a> {
    pub primary: u32,
    pub neighbors: &'a [u32],
    pub continues_from_previous: bool,
    pub continues_to_next: bool,
}

pub trait AdjacencyVisitor: Debug {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphNeighborBatch {
    pub neighbors: Vec<u32>,
    pub receipt: GraphReadReceipt,
}

pub trait GraphAccess: Debug + Send + Sync {
    fn vertex_count(&self) -> u64;
    fn edge_count(&self) -> u64;

    fn scan(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt>;

    fn neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinal: u32,
        budget: GraphReadBudget,
    ) -> Result<GraphNeighborBatch>;

    fn scan_neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt>;
}

impl GraphAccess for GraphProjection {
    fn vertex_count(&self) -> u64 {
        self.vertices.len() as u64
    }

    fn edge_count(&self) -> u64 {
        self.outgoing_neighbors.len() as u64
    }

    fn scan(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt> {
        let budget = budget.validate()?;
        validate_range(self, range)?;
        let mut receipt = GraphReadReceipt::default();
        for primary in range.first..=range.last {
            let neighbors = adjacency(self, direction, primary)?;
            validate_neighbors(neighbors, range)?;
            if neighbors.is_empty() {
                continue;
            }
            charge_neighbors(&mut receipt, neighbors.len(), budget)?;
            receipt.adjacency_slices = add(receipt.adjacency_slices, 1)?;
            visitor.visit(AdjacencySlice {
                primary,
                neighbors,
                continues_from_previous: false,
                continues_to_next: false,
            })?;
        }
        Ok(receipt)
    }

    fn neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinal: u32,
        budget: GraphReadBudget,
    ) -> Result<GraphNeighborBatch> {
        let budget = budget.validate()?;
        validate_range(self, range)?;
        if !range.contains(ordinal) {
            return Err(invalid("graph neighbor ordinal is outside tenant range"));
        }
        let neighbors = adjacency(self, direction, ordinal)?;
        validate_neighbors(neighbors, range)?;
        let mut receipt = GraphReadReceipt::default();
        charge_neighbors(&mut receipt, neighbors.len(), budget)?;
        receipt.adjacency_slices = u64::from(!neighbors.is_empty());
        Ok(GraphNeighborBatch {
            neighbors: neighbors.to_vec(),
            receipt,
        })
    }

    fn scan_neighbors(
        &self,
        direction: GraphDirection,
        range: GraphOrdinalRange,
        ordinals: &[u32],
        budget: GraphReadBudget,
        visitor: &mut dyn AdjacencyVisitor,
    ) -> Result<GraphReadReceipt> {
        let budget = budget.validate()?;
        validate_range(self, range)?;
        validate_ordinals(range, ordinals)?;
        let mut receipt = GraphReadReceipt::default();
        for primary in ordinals {
            let neighbors = adjacency(self, direction, *primary)?;
            validate_neighbors(neighbors, range)?;
            if neighbors.is_empty() {
                continue;
            }
            charge_neighbors(&mut receipt, neighbors.len(), budget)?;
            receipt.adjacency_slices = add(receipt.adjacency_slices, 1)?;
            visitor.visit(AdjacencySlice {
                primary: *primary,
                neighbors,
                continues_from_previous: false,
                continues_to_next: false,
            })?;
        }
        Ok(receipt)
    }
}

fn adjacency(graph: &GraphProjection, direction: GraphDirection, ordinal: u32) -> Result<&[u32]> {
    match direction {
        GraphDirection::Outgoing => graph.outgoing(ordinal),
        GraphDirection::Incoming => graph.incoming(ordinal),
    }
}

fn validate_range(graph: &GraphProjection, range: GraphOrdinalRange) -> Result<()> {
    GraphOrdinalRange::new(range.first, range.last)?;
    if u64::from(range.last) >= graph.vertices.len() as u64 {
        return Err(invalid("graph ordinal range exceeds vertex count"));
    }
    Ok(())
}

fn validate_neighbors(neighbors: &[u32], range: GraphOrdinalRange) -> Result<()> {
    if neighbors.iter().any(|neighbor| !range.contains(*neighbor)) {
        return Err(invalid("graph edge crosses the tenant ordinal range"));
    }
    Ok(())
}

fn validate_ordinals(range: GraphOrdinalRange, ordinals: &[u32]) -> Result<()> {
    if ordinals.iter().any(|ordinal| !range.contains(*ordinal))
        || ordinals.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid(
            "graph neighbor ordinals must be unique, increasing and inside the range",
        ));
    }
    Ok(())
}

fn charge_neighbors(
    receipt: &mut GraphReadReceipt,
    edges: usize,
    budget: GraphReadBudget,
) -> Result<()> {
    let edges = edges as u64;
    receipt.decoded_edges = add(receipt.decoded_edges, edges)?;
    receipt.matched_edges = add(receipt.matched_edges, edges)?;
    receipt.decoded_bytes = add(receipt.decoded_bytes, mul(edges, 4)?)?;
    if receipt.decoded_edges > budget.maximum_edges
        || receipt.decoded_bytes > budget.maximum_decoded_bytes
    {
        return Err(limit("graph adjacency exceeds read budget"));
    }
    Ok(())
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("graph read receipt overflow"))
}

fn mul(left: u64, right: u64) -> Result<u64> {
    left.checked_mul(right)
        .ok_or_else(|| limit("graph read receipt overflow"))
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_GRAPH_ACCESS", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ACCESS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use cognivium_types::{ResourceId, TenantId};

    use super::*;
    use crate::GraphVertex;

    fn vertex(tenant: &str, id: &str) -> GraphVertex {
        GraphVertex {
            tenant: TenantId::parse(tenant).unwrap(),
            id: ResourceId::parse(id).unwrap(),
        }
    }

    fn graph() -> GraphProjection {
        GraphProjection {
            vertices: vec![
                vertex("a", "a0"),
                vertex("a", "a1"),
                vertex("b", "b0"),
                vertex("b", "b1"),
            ],
            outgoing_offsets: vec![0, 1, 1, 2, 2],
            outgoing_neighbors: vec![1, 3],
            incoming_offsets: vec![0, 0, 1, 1, 2],
            incoming_neighbors: vec![0, 2],
        }
    }

    #[derive(Debug, Default)]
    struct Collect(Vec<(u32, Vec<u32>)>);

    impl AdjacencyVisitor for Collect {
        fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
            self.0.push((slice.primary, slice.neighbors.to_vec()));
            Ok(())
        }
    }

    fn budget(edges: u64) -> GraphReadBudget {
        GraphReadBudget {
            maximum_io_units: 1,
            maximum_decoded_bytes: edges * 4,
            maximum_edges: edges,
        }
    }

    #[test]
    fn memory_oracle_scans_one_tenant_and_reports_exact_work() {
        let graph = graph();
        graph.verify().unwrap();
        let range = GraphOrdinalRange::new(0, 1).unwrap();
        let mut output = Collect::default();
        let receipt = graph
            .scan(GraphDirection::Outgoing, range, budget(1), &mut output)
            .unwrap();
        assert_eq!(output.0, vec![(0, vec![1])]);
        assert_eq!(receipt.matched_edges, 1);
        assert_eq!(receipt.backend_reads, 0);
        assert_eq!(
            graph
                .neighbors(GraphDirection::Incoming, range, 1, budget(1))
                .unwrap()
                .neighbors,
            vec![0]
        );

        let mut sparse = Collect::default();
        let receipt = graph
            .scan_neighbors(
                GraphDirection::Outgoing,
                GraphOrdinalRange::new(0, 3).unwrap(),
                &[0, 1, 3],
                budget(1),
                &mut sparse,
            )
            .unwrap();
        assert_eq!(sparse.0, vec![(0, vec![1])]);
        assert_eq!(receipt.matched_edges, 1);
    }

    #[test]
    fn memory_oracle_rejects_cross_tenant_edges_and_exact_budget_minus_one() {
        let mut damaged = graph();
        damaged.outgoing_offsets = vec![0, 2, 2, 3, 3];
        damaged.outgoing_neighbors = vec![1, 2, 3];
        let range = GraphOrdinalRange::new(0, 1).unwrap();
        assert!(
            damaged
                .scan(
                    GraphDirection::Outgoing,
                    range,
                    budget(2),
                    &mut Collect::default(),
                )
                .is_err()
        );

        let graph = graph();
        assert!(
            graph
                .scan(
                    GraphDirection::Outgoing,
                    range,
                    GraphReadBudget {
                        maximum_decoded_bytes: 3,
                        ..budget(1)
                    },
                    &mut Collect::default(),
                )
                .is_err()
        );
        assert!(
            graph
                .scan_neighbors(
                    GraphDirection::Outgoing,
                    GraphOrdinalRange::new(0, 3).unwrap(),
                    &[1, 1],
                    budget(1),
                    &mut Collect::default(),
                )
                .is_err()
        );
    }
}
