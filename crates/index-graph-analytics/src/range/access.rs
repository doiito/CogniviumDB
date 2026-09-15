use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphNeighborBatch,
    GraphOrdinalRange, GraphReadBudget, GraphReadReceipt,
};

use super::topology::{
    TopologyAdjacencyVisitor, TopologyRangeReader, TopologyReadBudget, TopologyReadReceipt,
};
use crate::format_v2::topology::Direction;

impl GraphAccess for TopologyRangeReader {
    fn vertex_count(&self) -> u64 {
        self.root().vertices
    }

    fn edge_count(&self) -> u64 {
        self.root().edges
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
        let mut adapter = AccessVisitor {
            range,
            slices: 0,
            visitor,
        };
        let receipt = self.scan_primary_range(
            map_direction(direction),
            range.first,
            range.last,
            map_budget(budget),
            &mut adapter,
        )?;
        Ok(map_receipt(receipt, adapter.slices))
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
        let (neighbors, receipt) =
            self.read_neighbors(map_direction(direction), ordinal, map_budget(budget))?;
        if neighbors.iter().any(|neighbor| !range.contains(*neighbor)) {
            return Err(invalid("graph edge crosses the tenant ordinal range"));
        }
        let slices = u64::from(!neighbors.is_empty());
        Ok(GraphNeighborBatch {
            neighbors,
            receipt: map_receipt(receipt, slices),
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
        if ordinals.iter().any(|ordinal| !range.contains(*ordinal))
            || ordinals.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid(
                "graph neighbor ordinals must be unique, increasing and inside the range",
            ));
        }
        let mut adapter = AccessVisitor {
            range,
            slices: 0,
            visitor,
        };
        let receipt = self.scan_sparse(
            map_direction(direction),
            ordinals,
            map_budget(budget),
            &mut adapter,
        )?;
        Ok(map_receipt(receipt, adapter.slices))
    }
}

#[derive(Debug)]
struct AccessVisitor<'a> {
    range: GraphOrdinalRange,
    slices: u64,
    visitor: &'a mut dyn AdjacencyVisitor,
}

impl TopologyAdjacencyVisitor for AccessVisitor<'_> {
    fn visit(
        &mut self,
        primary: u32,
        neighbors: &[u32],
        continues_from_previous: bool,
        continues_to_next: bool,
    ) -> Result<()> {
        if !self.range.contains(primary)
            || neighbors
                .iter()
                .any(|neighbor| !self.range.contains(*neighbor))
        {
            return Err(invalid("graph adjacency slice crosses tenant range"));
        }
        self.slices = self
            .slices
            .checked_add(1)
            .ok_or_else(|| limit("graph adjacency slice count overflow"))?;
        self.visitor.visit(AdjacencySlice {
            primary,
            neighbors,
            continues_from_previous,
            continues_to_next,
        })
    }
}

fn map_direction(direction: GraphDirection) -> Direction {
    match direction {
        GraphDirection::Outgoing => Direction::Forward,
        GraphDirection::Incoming => Direction::Reverse,
    }
}

fn map_budget(budget: GraphReadBudget) -> TopologyReadBudget {
    TopologyReadBudget {
        maximum_pages: budget.maximum_io_units,
        maximum_decoded_bytes: budget.maximum_decoded_bytes,
        maximum_edges: budget.maximum_edges,
    }
}

fn map_receipt(receipt: TopologyReadReceipt, slices: u64) -> GraphReadReceipt {
    GraphReadReceipt {
        adjacency_slices: slices,
        decoded_edges: receipt.file.records,
        matched_edges: receipt.matched_edges,
        decoded_bytes: receipt.file.decoded_page_bytes,
        checked_io_units: receipt.file.checked_pages,
        backend_reads: receipt.file.range.backend_reads,
        backend_bytes: receipt.file.range.backend_bytes,
    }
}

fn validate_range(reader: &TopologyRangeReader, range: GraphOrdinalRange) -> Result<()> {
    GraphOrdinalRange::new(range.first, range.last)?;
    if u64::from(range.last) >= reader.root().vertices {
        return Err(invalid("graph ordinal range exceeds vertex count"));
    }
    Ok(())
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("INVALID_GRAPH_ACCESS", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ACCESS_LIMIT", message)
}
