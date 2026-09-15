use std::mem::size_of;

use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphOrdinalRange,
    GraphReadReceipt,
};

use super::scratch::{add_bytes, bytes, ensure_scratch};
use super::{
    AdjacencyOrder, DiskAlgorithmBudget, enforce_graph_budget, invalid, limit,
    remaining_graph_budget,
};

#[derive(Debug)]
struct MaterializedRow {
    ordinal: u32,
    neighbors: Vec<u32>,
}

#[derive(Debug)]
pub(super) struct MaterializedAdjacency {
    rows: Vec<MaterializedRow>,
}

impl MaterializedAdjacency {
    fn new(ordinals: &[u32]) -> Result<Self> {
        let mut rows = Vec::new();
        rows.try_reserve_exact(ordinals.len())
            .map_err(|_| limit("materialized adjacency row allocation failed"))?;
        rows.extend(ordinals.iter().map(|ordinal| MaterializedRow {
            ordinal: *ordinal,
            neighbors: Vec::new(),
        }));
        Ok(Self { rows })
    }

    pub(super) fn require(&self, ordinal: u32) -> Result<&[u32]> {
        let index = self
            .rows
            .binary_search_by_key(&ordinal, |row| row.ordinal)
            .map_err(|_| invalid("requested ordinal is absent from materialized adjacency"))?;
        Ok(&self.rows[index].neighbors)
    }

    pub(super) fn resident_bytes(&self) -> Result<u64> {
        let metadata = bytes(
            self.rows.capacity(),
            size_of::<MaterializedRow>(),
            "materialized adjacency metadata overflow",
        )?;
        self.rows.iter().try_fold(metadata, |total, row| {
            add_bytes(
                total,
                bytes(
                    row.neighbors.capacity(),
                    size_of::<u32>(),
                    "materialized adjacency capacity overflow",
                )?,
            )
        })
    }

    fn canonicalize_sets(&mut self) {
        for row in &mut self.rows {
            row.neighbors.sort_unstable();
            row.neighbors.dedup();
        }
    }
}

#[derive(Debug)]
struct MaterializingVisitor<'a> {
    range: GraphOrdinalRange,
    rows: &'a mut MaterializedAdjacency,
    order: AdjacencyOrder,
    fixed_bytes: u64,
    maximum_scratch_bytes: u64,
    peak_bytes: u64,
}

impl MaterializingVisitor<'_> {
    fn reset_order(&mut self) -> Result<()> {
        self.order.finish()?;
        self.order = AdjacencyOrder::default();
        Ok(())
    }

    fn finish(&self) -> Result<()> {
        self.order.finish()
    }

    fn observe_resident(&mut self) -> Result<()> {
        let resident = add_bytes(self.fixed_bytes, self.rows.resident_bytes()?)?;
        ensure_scratch(resident, self.maximum_scratch_bytes)?;
        self.peak_bytes = self.peak_bytes.max(resident);
        Ok(())
    }
}

impl AdjacencyVisitor for MaterializingVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let index = self
            .rows
            .rows
            .binary_search_by_key(&slice.primary, |row| row.ordinal)
            .map_err(|_| invalid("sparse graph access returned an unrequested ordinal"))?;
        let row = &self.rows.rows[index];
        let required = row
            .neighbors
            .len()
            .checked_add(slice.neighbors.len())
            .ok_or_else(|| limit("materialized adjacency length overflow"))?;
        let prospective = row.neighbors.capacity().max(required);
        let current = self.rows.resident_bytes()?;
        let current_row = bytes(
            row.neighbors.capacity(),
            size_of::<u32>(),
            "materialized adjacency capacity overflow",
        )?;
        let prospective_row = bytes(
            prospective,
            size_of::<u32>(),
            "materialized adjacency capacity overflow",
        )?;
        let projected = add_bytes(
            self.fixed_bytes,
            add_bytes(
                current
                    .checked_sub(current_row)
                    .ok_or_else(|| limit("materialized scratch accounting underflow"))?,
                prospective_row,
            )?,
        )?;
        ensure_scratch(projected, self.maximum_scratch_bytes)?;
        self.rows.rows[index]
            .neighbors
            .try_reserve_exact(slice.neighbors.len())
            .map_err(|_| limit("materialized adjacency allocation failed"))?;
        self.rows.rows[index]
            .neighbors
            .extend_from_slice(slice.neighbors);
        self.observe_resident()
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_materialized(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    ordinals: &[u32],
    directions: &[GraphDirection],
    canonicalize_set: bool,
    budget: DiskAlgorithmBudget,
    fixed_bytes: u64,
    graph_receipt: &mut GraphReadReceipt,
    scratch_peak: &mut u64,
) -> Result<MaterializedAdjacency> {
    let mut rows = MaterializedAdjacency::new(ordinals)?;
    let initial = add_bytes(fixed_bytes, rows.resident_bytes()?)?;
    ensure_scratch(initial, budget.maximum_scratch_bytes)?;
    let collector_peak = {
        let mut collector = MaterializingVisitor {
            range,
            rows: &mut rows,
            order: AdjacencyOrder::default(),
            fixed_bytes,
            maximum_scratch_bytes: budget.maximum_scratch_bytes,
            peak_bytes: initial,
        };
        for direction in directions {
            let receipt = graph.scan_neighbors(
                *direction,
                range,
                ordinals,
                remaining_graph_budget(budget.graph, *graph_receipt)?,
                &mut collector,
            )?;
            collector.reset_order()?;
            *graph_receipt = graph_receipt.checked_add(receipt)?;
            enforce_graph_budget(budget.graph, *graph_receipt)?;
        }
        collector.finish()?;
        collector.peak_bytes
    };
    *scratch_peak = (*scratch_peak).max(collector_peak);
    if canonicalize_set {
        rows.canonicalize_sets();
    }
    Ok(rows)
}
