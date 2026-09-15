use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphOrdinalRange,
    GraphReadReceipt,
};

use super::scratch::{add_bytes, ensure_scratch};
use super::{AdjacencyOrder, DiskAlgorithmBudget, corrupt, invalid, limit, remaining_graph_budget};

const MAXIMUM_BATCH_VERTICES: u32 = 65_536;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct RefinementReceipt {
    pub(crate) graph: GraphReadReceipt,
    pub(crate) components: u32,
    pub(crate) scratch_admission_bytes: u64,
    pub(crate) scratch_peak_bytes: u64,
}

pub(crate) fn leiden_refine(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    partition: &[u32],
    maximum_batch_vertices: u32,
    budget: DiskAlgorithmBudget,
) -> Result<(Vec<u32>, RefinementReceipt)> {
    let budget = budget.validate()?;
    GraphOrdinalRange::new(range.first, range.last)?;
    let vertices = range
        .last
        .checked_sub(range.first)
        .and_then(|difference| difference.checked_add(1))
        .ok_or_else(|| limit("Leiden refinement vertex count overflow"))?;
    if u64::from(range.last) >= graph.vertex_count()
        || partition.len() != vertices as usize
        || partition.iter().any(|community| *community >= vertices)
        || maximum_batch_vertices == 0
        || maximum_batch_vertices > MAXIMUM_BATCH_VERTICES
    {
        return Err(invalid("Leiden refinement input is invalid"));
    }
    let batch = maximum_batch_vertices.min(vertices);
    let admission = planned_scratch(vertices, batch)?;
    ensure_scratch(admission, budget.maximum_scratch_bytes)?;

    let (refined, first, component_count, first_peak) =
        components(graph, range, partition, batch, budget.graph, admission)?;
    let remaining = remaining_graph_budget(budget.graph, first)?;
    let (verified, second, verified_components, second_peak) =
        components(graph, range, &refined, batch, remaining, admission)?;
    if verified != refined || verified_components != component_count {
        return Err(corrupt(
            "Leiden independent connectivity verification differs",
        ));
    }
    let graph = first.checked_add(second)?;
    let retained_refined = u64::try_from(refined.capacity())
        .ok()
        .and_then(|capacity| capacity.checked_mul(4))
        .ok_or_else(|| limit("Leiden retained refinement bytes overflow"))?;
    let verified_peak = add_bytes(retained_refined, second_peak)?;
    Ok((
        refined,
        RefinementReceipt {
            graph,
            components: component_count,
            scratch_admission_bytes: admission,
            scratch_peak_bytes: first_peak.max(verified_peak),
        },
    ))
}

fn components(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    partition: &[u32],
    maximum_batch_vertices: u32,
    budget: cognivium_graph_analytics_api::GraphReadBudget,
    admission: u64,
) -> Result<(Vec<u32>, GraphReadReceipt, u32, u64)> {
    let vertices = partition.len();
    let mut labels = filled_u32(vertices, u32::MAX, "Leiden label allocation failed")?;
    let mut frontier = reserved_u32(vertices, "Leiden frontier allocation failed")?;
    let mut next = reserved_u32(vertices, "Leiden next frontier allocation failed")?;
    let mut sorted = reserved_u32(
        maximum_batch_vertices as usize,
        "Leiden sorted batch allocation failed",
    )?;
    let mut globals = reserved_u32(
        maximum_batch_vertices as usize,
        "Leiden global batch allocation failed",
    )?;
    let mut read = GraphReadReceipt::default();
    let mut component_count = 0_u32;
    let mut peak = resident_bytes(&labels, &frontier, &next, &sorted, &globals)?;
    if peak > admission {
        return Err(limit("Leiden observed scratch exceeds admission"));
    }

    for start in 0..vertices {
        if labels[start] != u32::MAX {
            continue;
        }
        let label = u32::try_from(start).map_err(|_| limit("Leiden label exceeds u32"))?;
        let community = partition[start];
        labels[start] = label;
        component_count = component_count
            .checked_add(1)
            .ok_or_else(|| limit("Leiden component count overflow"))?;
        frontier.clear();
        frontier.push(label);
        while !frontier.is_empty() {
            next.clear();
            for batch in frontier.chunks(maximum_batch_vertices as usize) {
                sorted.clear();
                sorted.extend_from_slice(batch);
                sorted.sort_unstable();
                globals.clear();
                for local in &sorted {
                    globals.push(
                        range
                            .first
                            .checked_add(*local)
                            .ok_or_else(|| limit("Leiden global ordinal overflow"))?,
                    );
                }
                for direction in [GraphDirection::Outgoing, GraphDirection::Incoming] {
                    let mut visitor = ComponentVisitor {
                        range,
                        vertices: partition.len() as u32,
                        community,
                        label,
                        partition,
                        labels: &mut labels,
                        next: &mut next,
                        order: AdjacencyOrder::default(),
                        edges: 0,
                    };
                    let observed = graph.scan_neighbors(
                        direction,
                        range,
                        &globals,
                        remaining_graph_budget(budget, read)?,
                        &mut visitor,
                    )?;
                    visitor.order.finish()?;
                    if observed.matched_edges != visitor.edges {
                        return Err(corrupt("Leiden adjacency receipt differs"));
                    }
                    read = read.checked_add(observed)?;
                }
                peak = peak.max(resident_bytes(
                    &labels, &frontier, &next, &sorted, &globals,
                )?);
                if peak > admission {
                    return Err(limit("Leiden observed scratch exceeds admission"));
                }
            }
            std::mem::swap(&mut frontier, &mut next);
        }
    }
    Ok((labels, read, component_count, peak))
}

#[derive(Debug)]
struct ComponentVisitor<'a> {
    range: GraphOrdinalRange,
    vertices: u32,
    community: u32,
    label: u32,
    partition: &'a [u32],
    labels: &'a mut [u32],
    next: &'a mut Vec<u32>,
    order: AdjacencyOrder,
    edges: u64,
}

impl AdjacencyVisitor for ComponentVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        for global in slice.neighbors {
            let local = global
                .checked_sub(self.range.first)
                .ok_or_else(|| corrupt("Leiden neighbor underflows tenant range"))?;
            if local >= self.vertices {
                return Err(corrupt("Leiden neighbor exceeds tenant range"));
            }
            self.edges = self
                .edges
                .checked_add(1)
                .ok_or_else(|| limit("Leiden decoded edge count overflow"))?;
            let index = local as usize;
            if self.partition[index] == self.community && self.labels[index] == u32::MAX {
                self.labels[index] = self.label;
                self.next.push(local);
            }
        }
        Ok(())
    }
}

fn planned_scratch(vertices: u32, batch: u32) -> Result<u64> {
    let vertex_bytes = u64::from(vertices)
        .checked_mul(16)
        .ok_or_else(|| limit("Leiden vertex scratch plan overflow"))?;
    let batch_bytes = u64::from(batch)
        .checked_mul(8)
        .ok_or_else(|| limit("Leiden batch scratch plan overflow"))?;
    add_bytes(vertex_bytes, batch_bytes)
}

fn resident_bytes(
    labels: &Vec<u32>,
    frontier: &Vec<u32>,
    next: &Vec<u32>,
    sorted: &Vec<u32>,
    globals: &Vec<u32>,
) -> Result<u64> {
    [labels, frontier, next, sorted, globals]
        .into_iter()
        .try_fold(0_u64, |total, values| {
            let bytes = u64::try_from(values.capacity())
                .ok()
                .and_then(|capacity| capacity.checked_mul(4))
                .ok_or_else(|| limit("Leiden resident bytes overflow"))?;
            add_bytes(total, bytes)
        })
}

fn filled_u32(length: usize, value: u32, message: &str) -> Result<Vec<u32>> {
    let mut output = reserved_u32(length, message)?;
    output.resize(length, value);
    Ok(output)
}

fn reserved_u32(length: usize, message: &str) -> Result<Vec<u32>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use cognivium_graph_analytics_api::{GraphProjection, GraphVertex};
    use cognivium_types::{ResourceId, TenantId};

    use super::*;

    fn graph() -> GraphProjection {
        let tenant = TenantId::parse("tenant").unwrap();
        let mut outgoing = vec![Vec::new(); 5];
        let mut incoming = vec![Vec::new(); 5];
        for (source, destination) in [(0_usize, 1_usize), (2, 3)] {
            outgoing[source].push(destination as u32);
            incoming[destination].push(source as u32);
        }
        GraphProjection {
            vertices: (0..5)
                .map(|ordinal| GraphVertex {
                    tenant: tenant.clone(),
                    id: ResourceId::parse(format!("v{ordinal}")).unwrap(),
                })
                .collect(),
            outgoing_offsets: offsets(&outgoing),
            outgoing_neighbors: outgoing.into_iter().flatten().collect(),
            incoming_offsets: offsets(&incoming),
            incoming_neighbors: incoming.into_iter().flatten().collect(),
        }
    }

    fn offsets(rows: &[Vec<u32>]) -> Vec<u64> {
        let mut output = vec![0_u64];
        for row in rows {
            output.push(output.last().copied().unwrap() + row.len() as u64);
        }
        output
    }

    fn budget(scratch: u64) -> DiskAlgorithmBudget {
        DiskAlgorithmBudget {
            graph: cognivium_graph_analytics_api::GraphReadBudget {
                maximum_io_units: 10_000,
                maximum_decoded_bytes: 10_000,
                maximum_edges: 10_000,
            },
            maximum_scratch_bytes: scratch,
        }
    }

    #[test]
    fn disconnected_louvain_community_is_split_and_independently_rechecked() {
        let graph = graph();
        graph.verify().unwrap();
        let admission = planned_scratch(5, 2).unwrap();
        assert!(
            leiden_refine(
                &graph,
                GraphOrdinalRange::new(0, 4).unwrap(),
                &[0, 0, 0, 0, 0],
                2,
                budget(admission - 1),
            )
            .is_err()
        );
        let (refined, receipt) = leiden_refine(
            &graph,
            GraphOrdinalRange::new(0, 4).unwrap(),
            &[0, 0, 0, 0, 0],
            2,
            budget(admission),
        )
        .unwrap();
        assert_eq!(refined, vec![0, 0, 2, 2, 4]);
        assert_eq!(receipt.components, 3);
        assert_eq!(receipt.scratch_admission_bytes, admission);
        assert!(receipt.scratch_peak_bytes <= admission);
        assert_eq!(receipt.graph.decoded_edges, 8);
    }
}
