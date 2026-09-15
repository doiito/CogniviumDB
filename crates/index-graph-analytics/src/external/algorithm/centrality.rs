use std::mem::size_of;

use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    CentralityKind, CentralityMode, GraphAccess, GraphDirection, GraphOrdinalRange,
    GraphReadReceipt, ResultSink, ResultStreamDeclaration, ResultStreamKind, Score,
};
use cognivium_types::TenantId;

use super::materialized::load_materialized;
use super::scratch::{add_bytes, ensure_scratch, vector_bytes};
use super::{DiskAlgorithmBudget, DiskAlgorithmReceipt, invalid, limit, local_ordinal};

const SAMPLE_SALT: u64 = 0x4345_4e54_5241_4c49;

#[derive(Debug, Clone, Copy)]
pub(crate) struct CentralityTask<'a> {
    pub(crate) tenant: &'a TenantId,
    pub(crate) range: GraphOrdinalRange,
    pub(crate) job_id: &'a str,
    pub(crate) kind: CentralityKind,
    pub(crate) mode: CentralityMode,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct CentralityReceipt {
    pub(crate) work: DiskAlgorithmReceipt,
    pub(crate) sources: u32,
}

pub(crate) fn centrality(
    graph: &dyn GraphAccess,
    task: CentralityTask<'_>,
    sink: &mut dyn ResultSink,
    budget: DiskAlgorithmBudget,
) -> Result<CentralityReceipt> {
    let budget = budget.validate()?;
    let length = validate_task(graph, task)?;
    ensure_scratch(
        capacity_bytes(length, size_of::<u32>())?,
        budget.maximum_scratch_bytes,
    )?;
    let sources = source_ordinals(task.range, length, task.mode)?;
    let source_bytes = vector_bytes(&sources)?;
    let (scores, graph_receipt, scratch_peak) = match task.kind {
        CentralityKind::HarmonicCloseness => {
            harmonic(graph, task.range, &sources, source_bytes, budget)?
        }
        CentralityKind::Betweenness => {
            betweenness(graph, task.range, &sources, source_bytes, budget)?
        }
        _ => return Err(invalid("disk BFS centrality kind is unsupported")),
    };
    let declaration = ResultStreamDeclaration {
        job_id: task.job_id.to_owned(),
        tenant: task.tenant.clone(),
        kind: ResultStreamKind::VertexScore,
        tenant_range: task.range,
        expected_rows: length as u64,
    };
    sink.begin_stream(&declaration)?;
    for (local, value) in scores.into_iter().enumerate() {
        let ordinal = global_ordinal(task.range, local)?;
        sink.emit_score(task.job_id, task.tenant, Score { ordinal, value })?;
    }
    sink.end_stream()?;
    Ok(CentralityReceipt {
        work: DiskAlgorithmReceipt {
            graph: graph_receipt,
            output_rows: length as u64,
            scratch_peak_bytes: scratch_peak,
        },
        sources: u32::try_from(sources.len())
            .map_err(|_| limit("centrality source count exceeds u32"))?,
    })
}

fn validate_task(graph: &dyn GraphAccess, task: CentralityTask<'_>) -> Result<usize> {
    GraphOrdinalRange::new(task.range.first, task.range.last)?;
    if u64::from(task.range.last) >= graph.vertex_count() {
        return Err(invalid("centrality range exceeds graph vertex count"));
    }
    match (task.kind, task.mode) {
        (CentralityKind::HarmonicCloseness, CentralityMode::Exact)
        | (CentralityKind::Betweenness, CentralityMode::Exact) => {}
        (
            CentralityKind::Betweenness,
            CentralityMode::Sampled {
                sample_count: 1.., ..
            },
        ) => {}
        _ => return Err(invalid("centrality kind and mode combination is invalid")),
    }
    usize::try_from(u64::from(task.range.last - task.range.first) + 1)
        .map_err(|_| limit("centrality vertex count exceeds address space"))
}

fn source_ordinals(
    range: GraphOrdinalRange,
    length: usize,
    mode: CentralityMode,
) -> Result<Vec<u32>> {
    let source_limit = match mode {
        CentralityMode::Exact => length,
        CentralityMode::Sampled { sample_count, .. } => usize::try_from(sample_count)
            .unwrap_or(usize::MAX)
            .min(length),
    };
    let mut locals = Vec::new();
    locals
        .try_reserve_exact(length)
        .map_err(|_| limit("centrality source allocation failed"))?;
    for local in 0..length {
        locals
            .push(u32::try_from(local).map_err(|_| limit("centrality local ordinal exceeds u32"))?);
    }
    if let CentralityMode::Sampled { seed, .. } = mode {
        locals.sort_unstable_by_key(|local| {
            (splitmix64(u64::from(*local) ^ seed ^ SAMPLE_SALT), *local)
        });
        locals.truncate(source_limit);
    }
    for local in &mut locals {
        *local = range
            .first
            .checked_add(*local)
            .ok_or_else(|| limit("centrality source ordinal overflow"))?;
    }
    Ok(locals)
}

fn harmonic(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    sources: &[u32],
    source_bytes: u64,
    budget: DiskAlgorithmBudget,
) -> Result<(Vec<f64>, GraphReadReceipt, u64)> {
    let length = usize::try_from(u64::from(range.last - range.first) + 1)
        .map_err(|_| limit("harmonic vertex count exceeds address space"))?;
    ensure_scratch(
        planned_harmonic_bytes(length, graph.edge_count())?,
        budget.maximum_scratch_bytes,
    )?;
    let mut scores = filled_f64(length, 0.0, "harmonic score allocation failed")?;
    let mut distances = filled_u32(length, u32::MAX, "harmonic distance allocation failed")?;
    let mut frontier = reserved_u32(length, "harmonic frontier allocation failed")?;
    let mut next = reserved_u32(length, "harmonic next frontier allocation failed")?;
    let mut sorted = reserved_u32(length, "harmonic sorted frontier allocation failed")?;
    let fixed = harmonic_fixed_bytes(&scores, &distances, &frontier, &next, &sorted, source_bytes)?;
    ensure_scratch(fixed, budget.maximum_scratch_bytes)?;
    let mut scratch_peak = fixed;
    let mut graph_receipt = GraphReadReceipt::default();
    let denominator = length.saturating_sub(1) as f64;
    for source in sources {
        distances.fill(u32::MAX);
        frontier.clear();
        next.clear();
        let source_local = local_ordinal(range, *source)?;
        distances[source_local] = 0;
        frontier.push(*source);
        while !frontier.is_empty() {
            sorted.clear();
            sorted.extend_from_slice(&frontier);
            sorted.sort_unstable();
            let rows = load_materialized(
                graph,
                range,
                &sorted,
                &[GraphDirection::Outgoing],
                false,
                budget,
                fixed,
                &mut graph_receipt,
                &mut scratch_peak,
            )?;
            next.clear();
            for vertex in &frontier {
                let vertex_local = local_ordinal(range, *vertex)?;
                let next_distance = distances[vertex_local]
                    .checked_add(1)
                    .ok_or_else(|| limit("harmonic distance overflow"))?;
                for neighbor in rows.require(*vertex)? {
                    let neighbor_local = local_ordinal(range, *neighbor)?;
                    if distances[neighbor_local] == u32::MAX {
                        distances[neighbor_local] = next_distance;
                        next.push(*neighbor);
                    }
                }
            }
            std::mem::swap(&mut frontier, &mut next);
        }
        let reciprocal_sum = distances
            .iter()
            .filter(|distance| **distance != 0 && **distance != u32::MAX)
            .map(|distance| 1.0 / f64::from(*distance))
            .sum::<f64>();
        scores[source_local] = if denominator == 0.0 {
            0.0
        } else {
            finite(reciprocal_sum / denominator)?
        };
    }
    Ok((scores, graph_receipt, scratch_peak))
}

fn betweenness(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    sources: &[u32],
    source_bytes: u64,
    budget: DiskAlgorithmBudget,
) -> Result<(Vec<f64>, GraphReadReceipt, u64)> {
    let length = usize::try_from(u64::from(range.last - range.first) + 1)
        .map_err(|_| limit("betweenness vertex count exceeds address space"))?;
    ensure_scratch(
        planned_betweenness_bytes(length, graph.edge_count())?,
        budget.maximum_scratch_bytes,
    )?;
    let mut scores = filled_f64(length, 0.0, "betweenness score allocation failed")?;
    let mut predecessors = predecessor_rows(length)?;
    let mut paths = filled_f64(length, 0.0, "betweenness path allocation failed")?;
    let mut distances = filled_i64(length, -1, "betweenness distance allocation failed")?;
    let mut dependency = filled_f64(length, 0.0, "betweenness dependency allocation failed")?;
    let mut frontier = reserved_u32(length, "betweenness frontier allocation failed")?;
    let mut next = reserved_u32(length, "betweenness next frontier allocation failed")?;
    let mut sorted = reserved_u32(length, "betweenness sorted frontier allocation failed")?;
    let mut stack = reserved_u32(length, "betweenness stack allocation failed")?;
    let base = betweenness_base_bytes(
        &scores,
        &predecessors,
        &paths,
        &distances,
        &dependency,
        &frontier,
        &next,
        &sorted,
        &stack,
        source_bytes,
    )?;
    ensure_scratch(base, budget.maximum_scratch_bytes)?;
    let mut predecessor_capacity = predecessor_capacity_bytes(&predecessors)?;
    let mut scratch_peak = add_bytes(base, predecessor_capacity)?;
    ensure_scratch(scratch_peak, budget.maximum_scratch_bytes)?;
    let mut graph_receipt = GraphReadReceipt::default();
    let scale = length as f64 / sources.len() as f64;
    for source in sources {
        for values in &mut predecessors {
            values.clear();
        }
        paths.fill(0.0);
        distances.fill(-1);
        dependency.fill(0.0);
        frontier.clear();
        next.clear();
        stack.clear();
        let source_local = local_ordinal(range, *source)?;
        paths[source_local] = 1.0;
        distances[source_local] = 0;
        frontier.push(*source);
        while !frontier.is_empty() {
            stack.extend_from_slice(&frontier);
            sorted.clear();
            sorted.extend_from_slice(&frontier);
            sorted.sort_unstable();
            let fixed = add_bytes(base, predecessor_capacity)?;
            let rows = load_materialized(
                graph,
                range,
                &sorted,
                &[GraphDirection::Outgoing],
                false,
                budget,
                fixed,
                &mut graph_receipt,
                &mut scratch_peak,
            )?;
            let adjacency_bytes = rows.resident_bytes()?;
            next.clear();
            for vertex in &frontier {
                let vertex_local = local_ordinal(range, *vertex)?;
                let next_distance = distances[vertex_local]
                    .checked_add(1)
                    .ok_or_else(|| limit("betweenness distance overflow"))?;
                for neighbor in rows.require(*vertex)? {
                    let neighbor_local = local_ordinal(range, *neighbor)?;
                    if distances[neighbor_local] < 0 {
                        distances[neighbor_local] = next_distance;
                        next.push(*neighbor);
                    }
                    if distances[neighbor_local] == next_distance {
                        paths[neighbor_local] =
                            finite(paths[neighbor_local] + paths[vertex_local])?;
                        push_predecessor(
                            &mut predecessors,
                            neighbor_local,
                            u32::try_from(vertex_local)
                                .map_err(|_| limit("predecessor ordinal exceeds u32"))?,
                            base,
                            adjacency_bytes,
                            budget.maximum_scratch_bytes,
                            &mut predecessor_capacity,
                            &mut scratch_peak,
                        )?;
                    }
                }
            }
            std::mem::swap(&mut frontier, &mut next);
        }
        while let Some(vertex) = stack.pop() {
            let local = local_ordinal(range, vertex)?;
            if paths[local] > 0.0 {
                for predecessor in &predecessors[local] {
                    let predecessor = *predecessor as usize;
                    let contribution =
                        paths[predecessor] / paths[local] * (1.0 + dependency[local]);
                    dependency[predecessor] = finite(dependency[predecessor] + contribution)?;
                }
            }
            if local != source_local {
                scores[local] = finite(scores[local] + dependency[local] * scale)?;
            }
        }
    }
    Ok((scores, graph_receipt, scratch_peak))
}

#[allow(clippy::too_many_arguments)]
fn push_predecessor(
    predecessors: &mut [Vec<u32>],
    target: usize,
    predecessor: u32,
    base_bytes: u64,
    adjacency_bytes: u64,
    maximum_scratch_bytes: u64,
    predecessor_capacity_bytes: &mut u64,
    scratch_peak: &mut u64,
) -> Result<()> {
    let row = &predecessors[target];
    let old_capacity = row.capacity();
    let required = row
        .len()
        .checked_add(1)
        .ok_or_else(|| limit("predecessor length overflow"))?;
    let prospective = if required > old_capacity {
        required.max(old_capacity.saturating_mul(2))
    } else {
        old_capacity
    };
    let old_bytes = capacity_bytes(old_capacity, size_of::<u32>())?;
    let prospective_bytes = capacity_bytes(prospective, size_of::<u32>())?;
    let projected_predecessors = predecessor_capacity_bytes
        .checked_sub(old_bytes)
        .and_then(|bytes| bytes.checked_add(prospective_bytes))
        .ok_or_else(|| limit("predecessor scratch accounting overflow"))?;
    ensure_scratch(
        add_bytes(
            add_bytes(base_bytes, adjacency_bytes)?,
            projected_predecessors,
        )?,
        maximum_scratch_bytes,
    )?;
    predecessors[target]
        .try_reserve(1)
        .map_err(|_| limit("predecessor allocation failed"))?;
    predecessors[target].push(predecessor);
    let new_bytes = capacity_bytes(predecessors[target].capacity(), size_of::<u32>())?;
    *predecessor_capacity_bytes = predecessor_capacity_bytes
        .checked_sub(old_bytes)
        .and_then(|bytes| bytes.checked_add(new_bytes))
        .ok_or_else(|| limit("predecessor scratch accounting overflow"))?;
    let actual = add_bytes(
        add_bytes(base_bytes, adjacency_bytes)?,
        *predecessor_capacity_bytes,
    )?;
    ensure_scratch(actual, maximum_scratch_bytes)?;
    *scratch_peak = (*scratch_peak).max(actual);
    Ok(())
}

fn harmonic_fixed_bytes(
    scores: &Vec<f64>,
    distances: &Vec<u32>,
    frontier: &Vec<u32>,
    next: &Vec<u32>,
    sorted: &Vec<u32>,
    source_bytes: u64,
) -> Result<u64> {
    [
        vector_bytes(scores)?,
        vector_bytes(distances)?,
        vector_bytes(frontier)?,
        vector_bytes(next)?,
        vector_bytes(sorted)?,
        source_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, add_bytes)
}

#[allow(clippy::too_many_arguments)]
fn betweenness_base_bytes(
    scores: &Vec<f64>,
    predecessors: &Vec<Vec<u32>>,
    paths: &Vec<f64>,
    distances: &Vec<i64>,
    dependency: &Vec<f64>,
    frontier: &Vec<u32>,
    next: &Vec<u32>,
    sorted: &Vec<u32>,
    stack: &Vec<u32>,
    source_bytes: u64,
) -> Result<u64> {
    [
        vector_bytes(scores)?,
        capacity_bytes(predecessors.capacity(), size_of::<Vec<u32>>())?,
        vector_bytes(paths)?,
        vector_bytes(distances)?,
        vector_bytes(dependency)?,
        vector_bytes(frontier)?,
        vector_bytes(next)?,
        vector_bytes(sorted)?,
        vector_bytes(stack)?,
        source_bytes,
    ]
    .into_iter()
    .try_fold(0_u64, add_bytes)
}

fn predecessor_capacity_bytes(predecessors: &[Vec<u32>]) -> Result<u64> {
    predecessors.iter().try_fold(0_u64, |total, values| {
        add_bytes(total, capacity_bytes(values.capacity(), size_of::<u32>())?)
    })
}

fn planned_harmonic_bytes(vertices: usize, edges: u64) -> Result<u64> {
    planned_bytes(vertices, 60, edges, 8)
}

fn planned_betweenness_bytes(vertices: usize, edges: u64) -> Result<u64> {
    planned_bytes(vertices, 108, edges, 16)
}

fn planned_bytes(vertices: usize, vertex_width: u64, edges: u64, edge_width: u64) -> Result<u64> {
    let vertex_bytes = u64::try_from(vertices)
        .ok()
        .and_then(|count| count.checked_mul(vertex_width))
        .ok_or_else(|| limit("centrality planned vertex scratch overflow"))?;
    let edge_bytes = edges
        .checked_mul(edge_width)
        .ok_or_else(|| limit("centrality planned edge scratch overflow"))?;
    add_bytes(vertex_bytes, edge_bytes)
}

fn predecessor_rows(length: usize) -> Result<Vec<Vec<u32>>> {
    let mut rows = Vec::new();
    rows.try_reserve_exact(length)
        .map_err(|_| limit("predecessor row allocation failed"))?;
    rows.resize_with(length, Vec::new);
    Ok(rows)
}

fn filled_f64(length: usize, value: f64, message: &str) -> Result<Vec<f64>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    values.resize(length, value);
    Ok(values)
}

fn filled_u32(length: usize, value: u32, message: &str) -> Result<Vec<u32>> {
    let mut values = reserved_u32(length, message)?;
    values.resize(length, value);
    Ok(values)
}

fn filled_i64(length: usize, value: i64, message: &str) -> Result<Vec<i64>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    values.resize(length, value);
    Ok(values)
}

fn reserved_u32(length: usize, message: &str) -> Result<Vec<u32>> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    Ok(values)
}

fn capacity_bytes(count: usize, width: usize) -> Result<u64> {
    u64::try_from(
        count
            .checked_mul(width)
            .ok_or_else(|| limit("centrality capacity byte count overflow"))?,
    )
    .map_err(|_| limit("centrality capacity byte count exceeds u64"))
}

fn global_ordinal(range: GraphOrdinalRange, local: usize) -> Result<u32> {
    range
        .first
        .checked_add(
            u32::try_from(local).map_err(|_| limit("centrality result ordinal exceeds u32"))?,
        )
        .ok_or_else(|| limit("centrality result ordinal overflow"))
}

fn finite(value: f64) -> Result<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(cognivium_common::StableError::new(
            "GRAPH_ANALYTICS_NUMERIC",
            "centrality produced a non-finite value",
        ))
    }
}

const fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}
