use std::mem::size_of;

use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphOrdinalRange,
    GraphReadReceipt, ResultSink, ResultStreamDeclaration, ResultStreamKind, SimilarityMetric,
    SimilarityPair, SimilarityResult,
};
use cognivium_types::TenantId;

use super::{
    AdjacencyOrder, DiskAlgorithmBudget, DiskAlgorithmReceipt, enforce_graph_budget, invalid,
    limit, remaining_graph_budget,
};

const MAXIMUM_BATCH_PAIRS: u32 = 65_536;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SimilarityTask<'a> {
    pub(crate) tenant: &'a TenantId,
    pub(crate) range: GraphOrdinalRange,
    pub(crate) job_id: &'a str,
    pub(crate) metric: SimilarityMetric,
    pub(crate) pairs: &'a [SimilarityPair],
    pub(crate) maximum_batch_pairs: u32,
}

pub(crate) fn similarity(
    graph: &dyn GraphAccess,
    task: SimilarityTask<'_>,
    sink: &mut dyn ResultSink,
    budget: DiskAlgorithmBudget,
) -> Result<DiskAlgorithmReceipt> {
    let budget = budget.validate()?;
    validate_task(graph, task)?;
    let pair_count = task.pairs.len();
    ensure_scratch(
        bytes(pair_count, 12, "similarity base scratch overflow")?,
        budget.maximum_scratch_bytes,
    )?;
    let mut scores = allocate_scores(pair_count)?;
    let mut schedule = allocate_schedule(pair_count)?;
    let base_bytes = add_bytes(
        vector_bytes(&scores, size_of::<f64>())?,
        vector_bytes(&schedule, size_of::<u32>())?,
    )?;
    ensure_scratch(base_bytes, budget.maximum_scratch_bytes)?;
    schedule.sort_unstable_by_key(|ordinal| {
        let pair = task.pairs[*ordinal as usize];
        let (left, right) = normalized(pair);
        (left, right, *ordinal)
    });

    let mut graph_receipt = GraphReadReceipt::default();
    let mut scratch_peak = base_bytes;
    let maximum_batch = task.maximum_batch_pairs as usize;
    let mut cursor = 0_usize;
    while cursor < schedule.len() {
        let batch_end = schedule.len().min(cursor.saturating_add(maximum_batch));
        let batch = &schedule[cursor..batch_end];
        match task.metric {
            SimilarityMetric::Jaccard | SimilarityMetric::Cosine => {
                score_set_batch(
                    graph,
                    task,
                    batch,
                    &mut scores,
                    budget,
                    base_bytes,
                    &mut graph_receipt,
                    &mut scratch_peak,
                )?;
            }
            SimilarityMetric::AdamicAdar => {
                score_adamic_batch(
                    graph,
                    task,
                    batch,
                    &mut scores,
                    budget,
                    base_bytes,
                    &mut graph_receipt,
                    &mut scratch_peak,
                )?;
            }
        }
        cursor = batch_end;
    }

    let declaration = ResultStreamDeclaration {
        job_id: task.job_id.to_owned(),
        tenant: task.tenant.clone(),
        kind: ResultStreamKind::Similarity,
        tenant_range: task.range,
        expected_rows: pair_count as u64,
    };
    sink.begin_stream(&declaration)?;
    for (pair_ordinal, (pair, value)) in task.pairs.iter().zip(scores).enumerate() {
        let pair_ordinal = u32::try_from(pair_ordinal)
            .map_err(|_| limit("similarity pair ordinal exceeds u32"))?;
        sink.emit_similarity(
            task.job_id,
            task.tenant,
            SimilarityResult {
                pair_ordinal,
                left: pair.left,
                right: pair.right,
                value,
            },
        )?;
    }
    sink.end_stream()?;
    Ok(DiskAlgorithmReceipt {
        graph: graph_receipt,
        output_rows: pair_count as u64,
        scratch_peak_bytes: scratch_peak,
    })
}

#[allow(clippy::too_many_arguments)]
fn score_set_batch(
    graph: &dyn GraphAccess,
    task: SimilarityTask<'_>,
    batch: &[u32],
    scores: &mut [f64],
    budget: DiskAlgorithmBudget,
    base_bytes: u64,
    graph_receipt: &mut GraphReadReceipt,
    scratch_peak: &mut u64,
) -> Result<()> {
    let ordinals = batch_ordinals(task.pairs, batch)?;
    let ordinal_bytes = vector_bytes(&ordinals, size_of::<u32>())?;
    let fixed = add_bytes(base_bytes, ordinal_bytes)?;
    let rows = load_undirected(
        graph,
        task.range,
        &ordinals,
        budget,
        fixed,
        graph_receipt,
        scratch_peak,
    )?;
    for pair_ordinal in batch {
        let pair = task.pairs[*pair_ordinal as usize];
        let (left, right) = normalized(pair);
        let left = rows.require(left)?;
        let right = rows.require(right)?;
        let common = intersection_count(left, right);
        let value = match task.metric {
            SimilarityMetric::Jaccard => {
                let union = left
                    .len()
                    .checked_add(right.len())
                    .and_then(|total| total.checked_sub(common))
                    .ok_or_else(|| limit("similarity union count overflow"))?;
                if union == 0 {
                    0.0
                } else {
                    common as f64 / union as f64
                }
            }
            SimilarityMetric::Cosine => {
                let divisor = (left.len() as f64 * right.len() as f64).sqrt();
                if divisor == 0.0 {
                    0.0
                } else {
                    common as f64 / divisor
                }
            }
            SimilarityMetric::AdamicAdar => {
                return Err(invalid("Adamic-Adar reached set similarity path"));
            }
        };
        scores[*pair_ordinal as usize] = finite(value)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn score_adamic_batch(
    graph: &dyn GraphAccess,
    task: SimilarityTask<'_>,
    batch: &[u32],
    scores: &mut [f64],
    budget: DiskAlgorithmBudget,
    base_bytes: u64,
    graph_receipt: &mut GraphReadReceipt,
    scratch_peak: &mut u64,
) -> Result<()> {
    let ordinals = batch_ordinals(task.pairs, batch)?;
    let ordinal_bytes = vector_bytes(&ordinals, size_of::<u32>())?;
    let mut offsets = Vec::new();
    offsets
        .try_reserve_exact(batch.len().saturating_add(1))
        .map_err(|_| limit("Adamic-Adar offset allocation failed"))?;
    offsets.push(0_u64);
    let offset_bytes = vector_bytes(&offsets, size_of::<u64>())?;
    let fixed = add_bytes(add_bytes(base_bytes, ordinal_bytes)?, offset_bytes)?;
    let rows = load_undirected(
        graph,
        task.range,
        &ordinals,
        budget,
        fixed,
        graph_receipt,
        scratch_peak,
    )?;
    let row_bytes = rows.resident_bytes()?;
    let mut common = Vec::new();
    for pair_ordinal in batch {
        let pair = task.pairs[*pair_ordinal as usize];
        let (left, right) = normalized(pair);
        append_intersection(
            rows.require(left)?,
            rows.require(right)?,
            &mut common,
            add_bytes(add_bytes(base_bytes, ordinal_bytes)?, offset_bytes)?,
            row_bytes,
            budget.maximum_scratch_bytes,
            scratch_peak,
        )?;
        offsets.push(common.len() as u64);
    }
    drop(rows);
    drop(ordinals);

    let mut degree_ordinals = clone_u32(&common, "Adamic-Adar degree ordinal allocation failed")?;
    degree_ordinals.sort_unstable();
    degree_ordinals.dedup();
    let common_bytes = vector_bytes(&common, size_of::<u32>())?;
    let offset_bytes = vector_bytes(&offsets, size_of::<u64>())?;
    let degree_ordinal_bytes = vector_bytes(&degree_ordinals, size_of::<u32>())?;
    let degree_fixed = add_bytes(
        add_bytes(add_bytes(base_bytes, common_bytes)?, offset_bytes)?,
        degree_ordinal_bytes,
    )?;
    ensure_scratch(degree_fixed, budget.maximum_scratch_bytes)?;
    *scratch_peak = (*scratch_peak).max(degree_fixed);
    let degrees = load_undirected(
        graph,
        task.range,
        &degree_ordinals,
        budget,
        degree_fixed,
        graph_receipt,
        scratch_peak,
    )?;
    for (batch_index, pair_ordinal) in batch.iter().enumerate() {
        let start = usize::try_from(offsets[batch_index])
            .map_err(|_| limit("Adamic-Adar offset exceeds address space"))?;
        let end = usize::try_from(offsets[batch_index + 1])
            .map_err(|_| limit("Adamic-Adar offset exceeds address space"))?;
        let mut value = 0.0_f64;
        for neighbor in &common[start..end] {
            let degree = degrees.require(*neighbor)?.len();
            if degree > 1 {
                value += 1.0 / (degree as f64).ln();
            }
        }
        scores[*pair_ordinal as usize] = finite(value)?;
    }
    Ok(())
}

fn validate_task(graph: &dyn GraphAccess, task: SimilarityTask<'_>) -> Result<()> {
    GraphOrdinalRange::new(task.range.first, task.range.last)?;
    if u64::from(task.range.last) >= graph.vertex_count()
        || task.pairs.is_empty()
        || task.pairs.len() as u128 > u32::MAX as u128 + 1
        || task.maximum_batch_pairs == 0
        || task.maximum_batch_pairs > MAXIMUM_BATCH_PAIRS
        || task
            .pairs
            .iter()
            .any(|pair| !task.range.contains(pair.left) || !task.range.contains(pair.right))
    {
        return Err(invalid("similarity task is outside allowed bounds"));
    }
    Ok(())
}

fn normalized(pair: SimilarityPair) -> (u32, u32) {
    if pair.left <= pair.right {
        (pair.left, pair.right)
    } else {
        (pair.right, pair.left)
    }
}

fn allocate_scores(length: usize) -> Result<Vec<f64>> {
    let mut scores = Vec::new();
    scores
        .try_reserve_exact(length)
        .map_err(|_| limit("similarity score allocation failed"))?;
    scores.resize(length, 0.0);
    Ok(scores)
}

fn allocate_schedule(length: usize) -> Result<Vec<u32>> {
    let mut schedule = Vec::new();
    schedule
        .try_reserve_exact(length)
        .map_err(|_| limit("similarity schedule allocation failed"))?;
    for ordinal in 0..length {
        schedule.push(
            u32::try_from(ordinal).map_err(|_| limit("similarity pair ordinal exceeds u32"))?,
        );
    }
    Ok(schedule)
}

fn batch_ordinals(pairs: &[SimilarityPair], batch: &[u32]) -> Result<Vec<u32>> {
    let mut ordinals = Vec::new();
    let capacity = batch
        .len()
        .checked_mul(2)
        .ok_or_else(|| limit("similarity batch ordinal count overflow"))?;
    ordinals
        .try_reserve_exact(capacity)
        .map_err(|_| limit("similarity batch ordinal allocation failed"))?;
    for pair_ordinal in batch {
        let pair = pairs[*pair_ordinal as usize];
        let (left, right) = normalized(pair);
        ordinals.push(left);
        ordinals.push(right);
    }
    ordinals.sort_unstable();
    ordinals.dedup();
    Ok(ordinals)
}

#[derive(Debug)]
struct NeighborRow {
    ordinal: u32,
    neighbors: Vec<u32>,
}

#[derive(Debug)]
struct NeighborRows {
    rows: Vec<NeighborRow>,
}

impl NeighborRows {
    fn new(ordinals: &[u32]) -> Result<Self> {
        let mut rows = Vec::new();
        rows.try_reserve_exact(ordinals.len())
            .map_err(|_| limit("similarity neighbor row allocation failed"))?;
        rows.extend(ordinals.iter().map(|ordinal| NeighborRow {
            ordinal: *ordinal,
            neighbors: Vec::new(),
        }));
        Ok(Self { rows })
    }

    fn require(&self, ordinal: u32) -> Result<&[u32]> {
        let index = self
            .rows
            .binary_search_by_key(&ordinal, |row| row.ordinal)
            .map_err(|_| invalid("similarity endpoint is absent from batch"))?;
        Ok(&self.rows[index].neighbors)
    }

    fn resident_bytes(&self) -> Result<u64> {
        let metadata = bytes(
            self.rows.capacity(),
            size_of::<NeighborRow>(),
            "similarity row metadata overflow",
        )?;
        self.rows.iter().try_fold(metadata, |total, row| {
            add_bytes(
                total,
                bytes(
                    row.neighbors.capacity(),
                    size_of::<u32>(),
                    "similarity neighbor capacity overflow",
                )?,
            )
        })
    }
}

#[derive(Debug)]
struct NeighborCollector<'a> {
    range: GraphOrdinalRange,
    rows: &'a mut NeighborRows,
    order: AdjacencyOrder,
    fixed_bytes: u64,
    maximum_scratch_bytes: u64,
    peak_bytes: u64,
}

impl NeighborCollector<'_> {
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

impl AdjacencyVisitor for NeighborCollector<'_> {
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
            .ok_or_else(|| limit("similarity neighbor length overflow"))?;
        let prospective = row.neighbors.capacity().max(required);
        let current = self.rows.resident_bytes()?;
        let current_row = bytes(
            row.neighbors.capacity(),
            size_of::<u32>(),
            "similarity neighbor capacity overflow",
        )?;
        let prospective_row = bytes(
            prospective,
            size_of::<u32>(),
            "similarity neighbor capacity overflow",
        )?;
        let projected = add_bytes(
            self.fixed_bytes,
            add_bytes(
                current
                    .checked_sub(current_row)
                    .ok_or_else(|| limit("similarity scratch accounting underflow"))?,
                prospective_row,
            )?,
        )?;
        ensure_scratch(projected, self.maximum_scratch_bytes)?;
        self.rows.rows[index]
            .neighbors
            .try_reserve_exact(slice.neighbors.len())
            .map_err(|_| limit("similarity neighbor allocation failed"))?;
        self.rows.rows[index]
            .neighbors
            .extend_from_slice(slice.neighbors);
        self.observe_resident()
    }
}

#[allow(clippy::too_many_arguments)]
fn load_undirected(
    graph: &dyn GraphAccess,
    range: GraphOrdinalRange,
    ordinals: &[u32],
    budget: DiskAlgorithmBudget,
    fixed_bytes: u64,
    graph_receipt: &mut GraphReadReceipt,
    scratch_peak: &mut u64,
) -> Result<NeighborRows> {
    let mut rows = NeighborRows::new(ordinals)?;
    let initial = add_bytes(fixed_bytes, rows.resident_bytes()?)?;
    ensure_scratch(initial, budget.maximum_scratch_bytes)?;
    let collector_peak = {
        let mut collector = NeighborCollector {
            range,
            rows: &mut rows,
            order: AdjacencyOrder::default(),
            fixed_bytes,
            maximum_scratch_bytes: budget.maximum_scratch_bytes,
            peak_bytes: initial,
        };
        for direction in [GraphDirection::Outgoing, GraphDirection::Incoming] {
            let receipt = graph.scan_neighbors(
                direction,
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
    for row in &mut rows.rows {
        row.neighbors.sort_unstable();
        row.neighbors.dedup();
    }
    Ok(rows)
}

fn intersection_count(left: &[u32], right: &[u32]) -> usize {
    let (mut left_index, mut right_index, mut count) = (0_usize, 0_usize, 0_usize);
    while left_index < left.len() && right_index < right.len() {
        match left[left_index].cmp(&right[right_index]) {
            std::cmp::Ordering::Less => left_index += 1,
            std::cmp::Ordering::Greater => right_index += 1,
            std::cmp::Ordering::Equal => {
                count += 1;
                left_index += 1;
                right_index += 1;
            }
        }
    }
    count
}

#[allow(clippy::too_many_arguments)]
fn append_intersection(
    left: &[u32],
    right: &[u32],
    output: &mut Vec<u32>,
    fixed_bytes: u64,
    row_bytes: u64,
    maximum_scratch_bytes: u64,
    scratch_peak: &mut u64,
) -> Result<()> {
    let additional = intersection_count(left, right);
    let required = output
        .len()
        .checked_add(additional)
        .ok_or_else(|| limit("Adamic-Adar intersection length overflow"))?;
    let prospective = output.capacity().max(required);
    let projected = add_bytes(
        add_bytes(fixed_bytes, row_bytes)?,
        bytes(
            prospective,
            size_of::<u32>(),
            "Adamic-Adar intersection capacity overflow",
        )?,
    )?;
    ensure_scratch(projected, maximum_scratch_bytes)?;
    output
        .try_reserve_exact(additional)
        .map_err(|_| limit("Adamic-Adar intersection allocation failed"))?;
    let (mut left_index, mut right_index) = (0_usize, 0_usize);
    while left_index < left.len() && right_index < right.len() {
        match left[left_index].cmp(&right[right_index]) {
            std::cmp::Ordering::Less => left_index += 1,
            std::cmp::Ordering::Greater => right_index += 1,
            std::cmp::Ordering::Equal => {
                output.push(left[left_index]);
                left_index += 1;
                right_index += 1;
            }
        }
    }
    let actual = add_bytes(
        add_bytes(fixed_bytes, row_bytes)?,
        vector_bytes(output, size_of::<u32>())?,
    )?;
    ensure_scratch(actual, maximum_scratch_bytes)?;
    *scratch_peak = (*scratch_peak).max(actual);
    Ok(())
}

fn clone_u32(source: &[u32], message: &str) -> Result<Vec<u32>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(source.len())
        .map_err(|_| limit(message))?;
    output.extend_from_slice(source);
    Ok(output)
}

fn finite(value: f64) -> Result<f64> {
    if value.is_finite() {
        Ok(value)
    } else {
        Err(cognivium_common::StableError::new(
            "GRAPH_ANALYTICS_NUMERIC",
            "similarity produced a non-finite score",
        ))
    }
}

fn bytes(count: usize, width: usize, message: &str) -> Result<u64> {
    let value = count
        .checked_mul(width)
        .ok_or_else(|| limit(message))?;
    u64::try_from(value).map_err(|_| limit(message))
}

fn vector_bytes<T>(values: &Vec<T>, width: usize) -> Result<u64> {
    bytes(values.capacity(), width, "similarity vector capacity overflow")
}

fn add_bytes(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("similarity scratch byte count overflow"))
}

fn ensure_scratch(bytes: u64, maximum: u64) -> Result<()> {
    if bytes > maximum {
        return Err(limit("similarity working set exceeds scratch budget"));
    }
    Ok(())
}
