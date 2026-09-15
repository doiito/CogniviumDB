use cognivium_common::Result;
use cognivium_graph_analytics_api::{
    AdjacencySlice, AdjacencyVisitor, GraphAccess, GraphDirection, GraphOrdinalRange,
    PageRankConfig, ResultSink, ResultStreamDeclaration, ResultStreamKind, Score, SeedWeight,
};
use cognivium_types::TenantId;

use super::{
    AdjacencyOrder, DiskAlgorithmBudget, DiskAlgorithmReceipt, corrupt, enforce_graph_budget,
    invalid, limit, local_ordinal, remaining_graph_budget,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IterativeAlgorithmReceipt {
    pub(crate) work: DiskAlgorithmReceipt,
    pub(crate) iterations: u32,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PageRankTask<'a> {
    pub(crate) tenant: &'a TenantId,
    pub(crate) range: GraphOrdinalRange,
    pub(crate) job_id: &'a str,
    pub(crate) config: PageRankConfig,
    pub(crate) seeds: Option<&'a [SeedWeight]>,
}

pub(crate) fn page_rank(
    graph: &dyn GraphAccess,
    task: PageRankTask<'_>,
    sink: &mut dyn ResultSink,
    budget: DiskAlgorithmBudget,
) -> Result<IterativeAlgorithmReceipt> {
    let PageRankTask {
        tenant,
        range,
        job_id,
        config,
        seeds,
    } = task;
    let budget = budget.validate()?;
    validate_config(config)?;
    GraphOrdinalRange::new(range.first, range.last)?;
    if u64::from(range.last) >= graph.vertex_count() {
        return Err(invalid("PageRank range exceeds graph vertex count"));
    }
    let rows = u64::from(range.last - range.first) + 1;
    let scratch_bytes = rows
        .checked_mul(32)
        .ok_or_else(|| limit("PageRank scratch byte count overflow"))?;
    if scratch_bytes > budget.maximum_scratch_bytes {
        return Err(limit("PageRank vectors exceed scratch budget"));
    }
    let length =
        usize::try_from(rows).map_err(|_| limit("PageRank vector length exceeds address space"))?;
    let restart = restart_vector(length, range, seeds)?;
    let mut rank = clone_f64(&restart, "PageRank rank allocation failed")?;
    let mut next = allocate_f64(length, 0.0, "PageRank next allocation failed")?;
    let mut outdegrees = allocate_u64(length, "PageRank degree allocation failed")?;

    let mut degree_visitor = OutdegreeVisitor {
        range,
        degrees: &mut outdegrees,
        order: AdjacencyOrder::default(),
    };
    let mut graph_receipt = graph.scan(
        GraphDirection::Outgoing,
        range,
        budget.graph,
        &mut degree_visitor,
    )?;
    degree_visitor.order.finish()?;
    enforce_graph_budget(budget.graph, graph_receipt)?;

    let mut converged = None;
    for iteration in 0..config.max_iterations {
        let dangling = rank
            .iter()
            .zip(&outdegrees)
            .filter(|(_, degree)| **degree == 0)
            .try_fold(0.0_f64, |total, (value, _)| numeric_add(total, *value))?;
        let mut incoming = IncomingVisitor {
            range,
            rank: &rank,
            outdegrees: &outdegrees,
            next: &mut next,
            damping: config.damping,
            order: AdjacencyOrder::default(),
        };
        let receipt = graph.scan(
            GraphDirection::Incoming,
            range,
            remaining_graph_budget(budget.graph, graph_receipt)?,
            &mut incoming,
        )?;
        incoming.order.finish()?;
        graph_receipt = graph_receipt.checked_add(receipt)?;
        enforce_graph_budget(budget.graph, graph_receipt)?;

        let restart_mass = (1.0 - config.damping) + config.damping * dangling;
        if !restart_mass.is_finite() {
            return Err(numeric("PageRank restart mass is non-finite"));
        }
        let mut residual = 0.0_f64;
        for index in 0..length {
            next[index] = numeric_add(next[index], restart_mass * restart[index])?;
            residual = numeric_add(residual, (next[index] - rank[index]).abs())?;
        }
        std::mem::swap(&mut rank, &mut next);
        next.fill(0.0);
        if residual <= config.tolerance {
            converged = Some(iteration.saturating_add(1));
            break;
        }
    }
    let iterations = converged.ok_or_else(|| {
        cognivium_common::StableError::new(
            "GRAPH_ANALYTICS_NOT_CONVERGED",
            "PageRank did not converge within max_iterations",
        )
    })?;
    let declaration = ResultStreamDeclaration {
        job_id: job_id.to_owned(),
        tenant: tenant.clone(),
        kind: ResultStreamKind::VertexScore,
        tenant_range: range,
        expected_rows: rows,
    };
    sink.begin_stream(&declaration)?;
    for (local, value) in rank.into_iter().enumerate() {
        let ordinal = range
            .first
            .checked_add(
                u32::try_from(local).map_err(|_| limit("PageRank result ordinal exceeds u32"))?,
            )
            .ok_or_else(|| limit("PageRank result ordinal overflow"))?;
        sink.emit_score(job_id, tenant, Score { ordinal, value })?;
    }
    sink.end_stream()?;
    Ok(IterativeAlgorithmReceipt {
        work: DiskAlgorithmReceipt {
            graph: graph_receipt,
            output_rows: rows,
            scratch_peak_bytes: scratch_bytes,
        },
        iterations,
    })
}

fn validate_config(config: PageRankConfig) -> Result<()> {
    if !config.damping.is_finite()
        || !(0.0..1.0).contains(&config.damping)
        || !config.tolerance.is_finite()
        || config.tolerance <= 0.0
        || config.max_iterations == 0
        || config.max_iterations > 100_000
    {
        return Err(invalid("PageRank configuration is outside allowed bounds"));
    }
    Ok(())
}

fn restart_vector(
    length: usize,
    range: GraphOrdinalRange,
    seeds: Option<&[SeedWeight]>,
) -> Result<Vec<f64>> {
    let Some(seeds) = seeds else {
        return allocate_f64(
            length,
            1.0 / length as f64,
            "PageRank restart allocation failed",
        );
    };
    if seeds.is_empty() {
        return Err(invalid("PPR requires at least one seed"));
    }
    let mut restart = allocate_f64(length, 0.0, "PPR restart allocation failed")?;
    let mut total = 0.0_f64;
    for seed in seeds {
        if !seed.weight.is_finite() || seed.weight <= 0.0 || !range.contains(seed.ordinal) {
            return Err(invalid("PPR seed ordinal or weight is invalid"));
        }
        let local = local_ordinal(range, seed.ordinal)?;
        restart[local] = numeric_add(restart[local], seed.weight)?;
        total = numeric_add(total, seed.weight)?;
    }
    if total <= 0.0 {
        return Err(numeric("PPR seed total is invalid"));
    }
    for value in &mut restart {
        *value /= total;
    }
    Ok(restart)
}

fn allocate_f64(length: usize, value: f64, message: &str) -> Result<Vec<f64>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    output.resize(length, value);
    Ok(output)
}

fn allocate_u64(length: usize, message: &str) -> Result<Vec<u64>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(length)
        .map_err(|_| limit(message))?;
    output.resize(length, 0);
    Ok(output)
}

fn clone_f64(source: &[f64], message: &str) -> Result<Vec<f64>> {
    let mut output = Vec::new();
    output
        .try_reserve_exact(source.len())
        .map_err(|_| limit(message))?;
    output.extend_from_slice(source);
    Ok(output)
}

fn numeric_add(left: f64, right: f64) -> Result<f64> {
    let value = left + right;
    if !value.is_finite() {
        return Err(numeric("PageRank produced a non-finite value"));
    }
    Ok(value)
}

fn numeric(message: impl Into<String>) -> cognivium_common::StableError {
    cognivium_common::StableError::new("GRAPH_ANALYTICS_NUMERIC", message)
}

#[derive(Debug)]
struct OutdegreeVisitor<'a> {
    range: GraphOrdinalRange,
    degrees: &'a mut [u64],
    order: AdjacencyOrder,
}

impl AdjacencyVisitor for OutdegreeVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let local = local_ordinal(self.range, slice.primary)?;
        self.degrees[local] = self.degrees[local]
            .checked_add(slice.neighbors.len() as u64)
            .ok_or_else(|| limit("PageRank outdegree overflow"))?;
        Ok(())
    }
}

#[derive(Debug)]
struct IncomingVisitor<'a> {
    range: GraphOrdinalRange,
    rank: &'a [f64],
    outdegrees: &'a [u64],
    next: &'a mut [f64],
    damping: f64,
    order: AdjacencyOrder,
}

impl AdjacencyVisitor for IncomingVisitor<'_> {
    fn visit(&mut self, slice: AdjacencySlice<'_>) -> Result<()> {
        self.order.observe(self.range, slice)?;
        let destination = local_ordinal(self.range, slice.primary)?;
        for source in slice.neighbors {
            let source = local_ordinal(self.range, *source)?;
            let degree = self.outdegrees[source];
            if degree == 0 {
                return Err(corrupt("PageRank incoming edge has a zero-degree source"));
            }
            let contribution = self.damping * self.rank[source] / degree as f64;
            self.next[destination] = numeric_add(self.next[destination], contribution)?;
        }
        Ok(())
    }
}
