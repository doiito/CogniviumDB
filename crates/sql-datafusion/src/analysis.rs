//! Operator statistics for authorized callers. Never render the plan,
//! expressions, aliases, errors or user-provided provider names.
use super::*;
use arrow_array::{ArrayRef, StringArray, UInt64Array};
use datafusion::common::format::ExplainStatementOptions;
use datafusion::execution::{
    TaskContext,
    memory_pool::{MemoryConsumer, MemoryReservation},
};
use datafusion::physical_plan::ExecutionPlan;

const MAX_NODES: usize = 128;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Analysis {
    #[default]
    Disabled,
    /// Trusted callers allowed to see pre-filter cardinalities and timings.
    Enabled,
}

pub(super) fn parse(stmt: Statement, access: Analysis) -> Result<(Statement, bool)> {
    let allowed = ExplainStatementOptions {
        analyze: true,
        ..Default::default()
    };
    let (stmt, analyze) = match stmt {
        Statement::Explain(explain)
            if access == Analysis::Enabled && explain.options == allowed =>
        {
            (*explain.statement, true)
        }
        stmt => (stmt, false),
    };
    if !matches!(&stmt, Statement::Statement(s) if matches!(s.as_ref(), SqlStatement::Query(_))) {
        return Err(DataFusionError::Plan("expected one SELECT query".into()));
    }
    Ok((stmt, analyze))
}

struct Node {
    parent: Option<u64>,
    plan: Arc<dyn ExecutionPlan>,
}

pub(super) struct Profile {
    nodes: Vec<Node>,
    _memory: MemoryReservation,
}

impl Profile {
    pub(super) fn prepare(
        plan: &Arc<dyn ExecutionPlan>,
        task: &TaskContext,
        limits: Limits,
    ) -> Result<Self> {
        let memory = MemoryConsumer::new("SQL operator profile").register(task.memory_pool());
        // Bounded plan references, per-leaf counters and one Arrow report.
        memory.try_grow(MAX_NODES * 1024)?;
        let mut profile = Self {
            nodes: Vec::with_capacity(MAX_NODES),
            _memory: memory,
        };
        profile.visit(plan, None, limits.output_rows.min(MAX_NODES))?;
        Ok(profile)
    }

    fn visit(
        &mut self,
        plan: &Arc<dyn ExecutionPlan>,
        parent: Option<u64>,
        cap: usize,
    ) -> Result<()> {
        let id = self.nodes.len();
        if id >= cap {
            return Err(exhausted("SQL profile nodes"));
        }
        if let Some(native) = plan.downcast_ref::<native::NativeExec>() {
            native.enable_metrics();
        }
        self.nodes.push(Node {
            parent,
            plan: plan.clone(),
        });
        for child in plan.children() {
            self.visit(child, Some(id as u64), cap)?;
        }
        Ok(())
    }

    pub(super) fn report(self, rows: usize, elapsed: Duration, limits: Limits) -> Result<Output> {
        let count = self.nodes.len();
        let mut names = Vec::with_capacity(count);
        let mut outputs = Vec::with_capacity(count);
        let mut compute = Vec::with_capacity(count);
        let mut native = Vec::with_capacity(count);
        for node in &self.nodes {
            names.push(operator(node.plan.name()));
            let metrics = node.plan.metrics();
            let m = metrics.as_ref();
            outputs.push(m.and_then(|m| m.output_rows()).map(|v| v as u64));
            compute.push(m.and_then(|m| m.elapsed_compute()).map(|v| v as u64));
            native.push(
                m.and_then(|m| m.sum_by_name("native_elapsed_ns"))
                    .map(|v| v.as_usize() as u64),
            );
        }
        let column = |values: Vec<Option<u64>>| Arc::new(UInt64Array::from(values)) as ArrayRef;
        let root = |value: u64| column((0..count).map(|i| (i == 0).then_some(value)).collect());
        let batch = RecordBatch::try_from_iter([
            (
                "node_id",
                Arc::new(UInt64Array::from_iter_values(0..count as u64)) as ArrayRef,
            ),
            (
                "parent_id",
                column(self.nodes.iter().map(|n| n.parent).collect()),
            ),
            ("operator", Arc::new(StringArray::from(names)) as ArrayRef),
            ("output_rows", column(outputs)),
            ("compute_ns", column(compute)),
            ("native_elapsed_ns", column(native)),
            ("result_rows", root(rows as u64)),
            (
                "elapsed_ns",
                root(elapsed.as_nanos().try_into().unwrap_or(u64::MAX)),
            ),
        ])?;
        if batch.get_array_memory_size() > limits.output_bytes {
            return Err(exhausted("SQL profile output bytes"));
        }
        Ok(Output {
            schema: batch.schema(),
            batches: vec![batch],
        })
    }
}

fn operator(name: &str) -> &str {
    match name {
        "VisibleCountsExec"
        | "VisibleCardinalityExec"
        | "RetrievalHitsExec"
        | "ClaimEvidenceExec"
        | "AggregateExec"
        | "GlobalLimitExec"
        | "LocalLimitExec"
        | "SortExec"
        | "FilterExec"
        | "ProjectionExec"
        | "RepartitionExec"
        | "CoalesceBatchesExec"
        | "CoalescePartitionsExec"
        | "HashJoinExec"
        | "SortMergeJoinExec"
        | "NestedLoopJoinExec"
        | "DataSourceExec"
        | "StreamingTableExec"
        | "EmptyExec"
        | "PlaceholderRowExec"
        | "SortPreservingMergeExec" => name,
        _ => "Other",
    }
}
