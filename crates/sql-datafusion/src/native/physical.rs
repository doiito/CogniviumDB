use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
    execution_plan::{Boundedness, EmissionType},
    metrics::{ExecutionPlanMetricsSet, MetricBuilder, MetricsSet},
    stream::RecordBatchStreamAdapter,
};
use futures::stream;

use super::{DataFusionError, IntervalSink, Operation, Planner, Result, SchemaRef};

#[derive(Debug)]
pub(crate) struct NativeExec {
    op: Operation,
    planner: Planner,
    properties: Arc<PlanProperties>,
    metrics: OnceLock<ExecutionPlanMetricsSet>,
}

impl NativeExec {
    pub(super) fn new(op: Operation, schema: SchemaRef, planner: Planner) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        );
        Self {
            op,
            planner,
            properties: Arc::new(properties),
            metrics: OnceLock::new(),
        }
    }

    pub(crate) fn enable_metrics(&self) {
        self.metrics.get_or_init(ExecutionPlanMetricsSet::new);
    }

    fn single(
        &self,
        work: impl Future<Output = Result<arrow_array::RecordBatch>> + Send + 'static,
    ) -> SendableRecordBatchStream {
        let metrics = self.metrics.get().map(|set| {
            (
                MetricBuilder::new(set).output_rows(0),
                MetricBuilder::new(set).subset_time("native_elapsed_ns", 0),
            )
        });
        let stream = stream::once(async move {
            let Some((rows, elapsed)) = metrics else {
                return work.await;
            };
            // Wall time starting at the first poll, including any shared
            // wait. It is not DataFusion's per-operator compute time.
            let started = std::time::Instant::now();
            let batch = work.await?;
            elapsed.add_duration_exact(started.elapsed());
            rows.add(batch.num_rows());
            Ok(batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema(), stream))
    }
}

impl DisplayAs for NativeExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.op.describe(f, "Exec")
    }
}

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl ExecutionPlan for NativeExec {
    fn metrics(&self) -> Option<MetricsSet> {
        self.metrics.get().map(ExecutionPlanMetricsSet::clone_inner)
    }

    fn name(&self) -> &'static str {
        match self.op {
            Operation::Cardinality(_) => "VisibleCardinalityExec",
            Operation::VisibleCounts(_) => "VisibleCountsExec",
            Operation::Retrieve(super::View::Hits, _) => "RetrievalHitsExec",
            Operation::Retrieve(super::View::Evidence, _) => "ClaimEvidenceExec",
        }
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "native operation is a leaf".into(),
            ));
        }
        Ok(self)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }

    fn execute(&self, partition: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal("invalid native partition".into()));
        }
        let scalar = matches!(self.op, Operation::Cardinality(_));
        let grid = match self.op {
            Operation::Retrieve(view, prefix) => {
                let retrieval =
                    self.planner.retrieval.clone().ok_or_else(|| {
                        DataFusionError::Internal("missing retrieval binding".into())
                    })?;
                return Ok(self.single(retrieval.batch(view, prefix)));
            }
            Operation::VisibleCounts(grid) | Operation::Cardinality(grid) => grid,
        };
        let source = self
            .planner
            .source
            .clone()
            .ok_or_else(|| DataFusionError::Internal("missing visibility binding".into()))?;
        let budget = self.planner.budget.clone();
        let schema = self.schema();
        Ok(self.single(async move {
            let cancelled = Arc::new(AtomicBool::new(false));
            let _guard = Cancel(cancelled.clone());
            tokio::task::spawn_blocking(move || {
                let mut sink = IntervalSink::new(grid, cancelled);
                sink.check_cancelled()?;
                let batch = if scalar {
                    source.visit_cardinality(grid.domain, &mut sink)?;
                    let count = sink.first_count()?;
                    arrow_array::RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(arrow_array::Int64Array::from(vec![count]))],
                    )?
                } else {
                    source.visit(grid.domain, &mut sink)?;
                    sink.finish()?
                };
                budget.check(&schema, &batch)?;
                Ok(batch)
            })
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))?
        }))
    }
}
