use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use datafusion::catalog::{
    Session, TableFunctionArgs, TableFunctionImpl, TableProvider,
    default_table_source::source_as_provider,
};
use datafusion::common::{DFSchemaRef, ScalarValue, tree_node::Transformed};
use datafusion::execution::context::{QueryPlanner, SessionContext};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, TableType, UserDefinedLogicalNode, UserDefinedLogicalNodeCore,
    physical_planning_context::PhysicalPlanningContext,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};

use super::physical::NativeExec;
use super::{
    DataFusionError, Grid, Operation, Result, Retrieval, SchemaRef, View, VisibilityDomain,
    VisibilitySource, schema,
};
use crate::scan::InputBudget;

#[derive(Debug)]
struct Function;

fn invalid() -> DataFusionError {
    DataFusionError::Plan(
        "expected cdb_visible_counts(domain, start_ms, stop_ms, step_ms) with literal arguments"
            .into(),
    )
}

fn integer(expr: &Expr) -> Result<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int64(Some(n)), _) => Ok(*n),
        Expr::Negative(v) => integer(v)?.checked_neg().ok_or_else(invalid),
        _ => Err(invalid()),
    }
}

impl TableFunctionImpl for Function {
    fn call_with_args(&self, args: TableFunctionArgs<'_, '_>) -> Result<Arc<dyn TableProvider>> {
        let [
            Expr::Literal(ScalarValue::Utf8(Some(domain)) | ScalarValue::Utf8View(Some(domain)), _),
            start,
            stop,
            step,
        ] = args.exprs()
        else {
            return Err(invalid());
        };
        let domain = match domain.as_str() {
            "claims" => VisibilityDomain::Claims,
            "resources" => VisibilityDomain::Resources,
            _ => return Err(invalid()),
        };
        let grid = Grid::new(domain, integer(start)?, integer(stop)?, integer(step)?)?;
        Ok(Arc::new(Binding {
            op: Operation::VisibleCounts(grid),
            schema: schema(),
        }))
    }
}

impl Planner {
    pub(crate) fn register(&self, ctx: &SessionContext) -> Result<()> {
        if self.source.is_some() {
            ctx.register_udtf("cdb_visible_counts", Arc::new(Function));
        }
        if let Some(retrieval) = &self.retrieval {
            for view in View::BOTH {
                ctx.register_table(
                    view.table(),
                    Arc::new(Binding {
                        op: Operation::Retrieve(view, None),
                        schema: retrieval.schemas[view as usize].clone(),
                    }),
                )?;
            }
        }
        Ok(())
    }
}

pub(crate) fn retrieval_view(scan: &datafusion::logical_expr::TableScan) -> Option<View> {
    let provider = source_as_provider(&scan.source).ok()?;
    match provider.downcast_ref::<Binding>()?.op {
        Operation::Retrieve(view, None) => Some(view),
        _ => None,
    }
}

fn invalid_node() -> DataFusionError {
    DataFusionError::Internal("invalid native SQL leaf".into())
}

// Only this private type can introduce a domain operator. A same-named
// ordinary table, alias or CTE is not a capability.
#[derive(Debug)]
struct Binding {
    op: Operation,
    schema: SchemaRef,
}

#[async_trait::async_trait]
impl TableProvider for Binding {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Temporary
    }

    async fn scan(
        &self,
        _: &dyn Session,
        _: Option<&[usize]>,
        _: &[Expr],
        _: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Err(DataFusionError::Internal("unbound native operator".into()))
    }
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct NativeNode {
    op: Operation,
    schema: DFSchemaRef,
}

impl PartialOrd for NativeNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self.schema == other.schema).then(|| self.op.cmp(&other.op))
    }
}

impl UserDefinedLogicalNodeCore for NativeNode {
    fn name(&self) -> &str {
        self.op.name()
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.op.describe(f, "")
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return Err(invalid_node());
        }
        Ok(self.clone())
    }
}

pub(super) fn extension(op: Operation, schema: DFSchemaRef) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(NativeNode { op, schema }),
    })
}

pub(crate) fn bind(plan: LogicalPlan) -> Result<LogicalPlan> {
    Ok(plan
        .transform_up_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = &node
                && let Ok(provider) = source_as_provider(&scan.source)
                && let Some(binding) = provider.downcast_ref::<Binding>()
            {
                if scan.projection.is_some()
                    || scan.fetch.is_some()
                    || scan.skip.is_some()
                    || !scan.filters.is_empty()
                {
                    return Err(invalid_node());
                }
                return Ok(Transformed::yes(extension(
                    binding.op,
                    scan.projected_schema.clone(),
                )));
            }
            Ok(Transformed::no(node))
        })?
        .data)
}

#[derive(Debug, Clone)]
pub(crate) struct Planner {
    pub(crate) source: Option<Arc<dyn VisibilitySource>>,
    pub(crate) retrieval: Option<Retrieval>,
    pub(crate) budget: Arc<InputBudget>,
}

#[async_trait::async_trait]
impl QueryPlanner for Planner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(self.clone())])
            .create_physical_plan(logical_plan, session)
            .await
    }
}

#[async_trait::async_trait]
impl ExtensionPlanner for Planner {
    async fn plan_extension(
        &self,
        _: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        logical: &[&LogicalPlan],
        physical: &[Arc<dyn ExecutionPlan>],
        _: &dyn Session,
        _: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(node) = node.as_any().downcast_ref::<NativeNode>() else {
            return Ok(None);
        };
        if !logical.is_empty() || !physical.is_empty() {
            return Err(invalid_node());
        }
        Ok(Some(Arc::new(NativeExec::new(
            node.op,
            node.schema.inner().clone(),
            self.clone(),
        ))))
    }
}
