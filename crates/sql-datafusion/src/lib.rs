//! Bounded, read-only SQL on caller-authorized Arrow data.
//!
//! Each invocation uses a fresh catalog and an isolated memory pool. Input tables
//! describe exactly their supplied rows. A page of hits is never a database scan.
#![forbid(unsafe_code)]

mod analysis;
pub use analysis::Analysis;
mod lookup;
mod predicate;
pub use predicate::{Comparison, Condition, Literal, Predicate};
mod native;
mod scan;
pub use native::{IntervalSink, RankedHits, RetrievalSource, VisibilityDomain, VisibilitySource};
pub use scan::{Pages, Snapshot};

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::MemTable;
pub use datafusion::error::{DataFusionError, Result};
use datafusion::execution::{
    SessionStateBuilder, SessionStateDefaults,
    context::{SQLOptions, SessionContext},
    disk_manager::{DiskManagerBuilder, DiskManagerMode},
    runtime_env::RuntimeEnvBuilder,
};
use datafusion::logical_expr::{Expr, Join, LogicalPlan, Operator, utils::split_conjunction};
use datafusion::prelude::SessionConfig;
use datafusion::sql::{parser::Statement, sqlparser::ast::Statement as SqlStatement};
use futures::TryStreamExt;
use tokio::time::Instant;

/// Host policy. Limits are per statement and cannot be changed from SQL.
/// Input and output are charged separately from DataFusion's execution pool.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub input_bytes: usize,
    pub execution_bytes: usize,
    pub output_bytes: usize,
    pub output_rows: usize,
    /// Setting zero also restricts the plan to at most one source.
    pub max_joins: usize,
    pub timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            input_bytes: 64 << 20,
            execution_bytes: 64 << 20,
            output_bytes: 8 << 20,
            output_rows: 10_000,
            max_joins: 2,
            timeout: Duration::from_secs(10),
        }
    }
}

/// A finite, already authorized relation. Even an empty relation needs a schema.
#[derive(Debug)]
pub struct Table {
    name: String,
    schema: SchemaRef,
    join_key: Option<&'static str>,
    input: Input,
}

#[derive(Debug)]
enum Input {
    Batches(Vec<RecordBatch>),
    Source(Arc<dyn Snapshot>),
}

impl Table {
    pub fn new(name: impl Into<String>, schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            name: name.into(),
            schema,
            join_key: None,
            input: Input::Batches(batches),
        }
    }

    /// Allow a direct inner join on this UTF-8 key to narrow a snapshot
    /// scan using a bounded set of keys from another supplied table.
    pub fn with_join_key(mut self, field: &'static str) -> Self {
        self.join_key = Some(field);
        self
    }

    /// Bind a lazy snapshot. Opened only for scans the optimizer retains.
    pub fn snapshot(name: impl Into<String>, schema: SchemaRef, source: Arc<dyn Snapshot>) -> Self {
        Self {
            name: name.into(),
            schema,
            join_key: None,
            input: Input::Source(source),
        }
    }
}

/// Complete output. On any error no intermediate batches are published.
#[derive(Debug)]
pub struct Output {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

fn exhausted(reason: &str) -> DataFusionError {
    DataFusionError::ResourcesExhausted(reason.to_owned())
}

fn session(limits: Limits, planner: Option<native::Planner>) -> Result<SessionContext> {
    let mut config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(1024)
        .with_information_schema(false);
    config.options_mut().execution.enable_recursive_ctes = false;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(limits.execution_bytes, 1.0)
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .build_arc()?;
    // Install only the functions needed for reporting. In particular there are
    // no file readers, table factories, user-defined code or URL providers.
    let builder = SessionStateBuilder::new()
        .with_config(config)
        .with_runtime_env(runtime)
        .with_expr_planners(SessionStateDefaults::default_expr_planners())
        .with_scalar_functions(vec![
            datafusion::functions::core::coalesce(),
            datafusion::functions::core::nullif(),
        ])
        .with_aggregate_functions(vec![
            datafusion::functions_aggregate::count::count_udaf(),
            datafusion::functions_aggregate::min_max::min_udaf(),
            datafusion::functions_aggregate::min_max::max_udaf(),
            datafusion::functions_aggregate::sum::sum_udaf(),
            datafusion::functions_aggregate::average::avg_udaf(),
        ]);
    let Some(planner) = planner else {
        return Ok(SessionContext::new_with_state(builder.build()));
    };
    let ctx = SessionContext::new_with_state(
        builder
            .with_query_planner(Arc::new(planner.clone()))
            .build(),
    );
    planner.register(&ctx)?;
    Ok(ctx)
}

fn register(
    ctx: &SessionContext,
    tables: Vec<Table>,
    budget: Arc<scan::InputBudget>,
) -> Result<lookup::Lookups> {
    let mut lookups = lookup::Lookups::default();
    let mut names = HashSet::new();
    if tables.len() > 16 {
        return Err(exhausted("SQL table count"));
    }
    for Table {
        name,
        schema,
        join_key,
        input,
    } in tables
    {
        if name.is_empty()
            || name.len() > 63
            || name.starts_with(|c: char| c.is_ascii_digit())
            || !name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
            || !names.insert(name.clone())
            || schema.fields().is_empty()
        {
            return Err(DataFusionError::Plan(
                "invalid or duplicate SQL binding".into(),
            ));
        }
        match input {
            Input::Batches(batches) => {
                for batch in &batches {
                    budget.check(&schema, batch)?;
                }
                lookups.finite(&name, join_key, &batches);
                ctx.register_table(name, Arc::new(MemTable::try_new(schema, vec![batches])?))?;
            }
            Input::Source(source) => {
                lookups.snapshot(&name, join_key, &schema);
                ctx.register_table(
                    name,
                    Arc::new(scan::Provider {
                        schema,
                        source,
                        budget: budget.clone(),
                    }),
                )?;
            }
        }
    }
    Ok(lookups)
}

// Before optimizer key extraction, ON is typically a filter and USING has
// explicit key pairs. A key inside an OR does not constrain every match.
fn any_join_key(
    join: &Join,
    mut accepts: impl FnMut(&datafusion::common::Column, &datafusion::common::Column) -> bool,
) -> bool {
    let left = join.left.schema();
    let right = join.right.schema();
    let mut crosses_inputs = |a: &Expr, b: &Expr| {
        let (Expr::Column(a), Expr::Column(b)) = (a, b) else {
            return false;
        };
        let from_left = |c| left.has_column(c) && !right.has_column(c);
        let from_right = |c| right.has_column(c) && !left.has_column(c);
        ((from_left(a) && from_right(b)) || (from_left(b) && from_right(a))) && accepts(a, b)
    };
    join.on.iter().any(|(a, b)| crosses_inputs(a, b))
        || join.filter.as_ref().is_some_and(|filter| {
            split_conjunction(filter).into_iter().any(|expr| {
                matches!(expr, Expr::BinaryExpr(eq)
                    if eq.op == Operator::Eq && crosses_inputs(&eq.left, &eq.right))
            })
        })
}

fn check_plan(plan: &LogicalPlan, max_joins: usize) -> Result<()> {
    SQLOptions::new()
        .with_allow_ddl(false)
        .with_allow_dml(false)
        .with_allow_copy(false)
        .with_allow_statements(false)
        .verify_plan(plan)?;
    let mut nodes = 0;
    let mut joins = 0;
    let mut scans = 0;
    plan.apply_with_subqueries(|node| {
        nodes += 1;
        match node {
            LogicalPlan::TableScan(_) => scans += 1,
            LogicalPlan::Join(join) if any_join_key(join, |_, _| true) => joins += 1,
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Aggregate(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Distinct(_) => {}
            _ => {
                return Err(DataFusionError::Plan(
                    "unsupported read-only SQL operation".into(),
                ));
            }
        }
        if joins > max_joins || (max_joins == 0 && scans > 1) {
            return Err(DataFusionError::Plan("SQL joins are restricted".into()));
        }
        if nodes > 64 || joins > 2 {
            return Err(exhausted("SQL plan complexity"));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// Execute a single SELECT in a Tokio runtime with timers enabled. Dropping
/// the future cancels consumption. Timeouts are cooperative, including a
/// final elapsed-time check for synchronous planning or execution work.
pub async fn query(sql: &str, tables: Vec<Table>, limits: Limits) -> Result<Output> {
    query_with_visibility(sql, tables, limits, None).await
}

/// Add the host's system-snapshot interval reader to this statement only.
pub async fn query_with_visibility(
    sql: &str,
    tables: Vec<Table>,
    limits: Limits,
    source: Option<Arc<dyn VisibilitySource>>,
) -> Result<Output> {
    query_with_sources(sql, tables, limits, source, None).await
}

/// Register only the native operations authorized by the host for this query.
pub async fn query_with_sources(
    sql: &str,
    tables: Vec<Table>,
    limits: Limits,
    source: Option<Arc<dyn VisibilitySource>>,
    retrieval: Option<Arc<dyn RetrievalSource>>,
) -> Result<Output> {
    query_with_analysis(sql, tables, limits, source, retrieval, Analysis::Disabled).await
}

/// Enable EXPLAIN ANALYZE only when the host authorizes operator metrics.
/// Both the executed query and the report must fit the original output limits.
pub async fn query_with_analysis(
    sql: &str,
    tables: Vec<Table>,
    limits: Limits,
    source: Option<Arc<dyn VisibilitySource>>,
    retrieval: Option<Arc<dyn RetrievalSource>>,
    analysis: Analysis,
) -> Result<Output> {
    if sql.len() > 16 * 1024 || limits.execution_bytes == 0 || limits.timeout.is_zero() {
        return Err(exhausted("SQL statement limit"));
    }
    let started = Instant::now();
    let deadline = started
        .checked_add(limits.timeout)
        .ok_or_else(|| exhausted("SQL deadline"))?;
    let timeout = || exhausted("SQL deadline");
    let execute = async {
        let budget = Arc::new(scan::InputBudget::new(limits.input_bytes));
        let ranked = retrieval
            .as_ref()
            .is_some_and(|r| r.ranked_hits().is_some());
        let planner = (source.is_some() || retrieval.is_some()).then(|| native::Planner {
            source,
            retrieval: retrieval.map(|r| native::Retrieval::new(r, budget.clone())),
            budget: budget.clone(),
        });
        let visibility = planner.as_ref().is_some_and(|p| p.source.is_some());
        let extended = planner.is_some();
        let retrieval_enabled = planner.as_ref().is_some_and(|p| p.retrieval.is_some());
        let ctx = session(limits, planner)?;
        if retrieval_enabled && tables.len() > 14 {
            return Err(exhausted("SQL table count"));
        }
        let mut lookups = register(&ctx, tables, budget)?;
        let state = ctx.state();
        let stmt = state.sql_to_statement(sql, &state.config().options().sql_parser.dialect)?;
        let (stmt, analyze) = analysis::parse(stmt, analysis)?;
        let mut plan = state.statement_to_plan(stmt).await?;
        check_plan(&plan, limits.max_joins)?;
        if ranked {
            native::optimize::rank_prefix(&mut plan);
        }
        if retrieval_enabled {
            lookups.prepare(&ctx, &plan).await?;
        }
        let plan = lookups.apply(plan)?;
        let plan = plan
            .transform_up_with_subqueries(|p| Ok(native::optimize::rewrite(p, visibility)))?
            .data;
        let plan = if extended { native::bind(plan)? } else { plan };
        let frame = ctx.execute_logical_plan(plan).await?;
        let (mut stream, profile) = if analyze {
            let task = Arc::new(frame.task_ctx());
            let physical = frame.create_physical_plan().await?;
            let profile = analysis::Profile::prepare(&physical, &task, limits)?;
            (
                datafusion::physical_plan::execute_stream(physical, task)?,
                Some(profile),
            )
        } else {
            (frame.execute_stream().await?, None)
        };
        let schema = stream.schema();
        let mut batches = Vec::new();
        let mut rows = limits.output_rows;
        let mut bytes = limits.output_bytes;
        while let Some(batch) = stream.try_next().await? {
            if Instant::now() >= deadline {
                return Err(timeout());
            }
            rows = rows
                .checked_sub(batch.num_rows())
                .ok_or_else(|| exhausted("SQL output rows"))?;
            bytes = bytes
                .checked_sub(batch.get_array_memory_size())
                .ok_or_else(|| exhausted("SQL output bytes"))?;
            if profile.is_none() && batch.num_rows() > 0 {
                batches.push(batch);
            }
        }
        if let Some(profile) = profile {
            return profile.report(limits.output_rows - rows, started.elapsed(), limits);
        }
        Ok(Output { schema, batches })
    };
    let output = tokio::time::timeout_at(deadline, execute)
        .await
        .map_err(|_| timeout())??;
    if Instant::now() >= deadline {
        return Err(timeout());
    }
    Ok(output)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod scan_tests;
