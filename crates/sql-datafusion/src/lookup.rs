//! Add a redundant membership predicate on the snapshot side of a bounded
//! inner equijoin tree. The original join preserves duplicates, NULLs and residuals.
use super::*;
use arrow_array::StringArray;
use datafusion::common::{Column, tree_node::Transformed};
use datafusion::logical_expr::{Filter, JoinType, TableScan, lit};
use std::collections::{BTreeMap, BTreeSet};

const MAX_KEYS: usize = 256;
const MAX_BYTES: usize = 64 << 10;

#[derive(Default)]
pub(crate) struct Lookups {
    targets: BTreeMap<String, &'static str>,
    inputs: BTreeMap<String, (&'static str, Vec<String>)>,
}

fn distinct_keys(batches: &[RecordBatch], field: &str) -> Option<Vec<String>> {
    let mut keys = BTreeSet::new();
    let mut remaining = MAX_BYTES;
    for batch in batches {
        let column = batch
            .column_by_name(field)?
            .as_any()
            .downcast_ref::<StringArray>()?;
        for key in column.iter().flatten() {
            if keys.insert(key) {
                remaining = remaining.checked_sub(key.len())?;
                if keys.len() > MAX_KEYS {
                    return None;
                }
            }
        }
    }
    Some(keys.into_iter().map(str::to_owned).collect())
}

fn direct_table(plan: &LogicalPlan) -> Option<&TableScan> {
    let input = match plan {
        LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
        _ => plan,
    };
    match input {
        LogicalPlan::TableScan(scan)
            if scan.fetch.is_none() && scan.skip.is_none() && scan.projection.is_none() =>
        {
            Some(scan)
        }
        _ => None,
    }
}

// Only descend inner joins. A derived table may reorder, limit or relabel
// its input, and an outer join may synthesize rows. Neither is transparent.
fn leaves(plan: &LogicalPlan) -> Vec<&LogicalPlan> {
    match plan {
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner => {
            let mut out = leaves(&j.left);
            out.extend(leaves(&j.right));
            out
        }
        _ if direct_table(plan).is_some() => vec![plan],
        _ => Vec::new(),
    }
}

impl Lookups {
    pub(crate) fn finite(
        &mut self,
        name: &str,
        key: Option<&'static str>,
        batches: &[RecordBatch],
    ) {
        if let Some(field) = key
            && let Some(values) = distinct_keys(batches, field)
        {
            self.inputs.insert(name.to_owned(), (field, values));
        }
    }

    pub(crate) fn snapshot(&mut self, name: &str, key: Option<&'static str>, schema: &SchemaRef) {
        if let Some(field) = key
            && schema
                .field_with_name(field)
                .is_ok_and(|f| f.data_type() == &arrow_schema::DataType::Utf8)
        {
            self.targets.insert(name.to_owned(), field);
        }
    }

    // Run only the finite side needed by a direct lookup. This is a
    // physical execution stage, with exactly the same shared result as the
    // final join. Unused bindings and unrelated joins do not trigger it.
    pub(crate) async fn prepare(&mut self, ctx: &SessionContext, plan: &LogicalPlan) -> Result<()> {
        if self.targets.is_empty() {
            return Ok(());
        }
        let mut stages = BTreeMap::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::Join(join) = node
                && join.join_type == JoinType::Inner
            {
                for (target, input) in [(&join.left, &join.right), (&join.right, &join.left)] {
                    for leaf in leaves(input) {
                        if let Some(scan) = direct_table(leaf)
                            && let Some(view) = native::retrieval_view(scan)
                            && self.join_column(join, target, leaf, view.key()).is_some()
                        {
                            stages
                                .entry(view)
                                .or_insert_with(|| LogicalPlan::TableScan(scan.clone()));
                        }
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        for (view, scan) in stages {
            let leaf = native::bind(scan)?;
            let physical = ctx.state().create_physical_plan(&leaf).await?;
            let batches = datafusion::physical_plan::collect(physical, ctx.task_ctx()).await?;
            self.finite(view.table(), Some(view.key()), &batches);
        }
        Ok(())
    }

    fn join_column(
        &self,
        join: &Join,
        target: &LogicalPlan,
        input: &LogicalPlan,
        foreign: &str,
    ) -> Option<Column> {
        let key = *self.targets.get(direct_table(target)?.table_name.table())?;
        let mut column = None;
        let matches = |a: &Column, b: &Column| {
            a.relation.is_some()
                && b.relation.is_some()
                && a.name == key
                && b.name == foreign
                && target.schema().has_column(a)
                && input.schema().has_column(b)
        };
        any_join_key(join, |a, b| {
            if matches(a, b) {
                column = Some(a.clone());
            } else if matches(b, a) {
                column = Some(b.clone());
            }
            column.is_some()
        });
        column
    }

    fn condition(&self, join: &Join, target: &LogicalPlan, input: &LogicalPlan) -> Option<Expr> {
        let mut constraints = leaves(input).into_iter().filter_map(|leaf| {
            let (foreign, values) = self.inputs.get(direct_table(leaf)?.table_name.table())?;
            let column = self.join_column(join, target, leaf, foreign)?;
            Some((column, values))
        });
        let (column, first) = constraints.next()?;
        if first.is_empty() {
            return Some(lit(false));
        }
        // Every equality must hold for the same target row. distinct_keys
        // already sorted each list, so a forward cursor visits each key once.
        // For a single constraint there is no intersection buffer.
        let mut shared = None;
        for (other, values) in constraints {
            if other != column {
                continue;
            }
            let keys = shared.get_or_insert_with(|| first.iter().collect::<Vec<_>>());
            let mut rest = values.iter().peekable();
            keys.retain(|key| {
                while rest.next_if(|candidate| candidate < key).is_some() {}
                rest.peek() == Some(key)
            });
            if keys.is_empty() {
                return Some(lit(false));
            }
        }
        let literal = |s: &String| lit(s.as_str());
        let list = match shared {
            None => first.iter().map(literal).collect(),
            Some(keys) => keys.into_iter().map(literal).collect(),
        };
        Some(Expr::Column(column).in_list(list, false))
    }

    pub(crate) fn apply(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        if self.inputs.is_empty() || self.targets.is_empty() {
            return Ok(plan);
        }
        Ok(plan
            .transform_up_with_subqueries(|mut plan| {
                if let LogicalPlan::Join(join) = &mut plan
                    && join.join_type == JoinType::Inner
                {
                    if let Some(expr) = self.condition(join, &join.left, &join.right) {
                        join.left = Arc::new(LogicalPlan::Filter(Filter::try_new(
                            expr,
                            join.left.clone(),
                        )?));
                        return Ok(Transformed::yes(plan));
                    }
                    if let Some(expr) = self.condition(join, &join.right, &join.left) {
                        join.right = Arc::new(LogicalPlan::Filter(Filter::try_new(
                            expr,
                            join.right.clone(),
                        )?));
                        return Ok(Transformed::yes(plan));
                    }
                }
                Ok(Transformed::no(plan))
            })?
            .data)
    }
}
