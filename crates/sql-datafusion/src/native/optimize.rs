//! Conservative rewrites on validated logical plans. Capability checks
//! use the private provider behind the scan, never SQL table names.
use super::planning::extension;
use super::{Grid, Operation};
use datafusion::catalog::default_table_source::source_as_provider;
use datafusion::common::tree_node::Transformed;
use datafusion::logical_expr::{
    Expr, LogicalPlan, TableScan,
    logical_plan::{FetchType, SkipType},
};

fn table(input: &LogicalPlan) -> Option<&TableScan> {
    let input = match input {
        LogicalPlan::SubqueryAlias(a) => a.input.as_ref(),
        other => other,
    };
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    (scan.projection.is_none()
        && scan.filters.is_empty()
        && scan.fetch.is_none()
        && scan.skip.is_none())
    .then_some(scan)
}

fn cardinality(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Aggregate(agg) = plan else {
        return None;
    };
    let [expr] = agg.aggr_expr.as_slice() else {
        return None;
    };
    let expr = match expr {
        Expr::Alias(a) => a.expr.as_ref(),
        other => other,
    };
    let Expr::AggregateFunction(f) = expr else {
        return None;
    };
    let p = &f.params;
    if !agg.group_expr.is_empty()
        || f.func.name() != "count"
        || p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
        || !matches!(p.args.as_slice(),[Expr::Literal(v,_)] if !v.is_null())
        || agg.schema.fields().len() != 1
        || agg.schema.field(0).data_type() != &arrow_schema::DataType::Int64
    {
        return None;
    }
    let provider = source_as_provider(&table(&agg.input)?.source).ok()?;
    let (domain, at) = provider
        .downcast_ref::<crate::scan::Provider>()?
        .source
        .visibility_point()?;
    Some(extension(
        Operation::Cardinality(Grid::point(domain, at)),
        agg.schema.clone(),
    ))
}

// Only plain columns can be moved through a projection. In particular, a
// renamed or computed column called id is not the original sort key.
fn ordered_input<'a>(
    plan: &'a mut LogicalPlan,
    field: &str,
) -> Option<(&'a mut LogicalPlan, usize)> {
    let LogicalPlan::Limit(limit) = plan else {
        return None;
    };
    let FetchType::Literal(Some(take)) = limit.get_fetch_type().ok()? else {
        return None;
    };
    let SkipType::Literal(skip) = limit.get_skip_type().ok()? else {
        return None;
    };
    let n = skip.checked_add(take)?;
    let LogicalPlan::Sort(sort) = Arc::make_mut(&mut limit.input) else {
        return None;
    };
    let [key] = sort.expr.as_slice() else {
        return None;
    };
    let Expr::Column(id) = &key.expr else {
        return None;
    };
    if !key.asc || id.name != field || !sort.input.schema().has_column(id) {
        return None;
    }
    let mut input = Arc::make_mut(&mut sort.input);
    if let LogicalPlan::Projection(proj) = input {
        if !proj
            .expr
            .iter()
            .all(|e| matches!(e, Expr::Column(c) if !c.name.starts_with("attr.")))
        {
            return None;
        }
        input = Arc::make_mut(&mut proj.input);
    } else {
        return None;
    }
    Some((input, n))
}

// Only attempt at the statement root. An inner LIMIT must never constrain
// a second branch of a statement sharing this retrieval.
pub(crate) fn rank_prefix(plan: &mut LogicalPlan) -> bool {
    try_rank_prefix(plan).is_some()
}

fn try_rank_prefix(plan: &mut LogicalPlan) -> Option<()> {
    let (mut input, n) = ordered_input(plan, "hit_rank")?;
    let scan = table(input)?;
    let rank = scan
        .projected_schema
        .field_with_unqualified_name("hit_rank")
        .ok()?;
    if n == 0
        || super::retrieval_view(scan)? != super::View::Hits
        || rank.data_type() != &arrow_schema::DataType::UInt64
        || rank.is_nullable()
    {
        return None;
    }
    if let LogicalPlan::SubqueryAlias(a) = input {
        input = Arc::make_mut(&mut a.input);
    }
    *input = extension(
        Operation::Retrieve(super::View::Hits, Some(n)),
        input.schema().clone(),
    );
    Some(())
}

fn sorted_prefix(plan: &mut LogicalPlan) -> Option<()> {
    let (mut input, n) = ordered_input(plan, "id")?;
    let scan = table(input)?;
    let provider = source_as_provider(&scan.source).ok()?;
    if !provider
        .downcast_ref::<crate::scan::Provider>()?
        .source
        .ordered_identity()
    {
        return None;
    }
    if let LogicalPlan::SubqueryAlias(a) = input {
        input = Arc::make_mut(&mut a.input);
    }
    let LogicalPlan::TableScan(scan) = input else {
        return None;
    };
    scan.fetch = Some(n);
    Some(())
}

use std::sync::Arc;
pub(crate) fn rewrite(mut plan: LogicalPlan, visibility: bool) -> Transformed<LogicalPlan> {
    if visibility && let Some(node) = cardinality(&plan) {
        return Transformed::yes(node);
    }
    if sorted_prefix(&mut plan).is_some() {
        return Transformed::yes(plan);
    }
    Transformed::no(plan)
}
