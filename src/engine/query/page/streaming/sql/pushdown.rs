//! Candidate selection never supplies final rows. Every candidate still goes
//! through the pinned authority snapshot and DataFusion's residual predicate.
use super::*;
use crate::engine::query::access::{AccessFailure, AccessSession};
use sql::{Comparison as C, Condition, Literal};

const MAX_INDEX_IDS: usize = 4096;
const INDEX_BYTES: usize = 8 << 20;

fn json(value: &Literal) -> serde_json::Value {
    match value {
        Literal::Text(x) => x.clone().into(),
        Literal::Signed(x) => (*x).into(),
        Literal::Unsigned(x) => (*x).into(),
        Literal::Boolean(x) => (*x).into(),
    }
}

fn bind(alias: &str, filter: &sql::Predicate) -> BoundPredicate {
    use PredicateOperator as Op;
    let (operator, value) = match &filter.condition {
        Condition::Compare(op, x) => (
            match op {
                C::Equal => Op::Equal,
                C::Less => Op::LessThan,
                C::LessEqual => Op::LessThanOrEqual,
                C::Greater => Op::GreaterThan,
                C::GreaterEqual => Op::GreaterThanOrEqual,
                C::Prefix => Op::StartsWith,
            },
            json(x),
        ),
        Condition::In(values) => (
            Op::In,
            serde_json::Value::Array(values.iter().map(json).collect()),
        ),
    };
    BoundPredicate {
        alias: alias.into(),
        field: filter.field.clone(),
        operator,
        value,
    }
}

fn ids(predicate: &BoundPredicate) -> Option<Vec<&str>> {
    if predicate.field != "id" {
        return None;
    }
    let keys = match predicate.operator {
        PredicateOperator::Equal => vec![predicate.value.as_str()?],
        PredicateOperator::In => predicate
            .value
            .as_array()?
            .iter()
            .map(serde_json::Value::as_str)
            .collect::<Option<Vec<_>>>()?,
        _ => return None,
    };
    keys.iter()
        .all(|key| !key.trim().is_empty() && key.len() <= MAX_LOGICAL_ID_BYTES)
        .then_some(keys)
}

// An index must not hide malformed dynamic fields that a full Arrow scan would
// reject. At the head, resource statistics contain every current attribute.
// Historical and Claim attribute types have no corresponding catalog proof.
fn attributes_match(relation: &Relation, state: &State, query: &BoundQuery) -> bool {
    let mut remaining = 4096usize;
    let mut bytes = 256usize << 10;
    query.projections.iter().all(|field| {
        let Some(ty) = relation.attributes.get(field) else {
            return true;
        };
        if query.entity != EntityKind::Resource {
            return false;
        }
        state.catalog.statistics.resource_values_match(
            relation.read.tenant.as_str(),
            field,
            |value| {
                if remaining == 0 || bytes < value.len() {
                    return false;
                }
                remaining -= 1;
                bytes -= value.len();
                value == "null"
                    || match ty {
                        DataType::Utf8 => value.starts_with('"'),
                        DataType::Int64 => value.parse::<i64>().is_ok(),
                        DataType::UInt64 => value.parse::<u64>().is_ok(),
                        DataType::Boolean => matches!(value, "true" | "false"),
                        _ => false,
                    }
            },
        )
    })
}

pub(super) fn select(
    relation: &Relation,
    query: &mut BoundQuery,
    filters: &[sql::Predicate],
) -> Result<Option<Candidates>> {
    let read = &relation.read;
    if read.guard.is_some() || filters.is_empty() {
        return Ok(None);
    }
    let predicates: Vec<_> = filters
        .iter()
        .map(|f| bind(&query.primary_alias, f))
        .collect();
    if let Some(keys) = predicates.iter().filter_map(ids).min_by_key(Vec::len) {
        let candidates = Candidates::copy(&read.db.query_result_memory, keys.into_iter())?;
        read.counters.point_scans.fetch_add(1, Ordering::Relaxed);
        return Ok(Some(candidates));
    }

    let state = read.db.state.read().map_err(lock_error)?;
    if state.commit_seq != query.snapshot
        || state.catalog.statistics.watermark() != query.snapshot
        || !attributes_match(relation, &state, query)
    {
        return Ok(None);
    }

    // Hold the same read guard as native planning until the candidate set is
    // copied. Never compute statistics by scanning business records here.
    query.predicates = predicates;
    let text = read.db.claim_index.read().map_err(lock_error)?.clone();
    let vector = read
        .db
        .claim_vector_index
        .read()
        .map_err(lock_error)?
        .clone();
    let claim =
        crate::engine::query::planning::scalar_claim_index(&text, &vector, state.commit_seq);
    let resource = read.db.resource_index.read().map_err(lock_error)?.clone();
    let (index, domain): (&dyn Index, Domain) = match query.entity {
        EntityKind::Claim => (claim.as_ref(), Domain::Claim),
        EntityKind::Resource => (resource.as_ref(), Domain::Resource),
        EntityKind::Evidence => return Err(Error::Forbidden),
    };
    let watermark = index.watermark().delta_seq.0;
    if watermark != query.snapshot {
        return Ok(None);
    }
    let statistics = catalog_query_statistics(
        &state,
        read.tenant.as_str(),
        query,
        watermark,
        QueryAccessCapabilities::from_indexes(claim.as_ref(), resource.as_ref()),
    );
    let plan = BuiltinCostPlanner
        .plan_bound(query, &statistics)
        .map_err(query_error)?;
    if plan.access_paths.is_empty() {
        return Ok(None);
    }
    query_deadline(read.started, read.timeout)?;
    let maximum = read.maximum.min(MAX_INDEX_IDS);
    let Ok(_workspace) = read.db.query_result_memory.retain_bytes(INDEX_BYTES) else {
        return Ok(None);
    };
    let mut budget = ResourceBudget::new(
        maximum,
        INDEX_BYTES as u64,
        Deadline::after(read.timeout.saturating_sub(read.started.elapsed())),
    );
    let fetched = match AccessSession::new(index, domain, query, &read.tenant, &mut budget, maximum)
        .fetch_selected(query.entity, &query.primary_alias, &plan.access_paths)
    {
        Ok(fetched) => fetched,
        Err(AccessFailure::Deadline) => return Err(Error::DeadlineExceeded),
        Err(_) => return Ok(None),
    };
    if index.watermark().delta_seq.0 != query.snapshot {
        return Ok(None);
    }
    let keys: Vec<_> = fetched.ids.iter().map(|id| id.as_str()).collect();
    if keys.iter().any(|key| key.len() > MAX_LOGICAL_ID_BYTES) {
        return Ok(None);
    }
    let candidates = Candidates::copy(&read.db.query_result_memory, keys.into_iter())?;
    read.counters.index_scans.fetch_add(1, Ordering::Relaxed);
    read.counters
        .index_paths
        .fetch_add(plan.access_paths.len(), Ordering::Relaxed);
    Ok(Some(candidates))
}
