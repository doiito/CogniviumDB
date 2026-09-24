use std::sync::Arc;

use super::*;

pub(super) struct PlannedQuery {
    pub(super) query: BoundQuery,
    pub(super) physical: PhysicalPlan,
    pub(super) trace: QueryPlanTrace,
    pub(super) claim_index: Arc<dyn MutableIndex>,
    pub(super) resource_index: Arc<dyn MutableIndex>,
}

pub(super) fn prepare(
    database: &Database,
    state: &State,
    tenant: &str,
    request: &QueryRequest,
) -> Result<PlannedQuery> {
    let (query, logical_plan) = cognivium_query::compile(
        &request.cypher,
        &request.parameters,
        state.commit_seq,
        request.valid_time.unwrap_or_else(now_millis),
        request.max_rows,
    )
    .map_err(query_error)?;
    let claim_index = database.claim_index.read().map_err(lock_error)?.clone();
    let claim_vector_index = database
        .claim_vector_index
        .read()
        .map_err(lock_error)?
        .clone();
    let resource_index = database.resource_index.read().map_err(lock_error)?.clone();
    let index_watermark = claim_index
        .watermark()
        .delta_seq
        .0
        .min(resource_index.watermark().delta_seq.0);
    let statistics = EngineQueryStatistics::new(
        state,
        tenant,
        index_watermark,
        QueryAccessCapabilities::from_indexes(claim_index.as_ref(), resource_index.as_ref()),
    )
    .statistics(&query)
    .map_err(query_error)?;
    let physical = BuiltinCostPlanner
        .plan(&query, &logical_plan, &statistics)
        .map_err(query_error)?;
    let estimated_rows = usize::try_from(physical.estimated_rows).unwrap_or(usize::MAX);
    let trace = QueryPlanTrace {
        plan_digest: format!(
            "{}:{}",
            logical_plan.digest.algorithm, logical_plan.digest.value
        ),
        physical_plan_digest: format!("{}:{}", physical.digest.algorithm, physical.digest.value),
        planner_profile: physical.planner_profile.clone(),
        operators: logical_plan.operators,
        physical_operators: physical.operators.clone(),
        estimated_rows,
        estimated_cost: physical.estimated_cost,
        statistics_snapshot: physical.statistics_snapshot,
        statistics_stale: physical.statistics_stale,
        statistics_source: physical.statistics_source,
        actual_rows: None,
        filtered_rows: None,
        actual_access_operator: None,
        candidate_rows: None,
        candidate_rows_by_path: Vec::new(),
        scanned_rows: None,
        join_build_rows: None,
        join_probe_rows: None,
        path_frontier_rows: None,
        expanded_edges: None,
        sort_rows: None,
        result_admitted_bytes: None,
        result_retained_bytes: None,
        storage_typed_scan: None,
        elapsed_micros: None,
        claim_index_generation: claim_index.descriptor().generation.0,
        claim_vector_index_generation: claim_vector_index.descriptor().generation.0,
        resource_index_generation: resource_index.descriptor().generation.0,
        index_watermarks: BTreeMap::from([
            ("claim-current".into(), claim_index.watermark().delta_seq.0),
            (
                "claim-vector".into(),
                claim_vector_index.watermark().delta_seq.0,
            ),
            (
                "resource-current".into(),
                resource_index.watermark().delta_seq.0,
            ),
        ]),
        degraded: false,
        degradation_reason: None,
    };
    Ok(PlannedQuery {
        query,
        physical,
        trace,
        claim_index,
        resource_index,
    })
}
