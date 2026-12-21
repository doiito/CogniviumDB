use std::sync::Arc;

use super::*;

pub(super) struct PlannedQuery {
    pub(super) query: BoundQuery,
    pub(super) physical: PhysicalPlan,
    pub(super) trace: QueryPlanTrace,
    pub(super) claim_index: Arc<dyn MutableIndex>,
    pub(super) resource_index: Arc<dyn MutableIndex>,
}

pub(super) struct SecuredPlannedQuery {
    pub(super) planned: PlannedQuery,
    pub(super) authorization: cognivium_query::QueryAuthorizationPlan,
}

struct QueryIndexes {
    claim: Arc<dyn MutableIndex>,
    claim_vector: Arc<dyn MutableIndex>,
    scalar: Arc<dyn MutableIndex>,
    resource: Arc<dyn MutableIndex>,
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
    let indexes = indexes(database, state.commit_seq)?;
    if let Some(statistics) = keys::statistics(&query) {
        return finish(query, logical_plan, statistics, indexes);
    }
    let index_watermark = indexes
        .scalar
        .watermark()
        .delta_seq
        .0
        .min(indexes.resource.watermark().delta_seq.0);
    let statistics = EngineQueryStatistics::new(
        state,
        tenant,
        index_watermark,
        QueryAccessCapabilities::from_indexes(indexes.scalar.as_ref(), indexes.resource.as_ref()),
    )
    .statistics(&query)
    .map_err(query_error)?;
    finish(query, logical_plan, statistics, indexes)
}

/// Plans a governed entity query without consulting business rows or derived
/// cardinalities. The executor deliberately starts with the authority path;
/// optimized paths are enabled only after they consume the same candidate gate.
pub(super) fn prepare_secured(
    database: &Database,
    snapshot: u64,
    request: &QueryRequest,
    trusted_row_cap: usize,
    primary_id_prefix: Option<&str>,
) -> Result<SecuredPlannedQuery> {
    let (query, logical_plan) = cognivium_query::compile_with_row_cap_and_primary_id_prefix(
        &request.cypher,
        &request.parameters,
        snapshot,
        request.valid_time.unwrap_or_else(now_millis),
        request.max_rows,
        trusted_row_cap,
        primary_id_prefix,
    )
    .map_err(query_error)?;
    if query.snapshot != snapshot {
        return Err(Error::InvalidInput(
            "governed query snapshot differs from its security context".into(),
        ));
    }
    if query.explain == ExplainMode::Explain
        || query.relationship.as_ref().is_some_and(|relationship| {
            query.entity != EntityKind::Claim
                || !matches!(
                    (relationship.entity, relationship.kind),
                    (
                        EntityKind::Resource,
                        RelationshipKind::Subject | RelationshipKind::Object
                    ) | (EntityKind::Evidence, RelationshipKind::EvidencedBy)
                        | (EntityKind::Claim, RelationshipKind::Related)
                )
                || relationship.min_hops != 1
                || if relationship.kind == RelationshipKind::Related {
                    !(1..=8).contains(&relationship.max_hops)
                } else {
                    relationship.max_hops != 1
                }
        })
    {
        return Err(Error::InvalidInput(
            "governed query shape is not enabled".into(),
        ));
    }
    let authorization = query.authorization_plan().map_err(query_error)?;
    let statistics = QueryStatistics {
        snapshot,
        fresh: true,
        source: StatisticsSource::AuthorityScan,
        claim_rows: 0,
        resource_rows: 0,
        evidence_rows: 0,
        left_filtered_rows: 0,
        right_filtered_rows: 0,
        average_degree_milli: 0,
        index_watermark: 0,
        access_paths: Vec::new(),
        relationship_seeks: Vec::new(),
    };
    Ok(SecuredPlannedQuery {
        planned: finish(
            query,
            logical_plan,
            statistics,
            indexes(database, snapshot)?,
        )?,
        authorization,
    })
}

/// Activating a dedicated text provider does not necessarily retire the
/// shared hybrid index. Reuse only a live, synchronized Exact-capable handle.
pub(super) fn scalar_claim_index<'a>(
    claim: &'a Arc<dyn MutableIndex>,
    vector: &'a Arc<dyn MutableIndex>,
    head: u64,
) -> &'a Arc<dyn MutableIndex> {
    if capability_watermark(claim.as_ref(), Domain::Claim, QueryCapability::Exact).is_none()
        && vector.descriptor().id.as_str() == "claim-current"
        && capability_watermark(vector.as_ref(), Domain::Claim, QueryCapability::Exact)
            == Some(head)
    {
        vector
    } else {
        claim
    }
}

fn indexes(database: &Database, head: u64) -> Result<QueryIndexes> {
    let claim = database.claim_index.read().map_err(lock_error)?.clone();
    let claim_vector = database
        .claim_vector_index
        .read()
        .map_err(lock_error)?
        .clone();
    let resource = database.resource_index.read().map_err(lock_error)?.clone();
    let scalar = scalar_claim_index(&claim, &claim_vector, head).clone();
    Ok(QueryIndexes {
        scalar,
        claim,
        claim_vector,
        resource,
    })
}

fn finish(
    query: BoundQuery,
    logical_plan: cognivium_query::LogicalPlan,
    statistics: QueryStatistics,
    indexes: QueryIndexes,
) -> Result<PlannedQuery> {
    let physical = BuiltinCostPlanner
        .plan(&query, &logical_plan, &statistics)
        .map_err(query_error)?;
    let estimated_rows = usize::try_from(physical.estimated_rows).unwrap_or(usize::MAX);
    let mut trace = QueryPlanTrace {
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
        claim_index_generation: indexes.claim.descriptor().generation.0,
        claim_vector_index_generation: indexes.claim_vector.descriptor().generation.0,
        resource_index_generation: indexes.resource.descriptor().generation.0,
        index_watermarks: BTreeMap::from([
            (
                "claim-current".into(),
                indexes.claim.watermark().delta_seq.0,
            ),
            (
                "claim-vector".into(),
                indexes.claim_vector.watermark().delta_seq.0,
            ),
            (
                "resource-current".into(),
                indexes.resource.watermark().delta_seq.0,
            ),
        ]),
        degraded: false,
        degradation_reason: None,
    };
    if let Some(watermark) = capability_watermark(
        indexes.scalar.as_ref(),
        Domain::Claim,
        QueryCapability::Exact,
    ) {
        trace
            .index_watermarks
            .insert("claim-scalar".into(), watermark);
    }
    Ok(PlannedQuery {
        query,
        physical,
        trace,
        claim_index: indexes.scalar,
        resource_index: indexes.resource,
    })
}
