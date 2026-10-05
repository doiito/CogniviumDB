use std::collections::{BTreeMap, BTreeSet};

use cognivium_soak_certification::WorkloadPlan;
use cogniviumdb::Database;
use cogniviumdb::model::{
    ExplainMode, PhysicalOperator, QueryRequest, QueryResponse, StatisticsSource,
};

use super::super::BusinessWitness;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResourceScalarExpectation {
    pub generation: u64,
    pub watermark: u64,
}

pub(super) fn validate(
    database: &Database,
    workload: &WorkloadPlan,
    authority_head: u64,
    witness: &BusinessWitness,
    expectation: ResourceScalarExpectation,
) -> Result<Vec<QueryResponse>> {
    let resource_id = witness.resource_id.as_deref().ok_or_else(|| {
        AppError::corrupt("Resource Scalar oracle lacks a planned Resource identity")
    })?;
    let resource_commit_seq = witness.resource_commit_seq.ok_or_else(|| {
        AppError::corrupt("Resource Scalar oracle lacks a planned Resource commit sequence")
    })?;
    if expectation.generation == 0 || expectation.watermark != authority_head {
        return Err(AppError::corrupt(
            "Resource Scalar expectation is not one current nonzero generation",
        ));
    }
    let valid_at = i64::try_from(witness.source_sequence)
        .map_err(|_| AppError::limit("Resource Scalar valid time exceeds i64"))?;

    let mut responses = Vec::with_capacity(4);

    let exact = query(
        database,
        workload,
        &witness.tenant,
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.knowledge_claim_id = $claim RETURN r.id ORDER BY r.id LIMIT 2".into(),
        BTreeMap::from([(
            "claim".into(),
            serde_json::Value::String(witness.claim_id.clone()),
        )]),
        valid_at,
    )?;
    validate_response(
        &exact,
        authority_head,
        expectation,
        PhysicalOperator::ExactIndexLookup,
        workload,
    )?;
    require_single_resource(&exact, resource_id, "exact")?;
    responses.push(exact);

    let range = query(
        database,
        workload,
        &witness.tenant,
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.soak_commit_seq >= $lower AND r.attr.soak_commit_seq <= $upper RETURN r.id ORDER BY r.id LIMIT 2".into(),
        BTreeMap::from([
            ("lower".into(), serde_json::Value::from(resource_commit_seq)),
            ("upper".into(), serde_json::Value::from(resource_commit_seq)),
        ]),
        valid_at,
    )?;
    validate_response(
        &range,
        authority_head,
        expectation,
        PhysicalOperator::RangeIndexLookup,
        workload,
    )?;
    require_single_resource(&range, resource_id, "numeric range")?;
    responses.push(range);

    let prefix = query(
        database,
        workload,
        &witness.tenant,
        "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.id STARTS WITH $prefix RETURN r.id ORDER BY r.id LIMIT 2".into(),
        BTreeMap::from([(
            "prefix".into(),
            serde_json::Value::String(resource_id.to_owned()),
        )]),
        valid_at,
    )?;
    validate_response(
        &prefix,
        authority_head,
        expectation,
        PhysicalOperator::PrefixIndexLookup,
        workload,
    )?;
    require_single_resource(&prefix, resource_id, "prefix")?;
    responses.push(prefix);

    let maximum = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("Resource Scalar result limit exceeds this platform"))?;
    let temporal = query(
        database,
        workload,
        &witness.tenant,
        format!("EXPLAIN ANALYZE MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT {maximum}"),
        BTreeMap::new(),
        valid_at,
    )?;
    validate_response(
        &temporal,
        authority_head,
        expectation,
        PhysicalOperator::TemporalIndexLookup,
        workload,
    )?;
    let identities = row_identities(&temporal)?;
    if !identities.contains(resource_id) || identities.len() != temporal.rows.len() {
        return Err(AppError::corrupt(
            "Resource Scalar temporal query lost or duplicated its expected Resource",
        ));
    }
    responses.push(temporal);

    Ok(responses)
}

fn query(
    database: &Database,
    workload: &WorkloadPlan,
    tenant: &str,
    cypher: String,
    parameters: BTreeMap<String, serde_json::Value>,
    valid_time: i64,
) -> Result<QueryResponse> {
    let max_rows = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("Resource Scalar row limit exceeds this platform"))?;
    let max_scan_rows = usize::try_from(workload.max_query_scan_rows)
        .map_err(|_| AppError::limit("Resource Scalar scan limit exceeds this platform"))?;
    let max_join_build_rows = usize::try_from(workload.max_query_join_rows)
        .map_err(|_| AppError::limit("Resource Scalar join limit exceeds this platform"))?;
    Ok(database.query(
        tenant,
        &QueryRequest {
            cypher,
            parameters,
            valid_time: Some(valid_time),
            max_rows,
            max_scan_rows,
            max_join_build_rows,
            max_path_frontier: max_join_build_rows,
            max_expanded_edges: max_scan_rows,
            max_sort_rows: max_scan_rows,
            deadline_ms: workload.window_deadline_ms.min(30_000),
            consistency: "strict".into(),
        },
    )?)
}

fn validate_response(
    response: &QueryResponse,
    authority_head: u64,
    expectation: ResourceScalarExpectation,
    operator: PhysicalOperator,
    workload: &WorkloadPlan,
) -> Result<()> {
    let maximum_scan = usize::try_from(workload.max_query_scan_rows)
        .map_err(|_| AppError::limit("Resource Scalar scan limit exceeds this platform"))?;
    let candidate_rows = response.plan.candidate_rows.ok_or_else(|| {
        AppError::corrupt(format!(
            "Resource Scalar {operator:?} query lacks candidate evidence: response={response:?}"
        ))
    })?;
    let scanned_rows = response.plan.scanned_rows.ok_or_else(|| {
        AppError::corrupt(format!(
            "Resource Scalar {operator:?} query lacks scan evidence: response={response:?}"
        ))
    })?;
    let watermark = response
        .plan
        .index_watermarks
        .get("resource-current")
        .copied();
    if response.mode != ExplainMode::Analyze
        || response.snapshot_seq != authority_head
        || response.plan.statistics_snapshot != authority_head
        || response.plan.statistics_stale
        || response.plan.statistics_source != StatisticsSource::IncrementalCatalog
        || response.plan.resource_index_generation != expectation.generation
        || watermark != Some(expectation.watermark)
        || response.plan.actual_access_operator != Some(operator)
        || !response.plan.physical_operators.contains(&operator)
        || response.plan.degraded
        || response.plan.degradation_reason.is_some()
        || response.plan.storage_typed_scan.is_some()
        || response.plan.actual_rows != Some(response.rows.len())
        || candidate_rows == 0
        || candidate_rows > maximum_scan
        || scanned_rows < response.rows.len()
        || scanned_rows > candidate_rows
        || response.plan.candidate_rows_by_path != vec![candidate_rows]
    {
        return Err(AppError::corrupt(format!(
            "Resource Scalar query did not use its current typed physical path: operator={operator:?}, expectation={expectation:?}, response={response:?}"
        )));
    }
    Ok(())
}

fn require_single_resource(
    response: &QueryResponse,
    resource_id: &str,
    family: &str,
) -> Result<()> {
    let expected = serde_json::json!({"id": resource_id});
    if response.rows != vec![expected] {
        return Err(AppError::corrupt(format!(
            "Resource Scalar {family} query differs from its authority identity"
        )));
    }
    Ok(())
}

fn row_identities(response: &QueryResponse) -> Result<BTreeSet<String>> {
    response
        .rows
        .iter()
        .map(|row| {
            row.get("id")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| {
                    AppError::corrupt("Resource Scalar query returned a non-identity row")
                })
        })
        .collect()
}
