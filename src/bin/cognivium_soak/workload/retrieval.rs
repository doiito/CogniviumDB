use std::collections::BTreeMap;

use cognivium_soak_certification::{OperationCounts, OperationLatencyClass, WorkloadPlan};
use cogniviumdb::Database;
use cogniviumdb::model::{EvidenceBundle, QueryRequest, RetrievalMode, RetrievalRequest};

use super::BusinessWitness;
use super::indexes::ActiveIndexExpectations;
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::worker_latency::OperationLatencyRecorder;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    workload: &WorkloadPlan,
    expected_head: u64,
    ingests: &[BusinessWitness],
    index_expectation: Option<&ActiveIndexExpectations>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    execute_current_queries(
        database,
        workload,
        expected_head,
        ingests,
        oracle,
        operations,
        operation_latency,
    )?;
    execute_historical_queries(
        database,
        workload,
        ingests,
        oracle,
        operations,
        operation_latency,
    )?;
    if let Some(expectation) = index_expectation {
        if let Some(response) = expectation.validate_vector_base(database, workload)? {
            oracle.retrieval(&response);
        }
        for response in expectation.validate_memory_fulltext(database, workload, expected_head)? {
            oracle.memory_search(b"memory-fulltext-rotation", &response)?;
        }
        for response in expectation.validate_memory_temporal(database, workload, expected_head)? {
            oracle.memory_search(b"memory-temporal-rotation", &response)?;
        }
        for response in
            expectation.validate_resource_scalar(database, workload, expected_head, ingests)?
        {
            oracle.query(b"resource-scalar", &response)?;
        }
    }
    execute_retrieval_queries(
        database,
        workload,
        ingests,
        index_expectation,
        oracle,
        operations,
        operation_latency,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_current_queries(
    database: &Database,
    workload: &WorkloadPlan,
    expected_head: u64,
    ingests: &[BusinessWitness],
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    for ordinal in 0..workload.current_queries_per_window {
        let item = &ingests[ordinal as usize % ingests.len()];
        let query = format!(
            "MATCH (c:Claim) RETURN c.id ORDER BY c.id LIMIT {}",
            workload.max_results_per_operation
        );
        operation_latency.measure(OperationLatencyClass::Query, || {
            let response = database.query(&item.tenant, &query_request(workload, query)?)?;
            if response.snapshot_seq != expected_head
                || response.rows.is_empty()
                || response.plan.degraded
            {
                return Err(AppError::corrupt(
                    "current query did not return an undegraded current snapshot",
                ));
            }
            oracle.query(b"current", &response)?;
            Ok(())
        })?;
        operations.query = operations
            .query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("query operation count overflows"))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_historical_queries(
    database: &Database,
    workload: &WorkloadPlan,
    ingests: &[BusinessWitness],
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    let first = ingests
        .first()
        .ok_or_else(|| AppError::corrupt("historical query has no fixed snapshot"))?;
    for _ in 0..workload.historical_queries_per_window {
        let query = format!(
            "MATCH (c:Claim) AS OF SYSTEM TIME {} RETURN c.id ORDER BY c.id LIMIT {}",
            first.commit_seq, workload.max_results_per_operation
        );
        operation_latency.measure(OperationLatencyClass::Query, || {
            let response = database.query(&first.tenant, &query_request(workload, query)?)?;
            if response.snapshot_seq != first.commit_seq
                || response.rows.is_empty()
                || response.plan.degraded
            {
                return Err(AppError::corrupt(
                    "historical query did not preserve its fixed old snapshot",
                ));
            }
            oracle.query(b"historical", &response)?;
            Ok(())
        })?;
        operations.historical_query = operations
            .historical_query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("historical query count overflows"))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn execute_retrieval_queries(
    database: &Database,
    workload: &WorkloadPlan,
    ingests: &[BusinessWitness],
    index_expectation: Option<&ActiveIndexExpectations>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    let expected_head = database.metrics()?.commit_seq;
    for ordinal in 0..workload.retrieval_queries_per_window {
        let item = &ingests[ordinal as usize % ingests.len()];
        operation_latency.measure(OperationLatencyClass::Query, || {
            let probe = index_expectation
                .map(|expectation| expectation.begin(database))
                .transpose()?;
            let response = database.retrieve(&item.tenant, &retrieval_request(workload, item)?)?;
            validate_retrieval(&response, &item.claim_id, expected_head)?;
            if let (Some(expectation), Some(probe)) = (index_expectation, probe) {
                expectation.validate_retrieval(database, probe, &response, &item.claim_id)?;
            }
            oracle.retrieval(&response);
            Ok(())
        })?;
        operations.query = operations
            .query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("retrieval operation count overflows"))?;
    }
    Ok(())
}

fn query_request(workload: &WorkloadPlan, cypher: String) -> Result<QueryRequest> {
    let max_rows = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("query row limit exceeds this platform"))?;
    let max_scan_rows = usize::try_from(workload.max_query_scan_rows)
        .map_err(|_| AppError::limit("query scan limit exceeds this platform"))?;
    let max_join_build_rows = usize::try_from(workload.max_query_join_rows)
        .map_err(|_| AppError::limit("query join limit exceeds this platform"))?;
    Ok(QueryRequest {
        cypher,
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows,
        max_scan_rows,
        max_join_build_rows,
        max_path_frontier: max_join_build_rows,
        max_expanded_edges: max_scan_rows,
        max_sort_rows: max_scan_rows,
        deadline_ms: workload.window_deadline_ms.min(30_000),
        consistency: "strict".into(),
    })
}

pub(super) fn retrieval_request(
    workload: &WorkloadPlan,
    item: &BusinessWitness,
) -> Result<RetrievalRequest> {
    let maximum = usize::try_from(workload.max_results_per_operation)
        .map_err(|_| AppError::limit("retrieval result limit exceeds this platform"))?;
    Ok(RetrievalRequest {
        query: item.token.clone(),
        query_vector: item.embedding.clone(),
        max_hops: 1,
        max_candidates: maximum,
        max_evidence: maximum,
        valid_time: Some(1),
        snapshot_seq: None,
        mode: RetrievalMode::Strict,
    })
}

pub(super) fn validate_retrieval(
    response: &EvidenceBundle,
    expected_claim: &str,
    expected_head: u64,
) -> Result<()> {
    if response.snapshot_seq != expected_head
        || response.truncated
        || !response.degradation.is_empty()
        || response.trace.index_degradation_reason.is_some()
        || !response
            .facts
            .iter()
            .any(|fact| fact.claim.id == expected_claim)
    {
        return Err(AppError::corrupt(
            "strict retrieval did not return its stable claim without degradation",
        ));
    }
    Ok(())
}
