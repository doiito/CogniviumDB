use cognivium_soak_certification::{OperationCounts, OperationLatencyClass, WorkloadPlan};
use cogniviumdb::Database;

use super::BusinessWitness;
use super::indexes::{ActiveIndexExpectations, GraphAnalyticsEvidence};
use super::retrieval::{retrieval_request, validate_retrieval};
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::worker_latency::OperationLatencyRecorder;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    workload: &WorkloadPlan,
    expected_head: u64,
    witnesses: &[BusinessWitness],
    index_expectation: Option<&ActiveIndexExpectations>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    for ordinal in 0..workload.graph_queries_per_window {
        let witness = &witnesses[ordinal as usize % witnesses.len()];
        let mut request = retrieval_request(workload, witness)?;
        request.max_hops = 2;
        operation_latency.measure(OperationLatencyClass::Query, || {
            let probe = index_expectation
                .map(|expectation| expectation.begin(database))
                .transpose()?;
            let response = database.retrieve(&witness.tenant, &request)?;
            validate_retrieval(&response, &witness.claim_id, expected_head)?;
            if let (Some(expectation), Some(probe)) = (index_expectation, probe) {
                oracle.saturated_graph(expectation.validate_retrieval(
                    database,
                    probe,
                    &response,
                    &witness.tenant,
                    &witness.claim_id,
                )?);
                match expectation.validate_graph_analytics(database, &witness.tenant)? {
                    GraphAnalyticsEvidence::NotConfigured => {}
                    GraphAnalyticsEvidence::Fresh(responses) => {
                        for analytics in responses {
                            oracle.graph_analytics(&analytics)?;
                        }
                    }
                    GraphAnalyticsEvidence::Stale {
                        generation,
                        runtime_watermark,
                        trigger_sequence,
                    } => oracle.graph_analytics_stale(
                        generation,
                        runtime_watermark,
                        trigger_sequence,
                    ),
                }
            }
            if response.trace.graph_access_operator.is_none()
                || response
                    .trace
                    .graph_adjacency_visits
                    .is_none_or(|visits| visits == 0)
            {
                return Err(AppError::corrupt(
                    "GraphRAG query did not exercise a verified graph access path",
                ));
            }
            oracle.graph_retrieval(&response);
            Ok(())
        })?;
        operations.graph_query = operations
            .graph_query
            .checked_add(1)
            .ok_or_else(|| AppError::limit("graph query operation count overflows"))?;
    }
    Ok(())
}
