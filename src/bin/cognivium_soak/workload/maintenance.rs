use cognivium_soak_certification::{
    OperationCounts, OperationLatencyClass, WindowRequest, WorkloadPlan,
};
use cogniviumdb::Database;

use super::indexes::ActiveIndexExpectations;
use super::retrieval::{retrieval_request, validate_retrieval};
use super::{BusinessWitness, due, require_head};
use crate::backup_restore::{ensure_backup, ensure_restore};
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::runtime_config::RuntimeConfig;
use crate::worker_fault::WorkerFaultRuntime;
use crate::worker_latency::OperationLatencyRecorder;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    runtime: &RuntimeConfig,
    faults: &WorkerFaultRuntime,
    request: &WindowRequest,
    workload: &WorkloadPlan,
    database_head_after: u64,
    ingests: &[BusinessWitness],
    index_expectation: Option<&ActiveIndexExpectations>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<()> {
    if due(request.sequence, workload.checkpoint_every_windows)? {
        faults.before_checkpoint(database)?;
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            database.checkpoint()?;
            require_head(database, database_head_after, "checkpoint")?;
            faults.checkpoint_completed()?;
            oracle.maintenance(b"checkpoint", database_head_after, 1);
            Ok(())
        })?;
        operations.checkpoint = 1;
    }
    if due(request.sequence, workload.verify_every_windows)? {
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            let report = database.verify()?;
            if !report.valid || report.commit_seq != database_head_after {
                return Err(AppError::corrupt(
                    "full verification does not match the database head",
                ));
            }
            oracle.maintenance(
                b"verify",
                report.commit_seq,
                u64::try_from(report.transaction_count)
                    .map_err(|_| AppError::limit("verification transaction count exceeds u64"))?,
            );
            Ok(())
        })?;
        operations.verify = 1;
    }

    let mut backup = None;
    if due(request.sequence, workload.backup_every_windows)? {
        let evidence = operation_latency.measure(OperationLatencyClass::Maintenance, || {
            let evidence = ensure_backup(
                database,
                runtime,
                faults,
                request.sequence,
                database_head_after,
            )?;
            faults.backup_completed()?;
            oracle.maintenance(b"backup", database_head_after, evidence.files);
            oracle.maintenance(b"backup_bytes", database_head_after, evidence.bytes);
            Ok(evidence)
        })?;
        operations.backup = 1;
        backup = Some(evidence);
    }
    if due(request.sequence, workload.restore_every_windows)? {
        let evidence = backup
            .as_ref()
            .ok_or_else(|| AppError::corrupt("restore cadence has no same-window backup"))?;
        let representative = ingests
            .first()
            .ok_or_else(|| AppError::corrupt("restore has no representative ingest"))?;
        let retrieval = retrieval_request(workload, representative)?;
        let claim_id = representative.claim_id.clone();
        let tenant = representative.tenant.clone();
        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            // Restore may verify more than one candidate. Bind one stable proof pair,
            // never the number of callback invocations, into the window digest.
            let graph_proofs = std::cell::Cell::new(None);
            let restored = ensure_restore(
                runtime,
                faults,
                &evidence.path,
                request.sequence,
                database_head_after,
                |restored_database| {
                    let base_proof = index_expectation
                        .map(|expectation| {
                            expectation.validate_vector_base(restored_database, workload)
                        })
                        .transpose()?
                        .flatten()
                        .and_then(|base| base.saturation);
                    let probe = index_expectation
                        .map(|expectation| expectation.begin(restored_database))
                        .transpose()?;
                    let result = restored_database.retrieve(&tenant, &retrieval)?;
                    validate_retrieval(&result, &claim_id, database_head_after)?;
                    let mut retrieval_proof = None;
                    if let (Some(expectation), Some(probe)) = (index_expectation, probe) {
                        retrieval_proof = expectation.validate_retrieval(
                            restored_database,
                            probe,
                            &result,
                            &tenant,
                            &claim_id,
                        )?;
                        expectation.validate_graph_analytics(restored_database, &tenant)?;
                        expectation.validate_resource_scalar(
                            restored_database,
                            workload,
                            database_head_after,
                            ingests,
                        )?;
                        expectation.validate_memory_fulltext(
                            restored_database,
                            workload,
                            database_head_after,
                        )?;
                        expectation.validate_memory_temporal(
                            restored_database,
                            workload,
                            database_head_after,
                        )?;
                    }
                    let proofs = (base_proof, retrieval_proof);
                    if graph_proofs
                        .replace(Some(proofs))
                        .is_some_and(|prior| prior != proofs)
                    {
                        return Err(AppError::corrupt(
                            "restore graph authority proofs changed between candidates",
                        ));
                    }
                    Ok(())
                },
            )?;
            let (base, retrieval) = graph_proofs
                .get()
                .ok_or_else(|| AppError::corrupt("restore skipped its retrieval proof"))?;
            oracle.saturated_graph(base);
            oracle.saturated_graph(retrieval);
            faults.restore_completed()?;
            oracle.maintenance(b"restore", database_head_after, restored.files);
            oracle.maintenance(b"restore_bytes", database_head_after, restored.bytes);
            Ok(())
        })?;
        operations.restore = 1;
    }
    Ok(())
}
