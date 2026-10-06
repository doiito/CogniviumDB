use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::{
    OperationCounts, OperationLatencyClass, SoakPlan, WindowRequest, WorkloadPlan,
};
use cogniviumdb::Database;

use super::lifecycle::{execute_lifecycle, validate_planned_sequence};
use super::oracle::ActiveIndexExpectations;
use super::registry::{IndexOracle, select, specs};
use crate::error::{AppError, Result};
use crate::oracle::WindowOracle;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{MutationKind, WindowProgram};
use crate::worker_latency::OperationLatencyRecorder;

#[allow(clippy::too_many_arguments)]
pub(crate) fn execute(
    database: &Database,
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &WindowRequest,
    program: &WindowProgram,
    runtime: Option<&RuntimeConfig>,
    oracle: &mut WindowOracle,
    operations: &mut OperationCounts,
    operation_latency: &mut OperationLatencyRecorder,
) -> Result<Option<ActiveIndexExpectations>> {
    if let Some(runtime) = runtime {
        runtime.validate_plan(plan)?;
    }
    if super::super::due(request.sequence, workload.index_every_windows)? {
        let spec = *select(request.sequence, workload.index_every_windows)?;
        ActiveIndexExpectations::ensure_supported(spec.oracle)?;
        let build = program.mutation(MutationKind::IndexBuild, request.sequence, 0)?;
        let activate = program.mutation(MutationKind::IndexActivate, request.sequence, 0)?;
        let reclaim = program.mutation(MutationKind::IndexReclaim, request.sequence, 0)?;
        validate_planned_sequence(build, activate, reclaim)?;

        operation_latency.measure(OperationLatencyClass::Maintenance, || {
            execute_lifecycle(
                database, plan, workload, spec, build, activate, reclaim, runtime, oracle,
            )
        })?;
        operations.index_operation = operations
            .index_operation
            .checked_add(1)
            .ok_or_else(|| AppError::limit("index operation count overflows"))?;
    }
    collect_active_expectations(database)?
        .map(|expectation| {
            expectation
                .bind_query_plan(plan, workload)?
                .bind_memory_window(workload, program)?
                .bind_sparse_runtime(database, runtime.and_then(RuntimeConfig::learned_sparse))
        })
        .transpose()
}

pub(crate) fn collect_active_expectations(
    database: &Database,
) -> Result<Option<ActiveIndexExpectations>> {
    let mut entries = Vec::new();
    let health = database.index_health("system")?;
    for spec in specs()? {
        let records = database.index_generations("system", spec.index_id)?;
        if let Some(active) = records
            .iter()
            .find(|record| record.state == LifecycleState::Active)
        {
            ActiveIndexExpectations::ensure_supported(spec.oracle)?;
            let fresh = if spec.oracle == IndexOracle::GraphAnalytics {
                let runtime = health
                    .iter()
                    .find(|record| record.index_id == spec.index_id)
                    .ok_or_else(|| {
                        AppError::corrupt("active graph analytics index is absent from health")
                    })?;
                match runtime.status {
                    cogniviumdb::model::IndexHealthStatus::Healthy => true,
                    cogniviumdb::model::IndexHealthStatus::RebuildPending => false,
                    _ => {
                        return Err(AppError::corrupt(
                            "active graph analytics index has an unsupported runtime status",
                        ));
                    }
                }
            } else {
                true
            };
            entries.push((
                spec.oracle,
                active.descriptor.generation.0,
                active.watermark.base_seq.0,
                active.watermark.delta_seq.0,
                fresh,
            ));
        }
    }
    if entries.is_empty() {
        Ok(None)
    } else {
        ActiveIndexExpectations::new(entries).map(Some)
    }
}
