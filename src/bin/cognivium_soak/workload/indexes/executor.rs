use cognivium_index_catalog::LifecycleState;
use cognivium_soak_certification::{
    AnalyticsMaintenance, OperationCounts, OperationLatencyClass, SoakPlan, WindowRequest,
    WorkloadPlan,
};
use cogniviumdb::Database;

use super::graph_maintenance;
use super::lifecycle::execute_lifecycle;
use super::lifecycle_progress::LifecycleProgress;
use super::oracle::ActiveIndexExpectations;
use crate::error::{AppError, Result};
use crate::index_registry::{IndexOracle, specs};
use crate::oracle::WindowOracle;
use crate::runtime_config::RuntimeConfig;
use crate::window_program::{LifecyclePurpose, WindowProgram};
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
    request.validate(plan, workload)?;
    if program.execution_sequence() != request.sequence
        || program.request_digest() != request.digest(plan, workload)?
    {
        return Err(AppError::corrupt(
            "index plan differs from the window request",
        ));
    }
    let maintenance = program.maintenance_plan()?;
    let mut progress = LifecycleProgress::new(program)?;
    let has_rotation = maintenance
        .actions()
        .any(|action| action.purpose() == LifecyclePurpose::Rotation);
    let next_index_count = operations
        .index_operation
        .checked_add(u64::from(has_rotation))
        .ok_or_else(|| AppError::limit("index operation count overflows"))?;
    let next_graph_count = operations
        .graph_query
        .checked_add(u64::from(!matches!(
            maintenance.analytics(),
            AnalyticsMaintenance::NotDue
        )))
        .ok_or_else(|| AppError::limit("graph maintenance operation count overflows"))?;
    let execute_action = |action, oracle: &mut WindowOracle| {
        execute_lifecycle(database, plan, workload, action, program, runtime, oracle)
    };
    let expectation = match maintenance.analytics() {
        AnalyticsMaintenance::NotDue => {
            for action in maintenance.actions().copied() {
                if action.purpose() != LifecyclePurpose::Rotation {
                    return Err(AppError::corrupt(
                        "non-periodic window contains a periodic lifecycle",
                    ));
                }
                operation_latency.measure(OperationLatencyClass::Maintenance, || {
                    progress.record(execute_action(action, oracle)?)
                })?;
                operations.index_operation = next_index_count;
            }
            progress.finish(database)?;
            collect_active_expectations(database)?
        }
        AnalyticsMaintenance::Separate { .. } => {
            let mut actions = maintenance.actions().copied().peekable();
            if actions
                .peek()
                .is_some_and(|action| action.purpose() == LifecyclePurpose::Rotation)
            {
                let action = actions
                    .next()
                    .ok_or_else(|| AppError::corrupt("ordinary action disappeared"))?;
                operation_latency.measure(OperationLatencyClass::Maintenance, || {
                    progress.record(execute_action(action, oracle)?)
                })?;
                operations.index_operation = next_index_count;
            }
            let fresh = operation_latency.measure(OperationLatencyClass::Query, || {
                for action in actions {
                    if action.purpose() == LifecyclePurpose::Rotation {
                        return Err(AppError::corrupt(
                            "ordinary lifecycle follows periodic work",
                        ));
                    }
                    progress.record(execute_action(action, oracle)?)?;
                }
                graph_maintenance::read_fresh(
                    database,
                    workload,
                    program,
                    progress.finish(database)?,
                    oracle,
                )
            })?;
            operations.graph_query = next_graph_count;
            Some(fresh)
        }
        AnalyticsMaintenance::ReuseRotation { slot } => {
            let mut actions = maintenance.actions().copied();
            let action = actions
                .next()
                .filter(|action| {
                    action.purpose() == LifecyclePurpose::Rotation && action.slot() == slot
                })
                .ok_or_else(|| {
                    AppError::corrupt("shared graph refresh has no matching rotation")
                })?;
            if actions.next().is_some() {
                return Err(AppError::corrupt(
                    "shared graph refresh repeats lifecycle work",
                ));
            }
            let fresh = operation_latency.measure_followed(
                OperationLatencyClass::Query,
                Some(OperationLatencyClass::Maintenance),
                || {
                    progress.record(execute_action(action, oracle)?)?;
                    Ok((progress.finish(database)?, oracle))
                },
                |(completed, oracle)| {
                    graph_maintenance::read_fresh(database, workload, program, completed, oracle)
                },
            )?;
            operations.index_operation = next_index_count;
            operations.graph_query = next_graph_count;
            Some(fresh)
        }
    };
    expectation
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
        let mut active_records = records
            .iter()
            .filter(|record| record.state == LifecycleState::Active);
        if let Some(active) = active_records.next() {
            if active_records.next().is_some() {
                return Err(AppError::corrupt(
                    "index expectation has multiple active generations",
                ));
            }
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
