use std::sync::RwLockReadGuard;

use super::*;

/// Executes one compiled query through the selected access path, then the
/// fixed-snapshot typed authority path, and finally the resident authority
/// fallback. Storage I/O never runs while the Engine state guard is held.
pub(super) fn execute(
    database: &Database,
    state: RwLockReadGuard<'_, State>,
    tenant: &str,
    query: &BoundQuery,
    physical: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<(QueryExecution, Option<StorageTypedScanTrace>)> {
    let index_failure = if query.relationship.is_none() && !physical.access_paths.is_empty() {
        match try_execute_index_query(&state, tenant, query, physical, context)? {
            IndexAccessAttempt::Executed(execution) => return Ok((execution, None)),
            IndexAccessAttempt::Fallback(reason) => Some(reason),
        }
    } else {
        None
    };

    let typed = storage_typed::prepare(
        &database.storage,
        &database.config.storage,
        state.commit_seq,
        tenant,
        query,
        context.started,
        context.deadline,
    )?;
    match typed {
        storage_typed::Preparation::Ready(plan) => {
            drop(state);
            match storage_typed::execute(
                plan,
                tenant,
                query,
                context.limits,
                &database.query_result_memory,
            )? {
                storage_typed::Attempt::Executed(mut execution, receipt) => {
                    if let Some(reason) = index_failure {
                        mark_degraded(&mut execution, reason);
                    }
                    Ok((execution, Some(*receipt)))
                }
                storage_typed::Attempt::AdmissionFallback(typed_reason) => {
                    let state = database.state.read().map_err(lock_error)?;
                    validate_fixed_snapshot(&state, query)?;
                    let reason = index_failure.unwrap_or(typed_reason);
                    Ok((
                        authority_scan::execute(&state, tenant, query, context, Some(reason))?,
                        None,
                    ))
                }
            }
        }
        storage_typed::Preparation::Fallback(typed_reason) => {
            let reason = index_failure.unwrap_or(typed_reason);
            Ok((
                authority_scan::execute(&state, tenant, query, context, Some(reason))?,
                None,
            ))
        }
        storage_typed::Preparation::NotApplicable => Ok((
            execute_bound_query(&state, tenant, query, physical, context)?,
            None,
        )),
    }
}

fn validate_fixed_snapshot(state: &State, query: &BoundQuery) -> Result<()> {
    if state.commit_seq < query.snapshot {
        return Err(Error::Conflict(
            "query authority state is behind its fixed snapshot".into(),
        ));
    }
    Ok(())
}

fn mark_degraded(execution: &mut QueryExecution, reason: &'static str) {
    execution.degraded = true;
    execution.degradation_reason = Some(reason.into());
}
