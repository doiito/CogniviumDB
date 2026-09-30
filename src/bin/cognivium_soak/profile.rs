use cognivium_soak_certification::{
    Architecture, AuthorityStatePolicy, CertificationTier, ControlLimits, CoverageMinimums,
    SoakPlan, WINDOW_EVENT_BYTES, WINDOW_REQUEST_BYTES, WorkloadKey, WorkloadPlan,
};

use crate::cli::{InitArgs, TierArg};
use crate::error::{AppError, Result};
use crate::runtime_config::expected_formats_digest;

pub const PROFILE_ID: &str = "core-durable";
pub const PROFILE_MAJOR: u16 = 1;
pub const PROFILE_MINOR: u16 = 0;

pub fn build_workload(args: &InitArgs) -> Result<WorkloadPlan> {
    let direct = u64::from(args.ingests_per_window)
        .checked_add(u64::from(args.current_queries_per_window))
        .and_then(|value| value.checked_add(u64::from(args.historical_queries_per_window)))
        .and_then(|value| value.checked_add(u64::from(args.retrieval_queries_per_window)))
        .ok_or_else(|| AppError::limit("core workload operation count overflows"))?;
    let periodic = [
        args.verify_every_windows,
        args.checkpoint_every_windows,
        args.backup_every_windows,
        args.restore_every_windows,
    ]
    .into_iter()
    .filter(|period| *period != 0)
    .count() as u64;
    let max_window_operations = direct
        .checked_add(periodic)
        .and_then(|value| value.checked_add(1))
        .ok_or_else(|| AppError::limit("core workload operation bound overflows"))?;
    let workload = WorkloadPlan {
        key: WorkloadKey {
            id: PROFILE_ID.into(),
            major: PROFILE_MAJOR,
            minor: PROFILE_MINOR,
        },
        tenant_count: args.tenant_count,
        embedding_dimensions: args.embedding_dimensions,
        max_backup_generations: args.max_backup_generations,
        ingests_per_window: args.ingests_per_window,
        current_queries_per_window: args.current_queries_per_window,
        historical_queries_per_window: args.historical_queries_per_window,
        retrieval_queries_per_window: args.retrieval_queries_per_window,
        memory_operations_per_window: 0,
        graph_queries_per_window: 0,
        verify_every_windows: args.verify_every_windows,
        checkpoint_every_windows: args.checkpoint_every_windows,
        backup_every_windows: args.backup_every_windows,
        restore_every_windows: args.restore_every_windows,
        index_every_windows: 0,
        memory_maintenance_every_windows: 0,
        graph_maintenance_every_windows: 0,
        fault_every_windows: 0,
        max_results_per_operation: args.max_results_per_operation,
        max_text_bytes: args.max_text_bytes,
        max_query_scan_rows: args.max_query_scan_rows,
        max_query_join_rows: args.max_query_join_rows,
        max_window_operations,
        window_deadline_ms: args.window_deadline_ms,
        allowed_degradation_mask: 0,
    };
    workload.validate()?;
    validate_shape(&workload)?;
    Ok(workload)
}

pub fn build_plan(
    args: &InitArgs,
    workload: &WorkloadPlan,
    database_config_digest: [u8; 32],
    run_id: [u8; 16],
) -> Result<SoakPlan> {
    let tier = tier(args.tier);
    if tier != CertificationTier::Smoke {
        return Err(AppError::invalid(
            "core-durable@1.0 is a pre-release smoke profile and cannot issue a duration certificate",
        ));
    }
    let min_windows = args.min_windows.unwrap_or(3);
    let max_events = args
        .max_events
        .unwrap_or_else(|| min_windows.saturating_mul(2).max(16));
    let diagnostic_bytes = max_events
        .checked_mul(u64::from(args.max_attempts_per_event))
        .and_then(|records| records.checked_mul(512))
        .ok_or_else(|| AppError::limit("diagnostic capacity overflows"))?;
    let request_bytes = max_events
        .checked_mul(WINDOW_REQUEST_BYTES as u64)
        .and_then(|bytes| bytes.checked_add(diagnostic_bytes))
        .ok_or_else(|| AppError::limit("request capacity overflows"))?;
    let max_control_bytes = max_events
        .checked_mul(WINDOW_EVENT_BYTES as u64)
        .and_then(|bytes| bytes.checked_add(diagnostic_bytes))
        .and_then(|bytes| bytes.checked_add(request_bytes))
        .and_then(|bytes| bytes.checked_add(512 + 512 + 64 + 1024 * 1024))
        .ok_or_else(|| AppError::limit("control capacity overflows"))?;
    let max_authority_records = max_events
        .checked_add(
            diagnostic_bytes / cognivium_soak_certification::WINDOW_DIAGNOSTIC_BYTES as u64,
        )
        .ok_or_else(|| AppError::limit("authority record capacity overflows"))?;
    let (revision, revision_bytes) = SoakPlan::parse_revision(&args.revision)?;
    let window_target_ns = args
        .window_target_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| AppError::limit("window target overflows"))?;
    let max_window_gap_ns = args
        .max_window_gap_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| AppError::limit("window gap overflows"))?;
    let full_rescan_active_ns = args
        .authority_full_rescan_ms
        .checked_mul(1_000_000)
        .ok_or_else(|| AppError::limit("authority full rescan interval overflows"))?;
    let plan = SoakPlan {
        run_id,
        revision,
        revision_bytes,
        dirty: args.dirty,
        architecture: Architecture::current()
            .ok_or_else(|| AppError::invalid("soak supports only x86-64 and ARM64"))?,
        tier,
        seed: args.seed,
        window_target_ns,
        max_window_gap_ns,
        min_windows,
        expected_formats_digest: expected_formats_digest(),
        workload_digest: workload.digest()?,
        database_config_digest,
        limits: ControlLimits {
            max_events,
            max_attempts_per_event: args.max_attempts_per_event,
            max_control_bytes,
            max_diagnostic_bytes: diagnostic_bytes,
        },
        authority_state: AuthorityStatePolicy {
            max_tail_records: args.authority_max_tail_records.min(max_authority_records),
            full_rescan_records: args
                .authority_full_rescan_records
                .min(max_authority_records),
            full_rescan_active_ns,
        },
        coverage: CoverageMinimums::default(),
    };
    plan.validate()?;
    workload.validate_for_plan(&plan)?;
    validate_for_plan(&plan, workload)?;
    Ok(plan)
}

pub fn validate_for_plan(plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
    workload.validate_for_plan(plan)?;
    validate_shape(workload)?;
    if plan.tier != CertificationTier::Smoke {
        return Err(AppError::invalid(
            "core-durable@1.0 cannot be used for a non-smoke certification",
        ));
    }
    let backup_occurrences = if workload.backup_every_windows == 0 {
        0
    } else {
        plan.limits.max_events / u64::from(workload.backup_every_windows)
    };
    if backup_occurrences > u64::from(workload.max_backup_generations) {
        return Err(AppError::limit(
            "core-durable@1.0 retains every backup and max_backup_generations does not cover max_events",
        ));
    }
    Ok(())
}

fn validate_shape(workload: &WorkloadPlan) -> Result<()> {
    if workload.key.id != PROFILE_ID
        || workload.key.major != PROFILE_MAJOR
        || workload.key.minor != PROFILE_MINOR
    {
        return Err(AppError::invalid("unknown core soak workload profile"));
    }
    if workload.tenant_count < 2
        || workload.ingests_per_window < u32::from(workload.tenant_count)
        || workload.ingests_per_window < 2
        || workload.current_queries_per_window == 0
        || workload.historical_queries_per_window == 0
        || workload.retrieval_queries_per_window == 0
        || workload.verify_every_windows == 0
        || workload.checkpoint_every_windows == 0
        || workload.backup_every_windows == 0
        || workload.restore_every_windows == 0
    {
        return Err(AppError::invalid(
            "core-durable@1.0 requires multi-tenant ingest, current/historical/strict retrieval, verify, checkpoint, backup and restore",
        ));
    }
    if workload.memory_operations_per_window != 0
        || workload.graph_queries_per_window != 0
        || workload.index_every_windows != 0
        || workload.memory_maintenance_every_windows != 0
        || workload.graph_maintenance_every_windows != 0
        || workload.fault_every_windows != 0
    {
        return Err(AppError::invalid(
            "core-durable@1.0 received an operation implemented by a later profile",
        ));
    }
    Ok(())
}

const fn tier(value: TierArg) -> CertificationTier {
    match value {
        TierArg::Smoke => CertificationTier::Smoke,
        TierArg::Initial24h => CertificationTier::Initial24h,
        TierArg::Candidate7d => CertificationTier::Candidate7d,
        TierArg::Production30d => CertificationTier::Production30d,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_identity_is_stable_and_lowercase() {
        let key = WorkloadKey {
            id: PROFILE_ID.into(),
            major: PROFILE_MAJOR,
            minor: PROFILE_MINOR,
        };
        key.validate().unwrap();
    }
}
