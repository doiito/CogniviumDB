use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use cognivium_soak_certification::{
    Architecture, AuthorityStatePolicy, CertificationTier, ControlLimits, CoverageMinimums,
    SoakPlan, WINDOW_EVENT_BYTES, WINDOW_REQUEST_BYTES, WorkloadKey, WorkloadPlan,
    WorkloadProvider, WorkloadRegistry,
};

use crate::cli::{InitArgs, ProfileArg, TierArg};
use crate::error::{AppError, Result};
use crate::runtime_config::expected_formats_digest;
use crate::window_program::{ProgramKind, WindowProgram};

mod core_durable;
mod production_complete;

use core_durable::CoreDurableProfile;
use production_complete::ProductionCompleteProfile;

trait ProductProfile: Debug + Send + Sync {
    fn selector(&self) -> ProfileArg;
    fn workload_key(&self) -> &WorkloadKey;
    fn build_workload(&self, args: &InitArgs) -> Result<WorkloadPlan>;
    fn default_min_windows(&self, args: &InitArgs, workload: &WorkloadPlan) -> Result<u64>;
    fn coverage(
        &self,
        tier: CertificationTier,
        min_windows: u64,
        workload: &WorkloadPlan,
    ) -> Result<CoverageMinimums>;
    fn validate_plan(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()>;
    fn program_kind(&self) -> ProgramKind;
    fn execution_ready(&self) -> bool;
}

#[derive(Debug, Default)]
struct ProductProfileRegistry {
    validators: WorkloadRegistry,
    by_selector: BTreeMap<ProfileArg, Arc<dyn ProductProfile>>,
    by_key: BTreeMap<WorkloadKey, Arc<dyn ProductProfile>>,
}

impl ProductProfileRegistry {
    fn production() -> Result<Self> {
        let mut registry = Self::default();
        registry.register(CoreDurableProfile::new())?;
        registry.register(ProductionCompleteProfile::new())?;
        Ok(registry)
    }

    fn register<P>(&mut self, profile: P) -> Result<()>
    where
        P: ProductProfile + WorkloadProvider + 'static,
    {
        let concrete = Arc::new(profile);
        let selector = concrete.selector();
        let key = concrete.workload_key().clone();
        if self.by_selector.contains_key(&selector) || self.by_key.contains_key(&key) {
            return Err(AppError::invalid(
                "soak product profile is already registered",
            ));
        }
        let validator: Arc<dyn WorkloadProvider> = concrete.clone();
        self.validators.register(validator)?;
        let product: Arc<dyn ProductProfile> = concrete;
        self.by_selector.insert(selector, product.clone());
        self.by_key.insert(key, product);
        Ok(())
    }

    fn selected(&self, selector: ProfileArg) -> Result<Arc<dyn ProductProfile>> {
        self.by_selector
            .get(&selector)
            .cloned()
            .ok_or_else(|| AppError::invalid("soak product profile is not registered"))
    }

    fn persisted(&self, workload: &WorkloadPlan) -> Result<Arc<dyn ProductProfile>> {
        drop(self.validators.provider(workload)?);
        self.by_key
            .get(&workload.key)
            .cloned()
            .ok_or_else(|| AppError::invalid("persisted soak profile is not registered"))
    }
}

pub fn build_workload(args: &InitArgs) -> Result<WorkloadPlan> {
    ProductProfileRegistry::production()?
        .selected(args.profile)?
        .build_workload(args)
}

pub fn build_plan(
    args: &InitArgs,
    workload: &WorkloadPlan,
    database_config_digest: [u8; 32],
    run_id: [u8; 16],
) -> Result<SoakPlan> {
    let registry = ProductProfileRegistry::production()?;
    let profile = registry.selected(args.profile)?;
    if profile.workload_key() != &workload.key {
        return Err(AppError::invalid(
            "selected soak profile differs from the constructed workload",
        ));
    }
    let tier = tier(args.tier);
    let min_windows = args
        .min_windows
        .unwrap_or(profile.default_min_windows(args, workload)?);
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
        coverage: profile.coverage(tier, min_windows, workload)?,
    };
    plan.validate()?;
    workload.validate_for_plan(&plan)?;
    profile.validate_plan(&plan, workload)?;
    Ok(plan)
}

pub fn validate_for_plan(plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
    workload.validate_for_plan(plan)?;
    ProductProfileRegistry::production()?
        .persisted(workload)?
        .validate_plan(plan, workload)
}

pub fn ensure_execution_ready(workload: &WorkloadPlan) -> Result<()> {
    let profile = ProductProfileRegistry::production()?.persisted(workload)?;
    if !profile.execution_ready() {
        return Err(AppError::invalid(format!(
            "{}@{}.{} is not executable until its complete operation modules and recovery proof are installed",
            workload.key.id, workload.key.major, workload.key.minor
        )));
    }
    Ok(())
}

pub fn display_name(workload: &WorkloadPlan) -> String {
    format!(
        "{}@{}.{}",
        workload.key.id, workload.key.major, workload.key.minor
    )
}

pub fn window_program(
    plan: &SoakPlan,
    workload: &WorkloadPlan,
    request: &cognivium_soak_certification::WindowRequest,
    database_head_before: u64,
) -> Result<WindowProgram> {
    let profile = ProductProfileRegistry::production()?.persisted(workload)?;
    WindowProgram::build(
        profile.program_kind(),
        plan,
        workload,
        request,
        database_head_before,
    )
}

#[derive(Debug, Clone, Copy)]
struct WorkloadDefaults {
    tenant_count: u16,
    embedding_dimensions: u16,
    max_backup_generations: u16,
    ingests_per_window: u32,
    current_queries_per_window: u32,
    historical_queries_per_window: u32,
    retrieval_queries_per_window: u32,
    memory_operations_per_window: u32,
    graph_queries_per_window: u32,
    verify_every_windows: u32,
    checkpoint_every_windows: u32,
    backup_every_windows: u32,
    restore_every_windows: u32,
    index_every_windows: u32,
    memory_maintenance_every_windows: u32,
    graph_maintenance_every_windows: u32,
    fault_every_windows: u32,
    max_results_per_operation: u32,
    max_text_bytes: u32,
    max_query_scan_rows: u64,
    max_query_join_rows: u64,
}

fn workload_from_defaults(
    args: &InitArgs,
    key: WorkloadKey,
    defaults: WorkloadDefaults,
) -> Result<WorkloadPlan> {
    let direct = [
        args.ingests_per_window
            .unwrap_or(defaults.ingests_per_window),
        args.current_queries_per_window
            .unwrap_or(defaults.current_queries_per_window),
        args.historical_queries_per_window
            .unwrap_or(defaults.historical_queries_per_window),
        args.retrieval_queries_per_window
            .unwrap_or(defaults.retrieval_queries_per_window),
        args.memory_operations_per_window
            .unwrap_or(defaults.memory_operations_per_window),
        args.graph_queries_per_window
            .unwrap_or(defaults.graph_queries_per_window),
    ];
    let periods = [
        args.verify_every_windows
            .unwrap_or(defaults.verify_every_windows),
        args.checkpoint_every_windows
            .unwrap_or(defaults.checkpoint_every_windows),
        args.backup_every_windows
            .unwrap_or(defaults.backup_every_windows),
        args.restore_every_windows
            .unwrap_or(defaults.restore_every_windows),
        args.index_every_windows
            .unwrap_or(defaults.index_every_windows),
        args.memory_maintenance_every_windows
            .unwrap_or(defaults.memory_maintenance_every_windows),
        args.graph_maintenance_every_windows
            .unwrap_or(defaults.graph_maintenance_every_windows),
        args.fault_every_windows
            .unwrap_or(defaults.fault_every_windows),
    ];
    let direct_total = direct
        .into_iter()
        .try_fold(0_u64, |total, value| total.checked_add(u64::from(value)));
    let periodic_total = periods.iter().filter(|period| **period != 0).count() as u64;
    let max_window_operations = direct_total
        .and_then(|total| total.checked_add(periodic_total))
        .and_then(|total| total.checked_add(1))
        .ok_or_else(|| AppError::limit("soak workload operation bound overflows"))?;
    let workload = WorkloadPlan {
        key,
        tenant_count: args.tenant_count.unwrap_or(defaults.tenant_count),
        embedding_dimensions: args
            .embedding_dimensions
            .unwrap_or(defaults.embedding_dimensions),
        max_backup_generations: args
            .max_backup_generations
            .unwrap_or(defaults.max_backup_generations),
        ingests_per_window: direct[0],
        current_queries_per_window: direct[1],
        historical_queries_per_window: direct[2],
        retrieval_queries_per_window: direct[3],
        memory_operations_per_window: direct[4],
        graph_queries_per_window: direct[5],
        verify_every_windows: periods[0],
        checkpoint_every_windows: periods[1],
        backup_every_windows: periods[2],
        restore_every_windows: periods[3],
        index_every_windows: periods[4],
        memory_maintenance_every_windows: periods[5],
        graph_maintenance_every_windows: periods[6],
        fault_every_windows: periods[7],
        max_results_per_operation: args
            .max_results_per_operation
            .unwrap_or(defaults.max_results_per_operation),
        max_text_bytes: args.max_text_bytes.unwrap_or(defaults.max_text_bytes),
        max_query_scan_rows: args
            .max_query_scan_rows
            .unwrap_or(defaults.max_query_scan_rows),
        max_query_join_rows: args
            .max_query_join_rows
            .unwrap_or(defaults.max_query_join_rows),
        max_window_operations,
        window_deadline_ms: args.window_deadline_ms,
        allowed_degradation_mask: 0,
    };
    workload.validate()?;
    Ok(workload)
}

const fn tier(value: TierArg) -> CertificationTier {
    match value {
        TierArg::Smoke => CertificationTier::Smoke,
        TierArg::Initial24h => CertificationTier::Initial24h,
        TierArg::Candidate7d => CertificationTier::Candidate7d,
        TierArg::Production30d => CertificationTier::Production30d,
    }
}

fn invalid_workload(message: impl Into<String>) -> cognivium_common::StableError {
    cognivium_common::StableError::new("INVALID_SOAK_WORKLOAD", message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_registry_contains_unique_canonical_profiles() {
        let registry = ProductProfileRegistry::production().unwrap();
        assert_eq!(registry.by_selector.len(), 2);
        assert_eq!(registry.by_key.len(), 2);
        for profile in registry.by_key.values() {
            profile.workload_key().validate().unwrap();
        }
    }
}
