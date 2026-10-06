use cognivium_soak_certification::{
    CertificationTier, CoverageMinimums, SoakPlan, WorkloadKey, WorkloadPlan, WorkloadProvider,
};

use super::{ProductProfile, WorkloadDefaults, invalid_workload, workload_from_defaults};
use crate::cli::{InitArgs, ProfileArg};
use crate::error::{AppError, Result};
use crate::index_registry;
use crate::window_program::{MAX_WINDOW_MUTATIONS, ProgramKind};

const PROFILE_ID: &str = "production-complete";
const PROFILE_MAJOR: u16 = 1;
const PROFILE_MINOR: u16 = 2;

#[derive(Debug)]
pub(super) struct ProductionCompleteProfile {
    key: WorkloadKey,
}

impl ProductionCompleteProfile {
    pub(super) fn new() -> Self {
        Self {
            key: WorkloadKey {
                id: PROFILE_ID.into(),
                major: PROFILE_MAJOR,
                minor: PROFILE_MINOR,
            },
        }
    }

    fn validate_shape(workload: &WorkloadPlan) -> cognivium_common::Result<()> {
        if workload.key.id != PROFILE_ID
            || workload.key.major != PROFILE_MAJOR
            || workload.key.minor != PROFILE_MINOR
        {
            return Err(invalid_workload(
                "unknown production-complete soak workload profile",
            ));
        }
        if workload.tenant_count < 2
            || workload.ingests_per_window < u32::from(workload.tenant_count)
            || workload.current_queries_per_window == 0
            || workload.historical_queries_per_window == 0
            || workload.retrieval_queries_per_window == 0
            || workload.memory_operations_per_window == 0
            || workload.graph_queries_per_window == 0
            || workload.verify_every_windows == 0
            || workload.checkpoint_every_windows == 0
            || workload.backup_every_windows == 0
            || workload.restore_every_windows == 0
            || workload.index_every_windows == 0
            || workload.memory_maintenance_every_windows == 0
            || workload.graph_maintenance_every_windows == 0
            || workload.fault_every_windows == 0
            || workload.window_deadline_ms < 1_000
            || workload.max_backup_generations < 2
        {
            return Err(invalid_workload(
                "production-complete@1.2 requires every direct and periodic operation class, multi-tenant ingest and at least two backup generations",
            ));
        }
        let tenant_count = u64::from(workload.tenant_count);
        let memory_per_tenant = u64::from(workload.memory_operations_per_window)
            .checked_add(tenant_count - 1)
            .map(|value| value / tenant_count)
            .ok_or_else(|| invalid_workload("production memory tenant bound overflows"))?;
        let maximum_memory_candidates = memory_per_tenant
            .checked_mul(u64::from(workload.memory_maintenance_every_windows))
            .ok_or_else(|| invalid_workload("production memory maintenance bound overflows"))?;
        if maximum_memory_candidates > 1_000 {
            return Err(invalid_workload(
                "production Memory TTL cadence can exceed the atomic per-tenant batch bound",
            ));
        }
        let maximum_memory_reaps = tenant_count;
        let maximum_mutations = u64::from(workload.ingests_per_window)
            .checked_mul(4)
            .and_then(|value| {
                value.checked_add(u64::from(workload.memory_operations_per_window) * 2)
            })
            .and_then(|value| value.checked_add(maximum_memory_reaps))
            .and_then(|value| value.checked_add(3))
            .ok_or_else(|| invalid_workload("production window mutation bound overflows"))?;
        if maximum_mutations > MAX_WINDOW_MUTATIONS as u64 {
            return Err(invalid_workload(
                "production window mutation bound exceeds the supported maximum",
            ));
        }
        Ok(())
    }
}

impl WorkloadProvider for ProductionCompleteProfile {
    fn key(&self) -> &WorkloadKey {
        &self.key
    }

    fn validate_configuration(&self, workload: &WorkloadPlan) -> cognivium_common::Result<()> {
        Self::validate_shape(workload)
    }
}

impl ProductProfile for ProductionCompleteProfile {
    fn selector(&self) -> ProfileArg {
        ProfileArg::ProductionComplete
    }

    fn workload_key(&self) -> &WorkloadKey {
        &self.key
    }

    fn build_workload(&self, args: &InitArgs) -> Result<WorkloadPlan> {
        let workload = workload_from_defaults(
            args,
            self.key.clone(),
            WorkloadDefaults {
                tenant_count: 4,
                embedding_dimensions: 128,
                max_backup_generations: 16,
                ingests_per_window: 4,
                current_queries_per_window: 2,
                historical_queries_per_window: 1,
                retrieval_queries_per_window: 2,
                memory_operations_per_window: 2,
                graph_queries_per_window: 1,
                verify_every_windows: 1,
                checkpoint_every_windows: 1,
                backup_every_windows: 4,
                restore_every_windows: 4,
                index_every_windows: 4,
                memory_maintenance_every_windows: 2,
                graph_maintenance_every_windows: 4,
                fault_every_windows: 8,
                max_results_per_operation: 100,
                max_text_bytes: 16_384,
                max_query_scan_rows: 1_000_000,
                max_query_join_rows: 100_000,
            },
        )?;
        Self::validate_shape(&workload)?;
        Ok(workload)
    }

    fn default_min_windows(&self, args: &InitArgs, workload: &WorkloadPlan) -> Result<u64> {
        let cadence_floor = workload
            .periods()
            .into_iter()
            .map(u64::from)
            .max()
            .unwrap_or(1)
            .max(1);
        let selected = super::tier(args.tier);
        if selected == CertificationTier::Smoke {
            return Ok(cadence_floor);
        }
        let index_rotation_floor = u64::from(workload.index_every_windows)
            .checked_mul(index_registry::slot_count()?)
            .ok_or_else(|| AppError::limit("production index rotation window count overflows"))?;
        let target_ns = args
            .window_target_ms
            .checked_mul(1_000_000)
            .ok_or_else(|| AppError::limit("production window target overflows"))?;
        let required = selected.required_active_ns();
        let by_duration = required
            .checked_add(target_ns - 1)
            .map(|value| value / target_ns)
            .ok_or_else(|| AppError::limit("production minimum window count overflows"))?;
        Ok(by_duration.max(cadence_floor).max(index_rotation_floor))
    }

    fn coverage(
        &self,
        tier: CertificationTier,
        min_windows: u64,
        workload: &WorkloadPlan,
    ) -> Result<CoverageMinimums> {
        if tier == CertificationTier::Smoke {
            return Ok(CoverageMinimums::default());
        }
        let multiply = |value: u32| {
            min_windows
                .checked_mul(u64::from(value))
                .ok_or_else(|| AppError::limit("production coverage count overflows"))
        };
        let periodic = |period: u32| min_windows / u64::from(period);
        Ok(CoverageMinimums {
            ingest: multiply(workload.ingests_per_window)?,
            query: multiply(
                workload
                    .current_queries_per_window
                    .checked_add(workload.retrieval_queries_per_window)
                    .ok_or_else(|| AppError::limit("production query coverage overflows"))?,
            )?,
            historical_query: multiply(workload.historical_queries_per_window)?,
            graph_query: multiply(workload.graph_queries_per_window)?
                .checked_add(periodic(workload.graph_maintenance_every_windows))
                .ok_or_else(|| AppError::limit("production graph coverage overflows"))?,
            memory_operation: multiply(workload.memory_operations_per_window)?
                .checked_add(periodic(workload.memory_maintenance_every_windows))
                .ok_or_else(|| AppError::limit("production memory coverage overflows"))?,
            checkpoint: periodic(workload.checkpoint_every_windows),
            verify: periodic(workload.verify_every_windows),
            backup: periodic(workload.backup_every_windows),
            restore: periodic(workload.restore_every_windows),
            index_operation: periodic(workload.index_every_windows),
            process_restart: min_windows,
            fault_recovery: periodic(workload.fault_every_windows),
        })
    }

    fn validate_plan(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        Self::validate_shape(workload)?;
        let coverage = plan.coverage;
        if plan.tier != CertificationTier::Smoke
            && [
                coverage.ingest,
                coverage.query,
                coverage.historical_query,
                coverage.graph_query,
                coverage.memory_operation,
                coverage.checkpoint,
                coverage.verify,
                coverage.backup,
                coverage.restore,
                coverage.index_operation,
                coverage.process_restart,
                coverage.fault_recovery,
            ]
            .contains(&0)
        {
            return Err(AppError::invalid(
                "production-complete non-smoke plan must require every coverage class",
            ));
        }
        if plan.tier != CertificationTier::Smoke
            && plan.min_windows
                < u64::from(workload.index_every_windows)
                    .checked_mul(index_registry::slot_count()?)
                    .ok_or_else(|| {
                        AppError::limit("production index rotation window count overflows")
                    })?
        {
            return Err(AppError::invalid(
                "production-complete non-smoke plan cannot cover every index rotation slot",
            ));
        }
        Ok(())
    }

    fn program_kind(&self) -> ProgramKind {
        ProgramKind::ProductionComplete
    }

    fn execution_ready(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};

    fn args() -> InitArgs {
        let cli = Cli::try_parse_from([
            "cognivium-soak",
            "init",
            "--control-root",
            "/control",
            "--database-root",
            "/database",
            "--backup-root",
            "/backup",
            "--restore-root",
            "/restore",
            "--revision",
            "0123456789012345678901234567890123456789",
            "--profile",
            "production-complete",
        ])
        .unwrap();
        let Command::Init(args) = cli.command else {
            panic!("expected init command");
        };
        args
    }

    #[test]
    fn defaults_cover_every_operation_class() {
        let profile = ProductionCompleteProfile::new();
        let args = args();
        let workload = profile.build_workload(&args).unwrap();
        assert!(
            workload
                .operation_counts()
                .into_iter()
                .all(|value| value > 0)
        );
        assert!(workload.periods().into_iter().all(|value| value > 0));
        assert_eq!(profile.default_min_windows(&args, &workload).unwrap(), 8);
        assert_eq!(
            u64::from(workload.index_every_windows) * index_registry::slot_count().unwrap(),
            32
        );
        let mut short_deadline = workload.clone();
        short_deadline.window_deadline_ms = 999;
        assert!(profile.validate_configuration(&short_deadline).is_err());
    }

    #[test]
    fn periodic_commit_semantics_reject_the_previous_workload_identity() {
        let profile = ProductionCompleteProfile::new();
        let mut workload = profile.build_workload(&args()).unwrap();
        assert_eq!(workload.key.minor, 2);
        workload.key.minor = 1;
        assert!(profile.validate_configuration(&workload).is_err());
        workload.key.minor = 0;
        assert!(profile.validate_configuration(&workload).is_err());
        assert!(!profile.execution_ready());
    }
}
