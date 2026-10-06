use cognivium_soak_certification::{
    CertificationTier, CoverageMinimums, SoakPlan, WorkloadKey, WorkloadPlan, WorkloadProvider,
};

use super::{ProductProfile, WorkloadDefaults, invalid_workload, workload_from_defaults};
use crate::cli::{InitArgs, ProfileArg};
use crate::error::{AppError, Result};
use crate::window_program::ProgramKind;

const PROFILE_ID: &str = "core-durable";
const PROFILE_MAJOR: u16 = 1;
const PROFILE_MINOR: u16 = 1;

#[derive(Debug)]
pub(super) struct CoreDurableProfile {
    key: WorkloadKey,
}

impl CoreDurableProfile {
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
            return Err(invalid_workload("unknown core soak workload profile"));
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
            return Err(invalid_workload(
                "core-durable@1.1 requires multi-tenant ingest, current/historical/strict retrieval, verify, checkpoint, backup and restore",
            ));
        }
        if workload.memory_operations_per_window != 0
            || workload.graph_queries_per_window != 0
            || workload.index_every_windows != 0
            || workload.memory_maintenance_every_windows != 0
            || workload.graph_maintenance_every_windows != 0
            || workload.fault_every_windows != 0
        {
            return Err(invalid_workload(
                "core-durable@1.1 received an operation implemented by a later profile",
            ));
        }
        Ok(())
    }
}

impl WorkloadProvider for CoreDurableProfile {
    fn key(&self) -> &WorkloadKey {
        &self.key
    }

    fn validate_configuration(&self, workload: &WorkloadPlan) -> cognivium_common::Result<()> {
        Self::validate_shape(workload)
    }
}

impl ProductProfile for CoreDurableProfile {
    fn selector(&self) -> ProfileArg {
        ProfileArg::CoreDurable
    }

    fn workload_key(&self) -> &WorkloadKey {
        &self.key
    }

    fn build_workload(&self, args: &InitArgs) -> Result<WorkloadPlan> {
        let workload = workload_from_defaults(
            args,
            self.key.clone(),
            WorkloadDefaults {
                tenant_count: 2,
                embedding_dimensions: 64,
                max_backup_generations: 16,
                ingests_per_window: 2,
                current_queries_per_window: 1,
                historical_queries_per_window: 1,
                retrieval_queries_per_window: 1,
                memory_operations_per_window: 0,
                graph_queries_per_window: 0,
                verify_every_windows: 1,
                checkpoint_every_windows: 1,
                backup_every_windows: 2,
                restore_every_windows: 2,
                index_every_windows: 0,
                memory_maintenance_every_windows: 0,
                graph_maintenance_every_windows: 0,
                fault_every_windows: 0,
                max_results_per_operation: 100,
                max_text_bytes: 4_096,
                max_query_scan_rows: 1_000_000,
                max_query_join_rows: 100_000,
            },
        )?;
        Self::validate_shape(&workload)?;
        Ok(workload)
    }

    fn default_min_windows(&self, _: &InitArgs, _: &WorkloadPlan) -> Result<u64> {
        Ok(3)
    }

    fn coverage(&self, _: CertificationTier, _: u64, _: &WorkloadPlan) -> Result<CoverageMinimums> {
        Ok(CoverageMinimums::default())
    }

    fn validate_plan(&self, plan: &SoakPlan, workload: &WorkloadPlan) -> Result<()> {
        Self::validate_shape(workload)?;
        if plan.tier != CertificationTier::Smoke {
            return Err(AppError::invalid(
                "core-durable@1.1 cannot be used for a non-smoke certification",
            ));
        }
        let backup_occurrences = plan.limits.max_events / u64::from(workload.backup_every_windows);
        if backup_occurrences > u64::from(workload.max_backup_generations) {
            return Err(AppError::limit(
                "core-durable@1.1 retains every backup and max_backup_generations does not cover max_events",
            ));
        }
        Ok(())
    }

    fn program_kind(&self) -> ProgramKind {
        ProgramKind::CoreDurable
    }

    fn execution_ready(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::cli::{Cli, Command};

    #[test]
    fn omitted_overrides_preserve_core_durable_wire_shape() {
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
        ])
        .unwrap();
        let Command::Init(args) = cli.command else {
            panic!("expected init command");
        };
        let workload = CoreDurableProfile::new().build_workload(&args).unwrap();
        assert_eq!(workload.key.id, "core-durable");
        assert_eq!(workload.operation_counts(), [2, 1, 1, 1, 0, 0]);
        assert_eq!(workload.periods(), [1, 1, 2, 2, 0, 0, 0, 0]);
        assert_eq!(workload.tenant_count, 2);
        assert_eq!(workload.embedding_dimensions, 64);
        assert_eq!(workload.max_backup_generations, 16);
        assert_eq!(workload.key.minor, 1);
        let mut previous = workload;
        previous.key.minor = 0;
        assert!(
            CoreDurableProfile::new()
                .validate_configuration(&previous)
                .is_err()
        );
    }
}
