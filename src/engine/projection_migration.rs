//! Resource and scratch ownership for bounded authority-projection migration.

use super::*;
use cognivium_external_sort::{
    ScratchLimits, ScratchReconcileReport, ScratchRoot, SortPlan, SortPolicy, SourceShape,
};
use cognivium_resource_governor::{IoContext, ResourceGovernor, ResourceGovernorConfig};

const SCRATCH_DIRECTORY: &str = "projection-scratch";

#[derive(Debug, Clone)]
pub struct ProjectionMigrationConfig {
    pub memory_hard_bytes: usize,
    pub scratch_emergency_reserve_bytes: u64,
    pub scratch_limits: ScratchLimits,
    pub sort_policy: SortPolicy,
    pub startup_deadline_millis: u64,
}

impl Default for ProjectionMigrationConfig {
    fn default() -> Self {
        Self {
            memory_hard_bytes: 64 * 1024 * 1024,
            scratch_emergency_reserve_bytes: 1024 * 1024 * 1024,
            scratch_limits: ScratchLimits::default(),
            sort_policy: SortPolicy::default(),
            startup_deadline_millis: 60 * 60 * 1_000,
        }
    }
}

impl ProjectionMigrationConfig {
    pub fn validate(&self, resources: &ResourceGovernorConfig) -> cognivium_common::Result<()> {
        resources.validate_child_memory_limit(self.memory_hard_bytes)?;
        self.scratch_limits.validate()?;
        let empty = SortPlan::build(
            SourceShape {
                records: 0,
                key_bytes: 0,
                value_bytes: 0,
                maximum_key_bytes: 0,
                maximum_value_bytes: 0,
            },
            self.sort_policy,
        )?;
        if empty.maximum_operation_memory_bytes > self.memory_hard_bytes as u64 {
            return Err(cognivium_common::StableError::new(
                "PROJECTION_MIGRATION_CONFIG",
                "projection migration memory cannot admit its empty sort plan",
            ));
        }
        if self.startup_deadline_millis == 0 || self.startup_deadline_millis > 24 * 60 * 60 * 1_000
        {
            return Err(cognivium_common::StableError::new(
                "PROJECTION_MIGRATION_CONFIG",
                "projection migration deadline must be within 1 ms..24 h",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct ProjectionMigrationRuntime {
    config: ProjectionMigrationConfig,
    scratch: ScratchRoot,
    memory: cognivium_common::SharedMemoryBudget,
    reconciliation: ScratchReconcileReport,
}

impl ProjectionMigrationRuntime {
    pub(super) fn open(
        data_dir: &Path,
        config: &ProjectionMigrationConfig,
        resources: &ResourceGovernor,
    ) -> Result<Self> {
        let memory = resources
            .memory_pool(config.memory_hard_bytes)
            .map_err(resource_error)?;
        let path = data_dir.join(SCRATCH_DIRECTORY);
        create_data_directory(&path, resources.device_io(), IoContext::maintenance())?;
        let scratch =
            ScratchRoot::open(&path, resources.device_io().clone(), config.scratch_limits)
                .map_err(integration_corruption)?;
        let reconciliation = scratch.reconcile(&memory).map_err(integration_corruption)?;
        Ok(Self {
            config: config.clone(),
            scratch,
            memory,
            reconciliation,
        })
    }

    pub(super) fn scratch(&self) -> &ScratchRoot {
        &self.scratch
    }

    pub(super) fn config(&self) -> &ProjectionMigrationConfig {
        &self.config
    }

    pub(super) fn memory(&self) -> &cognivium_common::SharedMemoryBudget {
        &self.memory
    }

    pub(super) fn reconciliation(&self) -> ScratchReconcileReport {
        self.reconciliation
    }

    pub(super) fn deadline(&self) -> cognivium_common::Deadline {
        cognivium_common::Deadline::after(std::time::Duration::from_millis(
            self.config.startup_deadline_millis,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use cognivium_external_sort::{ExternalSorter, SortRecord};
    use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

    fn persistent_root() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix(".cognivium-projection-runtime-test-")
            .tempdir_in(std::env::current_dir().unwrap())
            .unwrap()
    }

    #[test]
    fn config_binds_parent_memory_scratch_and_sort_limits() {
        let resources = ResourceGovernorConfig::default();
        ProjectionMigrationConfig::default()
            .validate(&resources)
            .unwrap();

        let invalid = ProjectionMigrationConfig {
            memory_hard_bytes: 1,
            ..ProjectionMigrationConfig::default()
        };
        assert!(invalid.validate(&resources).is_err());

        let mut invalid = ProjectionMigrationConfig::default();
        invalid.scratch_limits.maximum_workspaces = 0;
        assert!(invalid.validate(&resources).is_err());

        let mut invalid = ProjectionMigrationConfig::default();
        invalid.sort_policy.fan_in = 1;
        assert!(invalid.validate(&resources).is_err());
    }

    #[test]
    fn database_open_creates_real_same_root_scratch_and_reports_reconciliation() {
        let directory = persistent_root();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let metadata = fs::symlink_metadata(directory.path().join(SCRATCH_DIRECTORY)).unwrap();
        assert!(metadata.file_type().is_dir());
        assert!(!metadata.file_type().is_symlink());
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.projection_scratch_validated_workspaces, 0);
        assert_eq!(metrics.projection_scratch_removed_workspaces, 0);
        assert_eq!(metrics.projection_migration_memory.used, 0);
    }

    #[test]
    fn startup_reconciles_a_verified_process_exit_workspace_before_open() {
        let directory = persistent_root();
        let config = DatabaseConfig::new(directory.path());
        drop(Database::open(config.clone()).unwrap());

        let scratch_path = directory.path().join(SCRATCH_DIRECTORY);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(
            &scratch_path,
            governor,
            config.projection_migration.scratch_limits,
        )
        .unwrap();
        let shape = SourceShape {
            records: 1,
            key_bytes: 1,
            value_bytes: 1,
            maximum_key_bytes: 1,
            maximum_value_bytes: 1,
        };
        let plan = SortPlan::build(shape, config.projection_migration.sort_policy).unwrap();
        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
        sorter
            .push(SortRecord::new(vec![1], vec![2]).unwrap())
            .unwrap();
        let output = sorter.finish().unwrap();
        assert!(fs::read_dir(&scratch_path).unwrap().next().is_some());
        std::mem::forget(output); // Exact process-exit residue: destructors do not run.

        let db = Database::open(config).unwrap();
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.projection_scratch_validated_workspaces, 1);
        assert_eq!(metrics.projection_scratch_removed_workspaces, 1);
        assert!(fs::read_dir(&scratch_path).unwrap().next().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn startup_rejects_a_scratch_root_symlink() {
        use std::os::unix::fs::symlink;

        let directory = persistent_root();
        let config = DatabaseConfig::new(directory.path());
        drop(Database::open(config.clone()).unwrap());
        let scratch = directory.path().join(SCRATCH_DIRECTORY);
        fs::remove_dir(&scratch).unwrap();
        let foreign = directory.path().join("foreign-scratch");
        fs::create_dir(&foreign).unwrap();
        symlink(&foreign, &scratch).unwrap();
        assert!(Database::open(config).is_err());
        assert!(foreign.is_dir());
    }
}
