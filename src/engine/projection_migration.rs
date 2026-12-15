//! Resource and scratch ownership for bounded authority-projection migration.

use super::*;
use cognivium_external_sort::{
    ExternalSortAdmissionPlan, RunCompression, ScratchLimits, ScratchReconcileReport, ScratchRoot,
    ScratchRunDurability, SortPlan, SortPolicy, SourceShape,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, ResourceGovernor, ResourceGovernorConfig,
};
use serde::Serialize;

pub(super) const SCRATCH_DIRECTORY: &str = "projection-scratch";

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ProjectionSortPlanStats {
    pub digest: cognivium_common::Digest,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub maximum_live_files: u32,
    pub run_block_bytes: u32,
    pub run_compression: RunCompression,
    pub scratch_run_durability: ScratchRunDurability,
    pub maximum_decoded_block_bytes: u64,
    pub maximum_run_blocks: u64,
    pub maximum_run_body_bytes: u64,
    pub maximum_operation_memory_bytes: u64,
    pub admitted_main_memory_bytes: u64,
    pub codec_session_bytes: u64,
    pub maximum_encoded_candidate_bytes: u64,
    pub maximum_persisted_encoded_block_bytes: u64,
    pub maximum_scratch_bytes: u64,
    pub maximum_final_bytes: u64,
}

impl ProjectionSortPlanStats {
    pub(super) fn from_admission(admission: ExternalSortAdmissionPlan) -> Result<Self> {
        let plan = admission.sort;
        Ok(Self {
            digest: plan.digest().map_err(integration_corruption)?,
            initial_runs: plan.initial_runs,
            merge_passes: plan.merge_passes,
            maximum_live_files: plan.maximum_live_files,
            run_block_bytes: plan.policy.run_block_bytes,
            run_compression: plan.policy.run_compression,
            scratch_run_durability: plan.policy.scratch_run_durability,
            maximum_decoded_block_bytes: plan.maximum_decoded_block_bytes,
            maximum_run_blocks: plan.maximum_run_blocks,
            maximum_run_body_bytes: plan.maximum_run_body_bytes,
            maximum_operation_memory_bytes: plan.maximum_operation_memory_bytes,
            admitted_main_memory_bytes: admission.main_memory_bytes,
            codec_session_bytes: admission.codec_session_bytes,
            maximum_encoded_candidate_bytes: admission.maximum_encoded_candidate_bytes,
            maximum_persisted_encoded_block_bytes: admission.maximum_persisted_encoded_block_bytes,
            maximum_scratch_bytes: plan.maximum_scratch_bytes,
            maximum_final_bytes: plan.maximum_final_bytes,
        })
    }
}

#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct ProjectionMigrationStats {
    pub attempted: bool,
    pub completed: bool,
    pub source_head: u64,
    pub source_rescan_passes: u8,
    pub event_shape: Option<SourceShape>,
    pub physical_shape: Option<SourceShape>,
    pub event_plan: Option<ProjectionSortPlanStats>,
    pub physical_plan: Option<ProjectionSortPlanStats>,
    pub external_sort_io: Option<cognivium_external_sort::ExternalSortIoStats>,
    /// Peak admission from the projection migration's dedicated main-memory pool.
    pub pipeline_memory_upper_bytes: u64,
    /// Peak admission from the shared page-codec session pool.
    pub pipeline_codec_session_upper_bytes: u64,
    /// Checked sum of the main-memory and codec-session admission domains.
    pub pipeline_retained_memory_upper_bytes: u64,
    pub pipeline_scratch_upper_bytes: u64,
    pub elapsed_micros: u64,
}

#[derive(Debug, Clone)]
pub struct ProjectionMigrationConfig {
    pub memory_hard_bytes: usize,
    pub scratch_emergency_reserve_bytes: u64,
    pub scratch_limits: ScratchLimits,
    pub sort_policy: SortPolicy,
    pub startup_deadline_millis: u64,
    #[cfg(feature = "fault-injection")]
    pub scratch_fault_controller: Option<cognivium_external_sort::FaultController>,
}

impl Default for ProjectionMigrationConfig {
    fn default() -> Self {
        Self {
            memory_hard_bytes: 64 * 1024 * 1024,
            scratch_emergency_reserve_bytes: 1024 * 1024 * 1024,
            scratch_limits: ScratchLimits::default(),
            sort_policy: SortPolicy::default(),
            startup_deadline_millis: 60 * 60 * 1_000,
            #[cfg(feature = "fault-injection")]
            scratch_fault_controller: None,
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
        if self.sort_policy.scratch_run_durability != ScratchRunDurability::Durable {
            return Err(cognivium_common::StableError::new(
                "PROJECTION_MIGRATION_CONFIG",
                "projection migration requires durable external-sort runs",
            ));
        }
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
    page_codecs: PageCodecRuntime,
    reconciliation: ScratchReconcileReport,
    stats: Mutex<ProjectionMigrationStats>,
}

impl ProjectionMigrationRuntime {
    pub(super) fn open(
        data_dir: &Path,
        config: &ProjectionMigrationConfig,
        resources: &ResourceGovernor,
        page_codecs: PageCodecRuntime,
    ) -> Result<Self> {
        let memory = resources
            .memory_pool(config.memory_hard_bytes)
            .map_err(resource_error)?;
        Self::open_with_memory(data_dir, config, resources.device_io(), memory, page_codecs)
    }

    pub(super) fn open_with_memory(
        data_dir: &Path,
        config: &ProjectionMigrationConfig,
        governor: &DeviceIoGovernor,
        memory: cognivium_common::SharedMemoryBudget,
        page_codecs: PageCodecRuntime,
    ) -> Result<Self> {
        if memory.usage().limit != config.memory_hard_bytes {
            return Err(Error::InvalidInput(
                "projection migration budget differs from its configured limit".into(),
            ));
        }
        let empty_plan = SortPlan::build(
            SourceShape {
                records: 0,
                key_bytes: 0,
                value_bytes: 0,
                maximum_key_bytes: 0,
                maximum_value_bytes: 0,
            },
            config.sort_policy,
        )
        .map_err(integration_corruption)?;
        ExternalSortAdmissionPlan::build(empty_plan, Some(&page_codecs))
            .map_err(integration_corruption)?;
        let path = data_dir.join(SCRATCH_DIRECTORY);
        create_data_directory(&path, governor, IoContext::maintenance())?;
        #[cfg(feature = "fault-injection")]
        let scratch = match &config.scratch_fault_controller {
            Some(controller) => ScratchRoot::open_with_fault_controller(
                &path,
                governor.clone(),
                config.scratch_limits,
                controller.clone(),
            ),
            None => ScratchRoot::open(&path, governor.clone(), config.scratch_limits),
        }
        .map_err(integration_corruption)?;
        #[cfg(not(feature = "fault-injection"))]
        let scratch = ScratchRoot::open(&path, governor.clone(), config.scratch_limits)
            .map_err(integration_corruption)?;
        let reconciliation = scratch.reconcile(&memory).map_err(storage_error)?;
        Ok(Self {
            config: config.clone(),
            scratch,
            memory,
            page_codecs,
            reconciliation,
            stats: Mutex::new(ProjectionMigrationStats::default()),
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

    pub(super) fn page_codecs(&self) -> &PageCodecRuntime {
        &self.page_codecs
    }

    pub(super) fn reconciliation(&self) -> ScratchReconcileReport {
        self.reconciliation
    }

    pub(super) fn stats(&self) -> Result<ProjectionMigrationStats> {
        Ok(self.stats.lock().map_err(lock_error)?.clone())
    }

    pub(super) fn record_completed(&self, stats: ProjectionMigrationStats) -> Result<()> {
        if !stats.attempted
            || !stats.completed
            || stats.source_head == 0
            || stats.source_rescan_passes != 1
            || stats.event_shape.is_none()
            || stats.physical_shape.is_none()
            || stats.event_plan.is_none()
            || stats.physical_plan.is_none()
            || stats.external_sort_io.is_none()
        {
            return Err(corrupt_message(
                "completed projection migration statistics are incomplete",
            ));
        }
        *self.stats.lock().map_err(lock_error)? = stats;
        Ok(())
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
        assert_eq!(
            metrics.projection_migration_execution,
            ProjectionMigrationStats::default()
        );
        let json = serde_json::to_string(&metrics).unwrap();
        assert!(json.contains("projection_migration_execution"));
        assert!(json.contains("external_sort_io"));
        assert!(!json.contains(directory.path().to_string_lossy().as_ref()));
    }

    #[test]
    fn database_open_rejects_unknown_migration_codec_before_scratch_io() {
        let directory = persistent_root();
        let mut config = DatabaseConfig::new(directory.path());
        config.projection_migration.sort_policy.run_compression = RunCompression::Adaptive {
            codec: cognivium_external_sort::RunCodecKey::new(0x7777, 1),
            probe: cognivium_page_codec::CompressionProbeKey::sampled_correlation(),
            minimum_savings_bps: 1_250,
        };
        assert!(Database::open(config).is_err());
        assert!(!directory.path().join(SCRATCH_DIRECTORY).exists());
    }

    #[test]
    fn projection_migration_rejects_recomputable_runs_before_scratch_io() {
        let directory = persistent_root();
        let mut config = DatabaseConfig::new(directory.path());
        config
            .projection_migration
            .sort_policy
            .scratch_run_durability = ScratchRunDurability::Recomputable;
        assert!(Database::open(config).is_err());
        assert!(!directory.path().join(SCRATCH_DIRECTORY).exists());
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
