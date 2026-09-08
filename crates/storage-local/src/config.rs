use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::ColumnarLimits;
use cognivium_storage_delta::{DeltaLimits, MAX_RUN_LEVEL};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalStorageConfig {
    pub columnar: ColumnarLimits,
    pub max_batch_rows: usize,
    pub max_batch_bytes: usize,
    pub memtable_hard_rows: usize,
    pub memtable_hard_bytes: usize,
    pub freeze_rows: usize,
    pub freeze_bytes: usize,
    pub max_active_runs: usize,
    pub max_active_run_bytes: usize,
    pub l0_hard_runs: usize,
    pub compaction_fan_in: usize,
    pub max_run_level: u8,
    pub max_compaction_bytes: usize,
    pub max_manifest_bytes: usize,
}

impl Default for LocalStorageConfig {
    fn default() -> Self {
        Self {
            columnar: ColumnarLimits::default(),
            max_batch_rows: 100_000,
            max_batch_bytes: 512 * 1024 * 1024,
            memtable_hard_rows: 1_000_000,
            memtable_hard_bytes: 1024 * 1024 * 1024,
            freeze_rows: 65_536,
            freeze_bytes: 64 * 1024 * 1024,
            max_active_runs: 64,
            max_active_run_bytes: 16 * 1024 * 1024 * 1024,
            l0_hard_runs: 16,
            compaction_fan_in: 4,
            max_run_level: 8,
            max_compaction_bytes: 4 * 1024 * 1024 * 1024,
            max_manifest_bytes: 16 * 1024 * 1024,
        }
    }
}

impl LocalStorageConfig {
    pub fn validate(&self) -> Result<()> {
        self.columnar.validate()?;
        if self.max_batch_rows == 0
            || self.max_batch_bytes == 0
            || self.freeze_rows == 0
            || self.freeze_bytes == 0
            || self.memtable_hard_rows <= self.freeze_rows
            || self.memtable_hard_bytes <= self.freeze_bytes
            || self.memtable_hard_rows - self.freeze_rows < self.max_batch_rows
            || self.memtable_hard_bytes - self.freeze_bytes < self.max_batch_bytes
            || self.max_active_runs == 0
            || self.max_active_run_bytes == 0
            || self.l0_hard_runs < self.compaction_fan_in
            || self.l0_hard_runs > self.max_active_runs
            || self.compaction_fan_in < 2
            || self.max_run_level == 0
            || self.max_run_level > MAX_RUN_LEVEL
            || self.max_compaction_bytes == 0
            || self.max_manifest_bytes == 0
        {
            return Err(StableError::new(
                "INVALID_STORAGE_CONFIG",
                "storage freeze, run, compaction or manifest limits are invalid",
            ));
        }
        Ok(())
    }

    pub(crate) fn delta_limits(&self) -> DeltaLimits {
        DeltaLimits {
            max_rows: self.memtable_hard_rows,
            max_bytes: self.memtable_hard_bytes,
            columnar: self.columnar.clone(),
        }
    }
}
