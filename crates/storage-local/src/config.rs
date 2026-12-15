use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::ColumnarLimits;
use cognivium_storage_delta::{DeltaLimits, MAX_RUN_LEVEL};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalStorageConfig {
    pub columnar: ColumnarLimits,
    pub max_batch_rows: usize,
    pub max_batch_bytes: usize,
    pub max_point_batch_rows: usize,
    pub max_point_batch_materialized_bytes: usize,
    pub max_range_page_rows: usize,
    pub max_range_page_materialized_bytes: usize,
    pub memtable_hard_rows: usize,
    pub memtable_hard_bytes: usize,
    pub memtable_retained_hard_bytes: usize,
    pub metadata_scan_memory_hard_bytes: usize,
    pub storage_capacity_emergency_reserve_bytes: u64,
    pub freeze_rows: usize,
    pub freeze_bytes: usize,
    pub max_active_runs: usize,
    pub max_active_run_bytes: usize,
    pub l0_hard_runs: usize,
    pub compaction_fan_in: usize,
    pub range_source_soft_limit: usize,
    pub range_source_hard_limit: usize,
    pub max_compaction_plan_candidates: usize,
    pub max_range_watermark_bands: usize,
    pub max_range_checkpoint_input_files: usize,
    pub max_range_checkpoint_input_bytes: usize,
    pub max_range_checkpoint_input_rows: usize,
    pub max_run_level: u8,
    pub max_compaction_bytes: usize,
    pub base_segment_target_rows: usize,
    pub base_segment_target_bytes: usize,
    pub max_base_segments: usize,
    pub max_base_segment_rows: usize,
    pub max_base_segment_bytes: usize,
    pub max_active_base_rows: usize,
    pub max_active_base_bytes: usize,
    pub max_manifest_bytes: usize,
    pub max_storage_directory_bytes: u64,
    pub max_directory_entries: usize,
    pub quarantine_grace_seconds: u64,
    /// Per-call quarantine work, including resuming durable MoveIntent records.
    pub max_quarantine_files: usize,
    /// Authenticated physical ciphertext bytes admitted for quarantine per call.
    pub max_quarantine_bytes: u64,
    pub max_purge_files: usize,
    pub max_purge_bytes: u64,
}

impl Default for LocalStorageConfig {
    fn default() -> Self {
        Self {
            columnar: ColumnarLimits::default(),
            max_batch_rows: 100_000,
            max_batch_bytes: 512 * 1024 * 1024,
            max_point_batch_rows: 4_096,
            max_point_batch_materialized_bytes: 256 * 1024 * 1024,
            max_range_page_rows: 4_096,
            max_range_page_materialized_bytes: 256 * 1024 * 1024,
            memtable_hard_rows: 1_000_000,
            memtable_hard_bytes: 1024 * 1024 * 1024,
            memtable_retained_hard_bytes: 2 * 1024 * 1024 * 1024,
            metadata_scan_memory_hard_bytes: 64 * 1024 * 1024,
            storage_capacity_emergency_reserve_bytes:
                crate::DEFAULT_STORAGE_CAPACITY_EMERGENCY_RESERVE_BYTES,
            freeze_rows: 65_536,
            freeze_bytes: 64 * 1024 * 1024,
            max_active_runs: 64,
            max_active_run_bytes: 16 * 1024 * 1024 * 1024,
            l0_hard_runs: 16,
            compaction_fan_in: 4,
            range_source_soft_limit: 4,
            range_source_hard_limit: 8,
            max_compaction_plan_candidates: 256,
            max_range_watermark_bands: 1_024,
            max_range_checkpoint_input_files: 16,
            max_range_checkpoint_input_bytes: 4 * 1024 * 1024 * 1024,
            max_range_checkpoint_input_rows: 10_000_000,
            max_run_level: 8,
            max_compaction_bytes: 4 * 1024 * 1024 * 1024,
            base_segment_target_rows: 250_000,
            base_segment_target_bytes: 256 * 1024 * 1024,
            max_base_segments: 128,
            max_base_segment_rows: 10_000_000,
            max_base_segment_bytes: 1024 * 1024 * 1024,
            max_active_base_rows: 1_000_000_000,
            max_active_base_bytes: 24 * 1024 * 1024 * 1024,
            max_manifest_bytes: 16 * 1024 * 1024,
            max_storage_directory_bytes: 64 * 1024 * 1024 * 1024,
            max_directory_entries: 100_000,
            quarantine_grace_seconds: 0,
            max_quarantine_files: 256,
            max_quarantine_bytes: 32 * 1024 * 1024 * 1024,
            max_purge_files: 256,
            max_purge_bytes: 32 * 1024 * 1024 * 1024,
        }
    }
}

impl LocalStorageConfig {
    pub fn validate(&self) -> Result<()> {
        self.columnar.validate()?;
        if self.max_batch_rows == 0
            || self.max_batch_bytes == 0
            || self.max_point_batch_rows == 0
            || self.max_point_batch_rows > self.columnar.max_lazy_materializations_per_batch
            || self.max_point_batch_materialized_bytes == 0
            || self.max_range_page_rows == 0
            || self.max_range_page_rows > 65_536
            || self.max_range_page_rows > self.columnar.max_lazy_materializations_per_batch
            || self.max_range_page_materialized_bytes == 0
            || self.memtable_retained_hard_bytes == 0
            || self.metadata_scan_memory_hard_bytes == 0
            || self.storage_capacity_emergency_reserve_bytes == 0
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
            || self.range_source_soft_limit == 0
            || self.range_source_soft_limit >= self.range_source_hard_limit
            || self.max_compaction_plan_candidates == 0
            || self.max_range_watermark_bands == 0
            || self
                .max_range_watermark_bands
                .checked_mul(std::mem::size_of::<
                    cognivium_common::range_watermark::WatermarkBand<
                        cognivium_types::ResourceId,
                        cognivium_types::CommitSeq,
                    >,
                >())
                .is_none_or(|bytes| bytes > isize::MAX as usize)
            || self.max_range_checkpoint_input_files == 0
            || self.max_range_checkpoint_input_bytes == 0
            || self.max_range_checkpoint_input_rows == 0
            || self.max_run_level == 0
            || self.max_run_level > MAX_RUN_LEVEL
            || self.max_compaction_bytes == 0
            || self.base_segment_target_rows == 0
            || self.base_segment_target_bytes == 0
            || self.max_base_segments == 0
            || self.max_base_segment_rows == 0
            || self.max_base_segment_bytes == 0
            || self.max_active_base_rows < self.max_base_segment_rows
            || self.max_active_base_bytes < self.max_base_segment_bytes
            || self.base_segment_target_rows > self.max_base_segment_rows
            || self.base_segment_target_bytes > self.max_base_segment_bytes
            || self.max_base_segment_rows > self.columnar.max_rows
            || self.max_base_segment_bytes > self.columnar.max_segment_bytes
            || self.max_manifest_bytes == 0
            || self.max_storage_directory_bytes == 0
            || self.max_quarantine_files == 0
            || self.max_quarantine_bytes == 0
            || self.max_purge_files == 0
            || self.max_purge_files > self.max_directory_entries
            || self.max_purge_bytes == 0
            || self.max_purge_bytes > self.max_storage_directory_bytes
        {
            return Err(StableError::new(
                "INVALID_STORAGE_CONFIG",
                "storage freeze, run, compaction, base segment or manifest limits are invalid",
            ));
        }
        let minimum_entries = self
            .max_active_runs
            .checked_add(self.max_base_segments.checked_mul(2).ok_or_else(|| {
                StableError::new(
                    "INVALID_STORAGE_CONFIG",
                    "base segment count exceeds the storage address space",
                )
            })?)
            .and_then(|value| value.checked_add(5))
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_STORAGE_CONFIG",
                    "active file count exceeds the storage address space",
                )
            })?;
        if self.max_directory_entries < minimum_entries {
            return Err(StableError::new(
                "INVALID_STORAGE_CONFIG",
                "storage directory entry limit is too small for the active view and checkpoint",
            ));
        }
        let required_metadata_memory =
            crate::metadata_io::required_collection_memory_bytes(self.max_directory_entries)
                .ok_or_else(|| {
                    StableError::new(
                        "INVALID_STORAGE_CONFIG",
                        "storage metadata scan memory estimate exceeds the address space",
                    )
                })?;
        if self.metadata_scan_memory_hard_bytes < required_metadata_memory {
            return Err(StableError::new(
                "INVALID_STORAGE_CONFIG",
                "storage metadata memory limit cannot hold the configured directory bound",
            ));
        }
        let maximum_segment = u64::try_from(
            self.columnar
                .max_segment_bytes
                .max(self.max_base_segment_bytes),
        )
        .map_err(|_| {
            StableError::new(
                "INVALID_STORAGE_CONFIG",
                "columnar segment limit exceeds the storage address space",
            )
        })?;
        let minimum_storage = maximum_segment
            .checked_add(1_024)
            .and_then(|value| value.checked_add(self.max_manifest_bytes as u64))
            .ok_or_else(|| {
                StableError::new(
                    "INVALID_STORAGE_CONFIG",
                    "storage file limits exceed the byte address space",
                )
            })?;
        if self.max_storage_directory_bytes <= minimum_storage {
            return Err(StableError::new(
                "INVALID_STORAGE_CONFIG",
                "storage directory limit must leave headroom for a segment and manifest",
            ));
        }
        Ok(())
    }

    pub(crate) fn delta_limits(&self) -> DeltaLimits {
        DeltaLimits {
            max_rows: self.memtable_hard_rows,
            max_bytes: self.memtable_hard_bytes,
            max_retained_bytes: self.memtable_retained_hard_bytes,
            columnar: self.columnar.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quarantine_work_quotas_are_positive_and_independent_of_total_directory_bounds() {
        let defaults = LocalStorageConfig::default();
        assert_eq!(
            (defaults.max_quarantine_files, defaults.max_quarantine_bytes),
            (256, 32 * 1024 * 1024 * 1024)
        );
        for files in [true, false] {
            let mut config = defaults.clone();
            if files {
                config.max_quarantine_files = 0;
            } else {
                config.max_quarantine_bytes = 0;
            }
            assert_eq!(
                config.validate().unwrap_err().code,
                "INVALID_STORAGE_CONFIG"
            );
        }
        // A larger per-call quota does not waive the independently enforced
        // total directory bound, or invalidate previously legal small roots.
        let config = LocalStorageConfig {
            max_quarantine_files: usize::MAX,
            max_quarantine_bytes: u64::MAX,
            ..defaults
        };
        config.validate().unwrap();
    }

    #[test]
    fn metadata_memory_limit_covers_collection_and_streaming_quantum() {
        let mut config = LocalStorageConfig::default();
        let required =
            crate::metadata_io::required_collection_memory_bytes(config.max_directory_entries)
                .unwrap();
        config.metadata_scan_memory_hard_bytes = required;
        config.validate().unwrap();
        config.metadata_scan_memory_hard_bytes = required - 1;
        let error = config.validate().unwrap_err();
        assert_eq!(error.code, "INVALID_STORAGE_CONFIG");
        assert!(error.message.contains("metadata memory"));
    }

    #[test]
    fn metadata_memory_estimate_overflow_fails_configuration() {
        let config = LocalStorageConfig {
            max_directory_entries: usize::MAX,
            metadata_scan_memory_hard_bytes: usize::MAX,
            ..LocalStorageConfig::default()
        };
        let error = config.validate().unwrap_err();
        assert_eq!(error.code, "INVALID_STORAGE_CONFIG");
        assert!(error.message.contains("address space"));
    }

    #[test]
    fn point_batch_rows_must_fit_the_columnar_lazy_batch_bound() {
        let config = LocalStorageConfig {
            max_point_batch_rows: 65_537,
            ..LocalStorageConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code,
            "INVALID_STORAGE_CONFIG"
        );
        let config = LocalStorageConfig {
            max_point_batch_materialized_bytes: 0,
            ..LocalStorageConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code,
            "INVALID_STORAGE_CONFIG"
        );
        let config = LocalStorageConfig {
            max_range_page_rows: 65_537,
            ..LocalStorageConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code,
            "INVALID_STORAGE_CONFIG"
        );
        let config = LocalStorageConfig {
            max_range_page_materialized_bytes: 0,
            ..LocalStorageConfig::default()
        };
        assert_eq!(
            config.validate().unwrap_err().code,
            "INVALID_STORAGE_CONFIG"
        );
    }
}
