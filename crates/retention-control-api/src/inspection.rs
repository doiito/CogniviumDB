//! Explicit physical inspection, separate from runtime health and durable writes.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::RetentionLifecycleState;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionInspectionLimits {
    pub deadline_ms: u64,
    pub maximum_candidates: u64,
    pub maximum_logical_io_bytes: u64,
    pub maximum_device_io_bytes: u64,
    pub maximum_metadata_operations: u64,
}

impl Default for RetentionInspectionLimits {
    fn default() -> Self {
        Self {
            deadline_ms: 30_000,
            maximum_candidates: 10_000_000,
            maximum_logical_io_bytes: 128 * 1024 * 1024 * 1024,
            maximum_device_io_bytes: 256 * 1024 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
        }
    }
}

impl RetentionInspectionLimits {
    pub fn validate(self) -> Result<()> {
        if !(1..=7 * 24 * 60 * 60 * 1000).contains(&self.deadline_ms)
            || self.maximum_candidates == 0
            || self.maximum_logical_io_bytes == 0
            || self.maximum_device_io_bytes == 0
            || self.maximum_metadata_operations == 0
        {
            return Err(StableError::new(
                "RETENTION_INSPECTION_LIMIT",
                "retention inspection limits are invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionScrubRequest {
    pub limits: RetentionInspectionLimits,
}

/// Never means that the active delta, whole database or backups were scrubbed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionScrubScope {
    BaseArtifact,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionScrubResponse {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub base_seq: u64,
    pub catalog_revision: u64,
    pub scope: RetentionScrubScope,
    pub full_artifact: bool,
    pub checked_artifacts: u64,
    pub checked_dependencies: u64,
    pub checked_pages: u64,
    pub checked_bytes: u64,
    pub examined_candidates: u64,
    pub logical_io_bytes: u64,
    pub device_read_bytes: u64,
    pub device_write_bytes: u64,
    pub device_metadata_operations: u64,
}

#[cfg(test)]
mod tests;
