mod build;

use std::time::Duration;

use cognivium_retention_api::delta::RetentionDeltaLimits;

use crate::{Error, Result};

use super::super::retention_projection::catch_up::RetentionCatchUpConfig;

const MAX_RETENTION_OPEN_TIMEOUT_MILLIS: u64 = 7 * 24 * 60 * 60 * 1_000;
const MAX_RETENTION_CATCH_UP_COMMITS: usize = 10_000_000;
const MAX_RETENTION_WORKER_MEMORY_BYTES: usize = 1024 * 1024 * 1024;
const MAX_RETENTION_WORKER_IO_BYTES: u64 = 64 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionRuntimeConfig {
    pub maximum_delta_entries: usize,
    pub maximum_delta_mutations_per_commit: usize,
    pub maximum_delta_overlay_bytes: usize,
    pub maximum_catch_up_commits: usize,
    pub durable_record_batch_rows: usize,
    pub open_candidate_budget: usize,
    pub open_io_budget_bytes: u64,
    pub open_timeout_millis: u64,
    pub worker_operation_memory_hard_bytes: usize,
    pub worker_io_budget_bytes: u64,
    pub worker_max_encoded_bytes: usize,
    /// None keeps immediate per-file durability. Some(1..=8) explicitly batches
    /// final-file syncs before Manifest publication; no default performance claim.
    pub build_sync_participants: Option<usize>,
    /// Explicit opt-in; intermediate runs are rebuilt from fixed authority.
    /// Final artifact and Ready durability are unchanged.
    pub build_recomputable_sort_runs: bool,
}

impl Default for RetentionRuntimeConfig {
    fn default() -> Self {
        Self {
            maximum_delta_entries: 1_000_000,
            maximum_delta_mutations_per_commit: 256,
            maximum_delta_overlay_bytes: 256 * 1024 * 1024,
            maximum_catch_up_commits: 250_000,
            durable_record_batch_rows: 256,
            open_candidate_budget: 64_250_000,
            open_io_budget_bytes: 8 * 1024 * 1024 * 1024 * 1024,
            open_timeout_millis: 24 * 60 * 60 * 1_000,
            worker_operation_memory_hard_bytes: 64 * 1024 * 1024,
            worker_io_budget_bytes: 8 * 1024 * 1024 * 1024,
            worker_max_encoded_bytes: 64 * 1024 * 1024,
            build_sync_participants: None,
            build_recomputable_sort_runs: false,
        }
    }
}

impl RetentionRuntimeConfig {
    pub fn validate(self) -> Result<()> {
        self.delta().validate().map_err(invalid)?;
        self.publication_policy().validate().map_err(invalid)?;
        let required_candidates = self
            .maximum_catch_up_commits
            .checked_mul(
                self.maximum_delta_mutations_per_commit
                    .checked_add(1)
                    .ok_or_else(invalid_overflow)?,
            )
            .ok_or_else(invalid_overflow)?;
        if self.maximum_catch_up_commits == 0
            || self.maximum_catch_up_commits > MAX_RETENTION_CATCH_UP_COMMITS
            || self.durable_record_batch_rows == 0
            || self.durable_record_batch_rows > 256
            || self.open_candidate_budget < required_candidates
            || self.open_io_budget_bytes == 0
            || self.open_timeout_millis == 0
            || self.open_timeout_millis > MAX_RETENTION_OPEN_TIMEOUT_MILLIS
            || self.worker_operation_memory_hard_bytes == 0
            || self.worker_operation_memory_hard_bytes > MAX_RETENTION_WORKER_MEMORY_BYTES
            || self.worker_io_budget_bytes == 0
            || self.worker_io_budget_bytes > MAX_RETENTION_WORKER_IO_BYTES
            || self.worker_max_encoded_bytes == 0
            || self.worker_max_encoded_bytes > self.worker_operation_memory_hard_bytes
        {
            return Err(Error::InvalidInput(
                "retention runtime limits are invalid or internally inconsistent".into(),
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn delta(self) -> RetentionDeltaLimits {
        RetentionDeltaLimits {
            maximum_entries: self.maximum_delta_entries,
            maximum_batch_mutations: self.maximum_delta_mutations_per_commit,
            maximum_overlay_bytes: self.maximum_delta_overlay_bytes,
        }
    }

    pub(in crate::engine) fn publication_policy(
        self,
    ) -> cognivium_retention_runtime::RetentionPublicationPolicy {
        self.build_sync_participants.map_or(
            cognivium_retention_runtime::RetentionPublicationPolicy::Immediate,
            |participants| cognivium_retention_runtime::RetentionPublicationPolicy::Batched {
                participants,
            },
        )
    }

    pub(super) fn catch_up(self) -> RetentionCatchUpConfig {
        RetentionCatchUpConfig {
            maximum_commits: self.maximum_catch_up_commits,
            maximum_mutations_per_commit: self.maximum_delta_mutations_per_commit,
            durable_record_batch_rows: self.durable_record_batch_rows,
        }
    }

    pub(super) fn timeout(self) -> Duration {
        Duration::from_millis(self.open_timeout_millis)
    }
}

fn invalid(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!(
        "retention runtime configuration is invalid: {}: {}",
        error.code, error.message
    ))
}

fn invalid_overflow() -> Error {
    Error::InvalidInput("retention runtime candidate budget overflows".into())
}
