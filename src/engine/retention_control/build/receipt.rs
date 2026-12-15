use cognivium_common::MemoryReservation;
use cognivium_resource_governor::DeviceIoOperationReceipt;
use cognivium_retention_control_api::RetentionWriteResponse;
use cognivium_retention_runtime::RetentionBuildPhysicalObservation;
use serde::Serialize;

use super::super::RetentionWriteReceipt;
use crate::Error;

/// Actual completed physical work, separate from the durable logical receipt.
/// None means unstarted or observation unavailable, never a fresh zero ledger.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct RetentionBuildProgress {
    pub recovered_publication_bytes: u64,
    pub io: Option<DeviceIoOperationReceipt>,
    pub remaining_candidates: Option<u64>,
    pub remaining_logical_io_bytes: Option<u64>,
    /// Process-local provider evidence. It is intentionally excluded from
    /// every serialized API response and durable idempotency receipt.
    #[serde(skip_serializing)]
    pub physical_observation: Option<RetentionBuildPhysicalObservation>,
}

#[derive(Debug)]
pub struct RetentionBuildReceipt {
    logical: RetentionWriteReceipt,
    progress: RetentionBuildProgress,
}

impl RetentionBuildReceipt {
    pub(in crate::engine) fn new(
        logical: RetentionWriteReceipt,
        progress: RetentionBuildProgress,
    ) -> Self {
        Self { logical, progress }
    }
    pub fn view(&self) -> &RetentionWriteResponse {
        self.logical.view()
    }
    pub fn progress(&self) -> RetentionBuildProgress {
        self.progress
    }
}

impl Serialize for RetentionBuildReceipt {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.logical.serialize(serializer)
    }
}

#[derive(Debug)]
struct FailureInner {
    error: Error,
    progress: RetentionBuildProgress,
    _reservation: Option<MemoryReservation>,
}

/// Bounded error owner retains the original error and independent recovery
/// progress, including when rebuilding after a successful quarantine fails.
#[derive(Debug)]
pub struct RetentionBuildFailure(Box<FailureInner>);

impl RetentionBuildFailure {
    pub(in crate::engine) fn unstarted(error: Error) -> Self {
        Self::new(error, RetentionBuildProgress::default(), None)
    }
    pub(in crate::engine) fn new(
        error: Error,
        progress: RetentionBuildProgress,
        reservation: Option<MemoryReservation>,
    ) -> Self {
        Self(Box::new(FailureInner {
            error,
            progress,
            _reservation: reservation,
        }))
    }
    pub fn error(&self) -> &Error {
        &self.0.error
    }
    pub fn progress(&self) -> RetentionBuildProgress {
        self.0.progress
    }
}

impl std::fmt::Display for RetentionBuildFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.error.fmt(f)
    }
}
impl std::error::Error for RetentionBuildFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_observation_is_process_local_and_not_serialized() {
        let progress = RetentionBuildProgress {
            physical_observation: Some(RetentionBuildPhysicalObservation {
                scratch_runs_created: 9,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            progress.physical_observation.unwrap().scratch_runs_created,
            9
        );
        let value = serde_json::to_value(progress).unwrap();
        assert!(value.get("physical_observation").is_none());
        assert_eq!(RetentionBuildProgress::default().physical_observation, None);
    }
}
