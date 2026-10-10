use super::*;
use cognivium_common::MemoryReservation;
use cognivium_resource_governor::DeviceIoOperationReceipt;
use cognivium_retention_control_api::{
    RetentionReclamationContinuation, RetentionReclamationPlanResponse,
};
use serde::Serialize;

#[derive(Debug)]
pub struct RetentionReclamationPlanPage {
    response: RetentionReclamationPlanResponse,
    device: DeviceIoOperationReceipt,
    _memory: MemoryReservation,
}
impl RetentionReclamationPlanPage {
    pub fn view(&self) -> RetentionReclamationPlanResponse<&[RetentionReclamationPlanRow]> {
        RetentionReclamationPlanResponse {
            operation: self.response.operation,
            revision: self.response.revision,
            observed_head: self.response.observed_head,
            minimum_retired_commits: self.response.minimum_retired_commits,
            examined: self.response.examined,
            rows: &self.response.rows,
            continuation: self.response.continuation,
        }
    }
    pub fn io(&self) -> DeviceIoOperationReceipt {
        self.device
    }
}
impl Serialize for RetentionReclamationPlanPage {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.view().serialize(serializer)
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) fn make(
    request: &RetentionReclamationPlanRequest,
    rows: Vec<RetentionReclamationPlanRow>,
    revision: u64,
    head: u64,
    examined: usize,
    continuation: Option<RetentionReclamationContinuation>,
    device: DeviceIoOperationReceipt,
    memory: MemoryReservation,
) -> RetentionReclamationPlanPage {
    RetentionReclamationPlanPage {
        response: RetentionReclamationPlanResponse {
            operation: request.operation,
            revision,
            observed_head: head,
            minimum_retired_commits: request.minimum_retired_commits,
            examined,
            rows,
            continuation,
        },
        device,
        _memory: memory,
    }
}
