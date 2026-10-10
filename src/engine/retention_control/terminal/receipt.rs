use crate::Result;
use crate::engine::{ArtifactReconcileReport, persistence::corrupt_message};
use crate::model::ManagedWriteResponse;
use cognivium_common::MemoryReservation;
use cognivium_resource_governor::DeviceIoOperationReceipt;
use cognivium_retention_control_api::{
    RetentionLifecycleState, RetentionTerminalKind, RetentionTerminalResponse,
};
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetentionTerminalProgress {
    pub quarantined: u64,
    pub quarantined_bytes: u64,
    pub physical_pending: u64,
}

#[derive(Debug)]
pub struct RetentionTerminalReceipt {
    logical: RetentionTerminalResponse,
    physical: Option<RetentionTerminalProgress>,
    device: DeviceIoOperationReceipt,
    _memory: MemoryReservation,
}

impl RetentionTerminalReceipt {
    pub fn view(&self) -> &RetentionTerminalResponse {
        &self.logical
    }
    /// None on an idempotent replay: no physical compensation was attempted.
    pub fn progress(&self) -> Option<RetentionTerminalProgress> {
        self.physical
    }
    /// Actual device work, including the bounded durable point on replay.
    pub fn io(&self) -> DeviceIoOperationReceipt {
        self.device
    }
}
impl Serialize for RetentionTerminalReceipt {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.logical.serialize(serializer)
    }
}

pub(super) fn make(
    transaction: ManagedWriteResponse,
    kind: RetentionTerminalKind,
    generations: Vec<u64>,
    physical: Option<ArtifactReconcileReport>,
    device: DeviceIoOperationReceipt,
    memory: MemoryReservation,
) -> Result<RetentionTerminalReceipt> {
    let aggregate = match kind {
        RetentionTerminalKind::ReclaimRetired => "retention-reclamation",
        RetentionTerminalKind::DiscardFailed => "retention-failed-discard",
    };
    if transaction.id != aggregate
        || transaction.version != generations.len() as u64
        || transaction.commit_seq == 0
        || transaction.trace_id.is_empty()
        || transaction.trace_id.len() > 128
    {
        return Err(corrupt_message(
            "retention terminal logical receipt identity differs",
        ));
    }
    Ok(RetentionTerminalReceipt {
        logical: RetentionTerminalResponse {
            operation: kind,
            generations,
            state: RetentionLifecycleState::Reclaimed,
            commit_seq: transaction.commit_seq,
            trace_id: transaction.trace_id,
            idempotent_replay: transaction.idempotent_replay,
        },
        physical: physical.map(|report| RetentionTerminalProgress {
            quarantined: report.quarantined,
            quarantined_bytes: report.quarantined_bytes,
            physical_pending: report.physical_pending,
        }),
        device,
        _memory: memory,
    })
}
