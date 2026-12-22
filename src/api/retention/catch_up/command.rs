use super::*;
use cognivium_common::MemoryReservation;
use tokio::sync::oneshot;

type Reply = oneshot::Sender<Result<Response, ApiError>>;
pub(super) type TerminalReply = (Reply, Result<Response, ApiError>);

pub(super) enum Operation {
    Status,
    Advance,
    Refresh,
    Activate { key: String, expected: Option<u64> },
    Rollback { key: String, expected: u64 },
}

pub(super) struct Job {
    pub operation: Operation,
    pub scope: crate::RetentionManageScope,
    pub input: MemoryReservation,
    pub dispatch: MemoryReservation,
    pub reply: Reply,
}

pub(super) struct Prepare {
    pub request: RetentionCatchUpRequest,
    pub scope: crate::RetentionManageScope,
    pub input: MemoryReservation,
    pub dispatch: MemoryReservation,
    pub reply: Reply,
}
