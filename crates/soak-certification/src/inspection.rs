use crate::{ReportStatus, SoakAggregate, SoakPlan, WorkloadPlan};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityRecoveryMode {
    FullScan,
    TailReplay,
    UnchangedState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingPublication {
    Event {
        sequence: u64,
        attempt: u32,
        digest: [u8; 32],
        already_committed: bool,
    },
    Diagnostic {
        sequence: u64,
        attempt: u32,
        digest: [u8; 32],
        already_committed: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoakInspection {
    pub plan: SoakPlan,
    pub workload: WorkloadPlan,
    pub aggregate: SoakAggregate,
    pub diagnostic_count: u64,
    pub current_failed_attempts: u32,
    pub final_diagnostic_digest: [u8; 32],
    pub last_database_head: Option<u64>,
    pub last_database_identity_digest: Option<[u8; 32]>,
    pub last_finished_unix_ms: Option<u64>,
    pub pending: Option<PendingPublication>,
    pub report: ReportStatus,
}
