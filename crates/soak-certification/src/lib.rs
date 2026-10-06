#![forbid(unsafe_code)]

//! Durable, engine-neutral control plane for production soak certification.
//!
//! This crate owns certification identities, portable event wire, immutable
//! event publication, recovery and aggregation. Product workload execution is
//! injected by a higher-level supervisor and never enters the database core.

mod aggregate;
mod authority_faults;
mod authority_progress;
mod authority_replay;
mod authority_state;
mod authority_state_store;
mod authority_state_wire;
mod diagnostic;
mod diagnostic_wire;
mod error;
mod event;
mod fixed_wire;
mod formats;
mod inspection;
mod latency;
mod latency_wire;
mod maintenance_schedule;
mod owner_wire;
mod plan;
mod protocol;
mod protocol_wire;
mod report_aggregate;
mod report_namespace;
mod report_schema;
mod report_store;
mod runner;
mod store;
mod wire;
mod worker_identity;
mod workload;
mod workload_wire;

pub use aggregate::{CertificationDecision, SoakAggregate};
#[cfg(any(test, feature = "fault-injection"))]
pub use authority_faults::{
    AuthorityStateFaultAction, AuthorityStateFaultController, AuthorityStateFaultPoint,
};
pub use authority_state_wire::AUTHORITY_STATE_BYTES as WINDOW_AUTHORITY_STATE_BYTES;
pub use diagnostic::{AttemptDiagnostic, FailureStage, VerifiedDiagnostic};
pub use diagnostic_wire::DIAGNOSTIC_BYTES as WINDOW_DIAGNOSTIC_BYTES;
pub use event::{Coverage, OperationCounts, ResourceObservation, SoakEvent, VerifiedEvent};
pub use formats::{
    ControlFormatDescriptor, ControlFormatKind, ControlFormatLayout, ControlFormatVersion,
    control_format_descriptors, control_formats_digest,
};
pub use inspection::{AuthorityRecoveryMode, PendingPublication, SoakInspection};
pub use latency::{
    LATENCY_ALGORITHM, LATENCY_BUCKETS, LATENCY_MAXIMUM_RELATIVE_BUCKET_WIDTH_PPM,
    LatencyHistogram, OperationLatencyClass, OperationLatencySet,
};
pub use maintenance_schedule::{
    AnalyticsMaintenance, IndexMaintenanceLayout, IndexMaintenanceSchedule,
};
pub use plan::{
    Architecture, AuthorityStatePolicy, CertificationTier, ControlLimits, CoverageMinimums,
    SoakPlan,
};
pub use protocol::{WindowReceipt, WindowRequest};
pub use protocol_wire::{
    RECEIPT_BYTES as WINDOW_RECEIPT_BYTES, REQUEST_BYTES as WINDOW_REQUEST_BYTES,
};
pub use report_schema::{
    BuildEvidence, FinalReportBody, FinalReportEnvironment, Hex16, Hex32, LeafDeviceEvidence,
    ReportBlocker, ReportStatus, RootRole, RootStorageEvidence, RuntimeEvidence,
    StorageTopologyStatus, VerifiedFinalReport,
};
pub use runner::{
    AttemptProcessFacts, CompletedWindow, RunnerStep, SoakRunner, StderrEvidence, WindowExecution,
    WindowExecutor, WindowFailure, WindowOutcome,
};
pub use store::SoakStore;
pub use wire::EVENT_BYTES as WINDOW_EVENT_BYTES;
pub use worker_identity::WorkerControlIdentity;
pub use workload::{WorkloadKey, WorkloadPlan, WorkloadProvider, WorkloadRegistry};

#[cfg(test)]
mod tests;
