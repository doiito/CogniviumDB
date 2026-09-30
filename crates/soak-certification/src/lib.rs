#![forbid(unsafe_code)]

//! Durable, engine-neutral control plane for production soak certification.
//!
//! This crate owns certification identities, portable event wire, immutable
//! event publication, recovery and aggregation. Product workload execution is
//! injected by a higher-level supervisor and never enters the database core.

mod aggregate;
mod diagnostic;
mod diagnostic_wire;
mod error;
mod event;
mod fixed_wire;
mod plan;
mod protocol;
mod protocol_wire;
mod store;
mod wire;
mod workload;
mod workload_wire;

pub use aggregate::{CertificationDecision, SoakAggregate};
pub use diagnostic::{AttemptDiagnostic, FailureStage, VerifiedDiagnostic};
pub use event::{Coverage, OperationCounts, ResourceObservation, SoakEvent, VerifiedEvent};
pub use plan::{Architecture, CertificationTier, ControlLimits, CoverageMinimums, SoakPlan};
pub use protocol::{WindowReceipt, WindowRequest};
pub use store::SoakStore;
pub use workload::{WorkloadKey, WorkloadPlan, WorkloadProvider, WorkloadRegistry};

#[cfg(test)]
mod tests;
