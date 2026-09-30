#![forbid(unsafe_code)]

//! Durable, engine-neutral control plane for production soak certification.
//!
//! This crate owns certification identities, portable event wire, immutable
//! event publication, recovery and aggregation. Product workload execution is
//! injected by a higher-level supervisor and never enters the database core.

mod aggregate;
mod error;
mod event;
mod plan;
mod store;
mod wire;

pub use aggregate::{CertificationDecision, SoakAggregate};
pub use event::{Coverage, OperationCounts, ResourceObservation, SoakEvent, VerifiedEvent};
pub use plan::{Architecture, CertificationTier, ControlLimits, CoverageMinimums, SoakPlan};
pub use store::SoakStore;

#[cfg(test)]
mod tests;
