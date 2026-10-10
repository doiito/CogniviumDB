//! Volatile Active Retention runtime.
//!
//! Durable lifecycle truth stays in `retention-catalog`; this module owns the
//! verified artifact handle, reconstructed delta, and atomic process-local
//! installation only.

mod admission;
mod candidate;
mod composition;
mod config;
mod open;
mod state;

pub use config::RetentionRuntimeConfig;
pub use state::{RetentionRuntimePhase, RetentionRuntimeSnapshot};

pub(in crate::engine) use admission::RetentionOperationPermit;
pub(in crate::engine) use composition::with_paged_defaults;
pub(in crate::engine) use open::RETENTION_ARTIFACT_INDEX_ID;
pub(super) use open::runtime_error;
pub(in crate::engine) use open::{
    OpenedRetentionCandidate, RetentionCandidateRequest, open_candidate,
};
pub(super) use state::{ActiveRetentionRuntime, RetentionCommitSync, RetiredRetentionHandle};

#[cfg(test)]
mod tests;
