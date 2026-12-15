//! Volatile Active Retention runtime.
//!
//! Durable lifecycle truth stays in `retention-catalog`; this module owns the
//! verified artifact handle, reconstructed delta, and atomic process-local
//! installation only.

mod admission;
mod candidate;
pub(in crate::engine) use candidate::PreparedFirstActivationCandidate;
pub(in crate::engine) use candidate::{
    CertifiedExistingRetentionSwitch, PreparedExistingSwitchCandidate,
};
mod composition;
mod config;
mod encrypted_binding;
#[cfg(unix)]
pub(in crate::engine) mod encrypted_publication;
mod open;
mod operation_io;
mod state;

pub use config::RetentionRuntimeConfig;
pub use state::{RetentionRuntimePhase, RetentionRuntimeSnapshot};

pub(in crate::engine) use admission::{RetentionOperationAdmission, RetentionOperationPermit};
pub(in crate::engine) use composition::{retention_sort_policy, with_paged_defaults};
pub(in crate::engine) use encrypted_binding::physical_binding as encrypted_artifact_binding;
pub(in crate::engine) use open::RETENTION_ARTIFACT_INDEX_ID;
pub(super) use open::runtime_error;
pub(in crate::engine) use open::{
    OpenedRetentionCandidate, RetentionCandidateRequest, open_candidate, open_encrypted_candidate,
};
pub(in crate::engine) use operation_io::run_operation;
pub(super) use state::RetentionCommitAdmission;
pub(super) use state::{ActiveRetentionRuntime, RetentionCommitSync, RetiredRetentionHandle};
pub(in crate::engine) use state::{
    CertifiedRetentionCommit, DurableRetentionCommit, DurableRetentionSwitch,
    OwnedRetentionCommitAdmission, OwnedRetentionSwitchAdmission, RetentionSwitchTicket,
    RetiredRetentionSwitch,
};

#[cfg(test)]
pub(in crate::engine) mod tests;
