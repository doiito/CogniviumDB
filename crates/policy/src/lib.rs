#![forbid(unsafe_code)]

//! Immutable, tenant-local policy evaluation. This kernel does not authenticate
//! callers or obtain authoritative resource labels; adapters must do both.

mod budget;
mod evaluate;
mod model;
mod prepared;
mod relationship;
mod snapshot;

pub use budget::EvaluationBudget;
pub use evaluate::ObjectGrant;
pub use model::{
    ObjectKind, RelationshipDirection, RelationshipView, RequestContext, ResourceView,
    valid_field_name,
};
pub use prepared::PreparedObjectAuthorization;
pub use relationship::RelationshipGrant;
pub use snapshot::{
    CreatedLabelMetadata, MAXIMUM_POLICY_BYTES, MAXIMUM_POLICY_FIELD_NAMES, MAXIMUM_RULES,
    PolicySnapshot, creation_defaults_digest,
};

/// Closed, low-cardinality errors contain no subject, object or policy text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolicyError {
    InvalidPolicy,
    InvalidContext,
    TenantMismatch,
    StaleGeneration,
    CapabilityDenied,
    AccessDenied,
    WorkBudgetExceeded,
    DeadlineExceeded,
}

impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidPolicy => "policy configuration is invalid or excessive",
            Self::InvalidContext => "authorization context is invalid or excessive",
            Self::TenantMismatch => "authorization tenant mismatch",
            Self::StaleGeneration => "authorization generation mismatch",
            Self::CapabilityDenied => "request capability does not permit the action",
            Self::AccessDenied => "object or field access denied",
            Self::WorkBudgetExceeded => "authorization work budget exhausted",
            Self::DeadlineExceeded => "authorization absolute deadline exceeded",
        })
    }
}

impl std::error::Error for PolicyError {}

#[cfg(test)]
mod tests;
