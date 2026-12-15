//! Durable, current object-policy publication. Business labels and all query
//! entry points are integrated separately; this module exposes no anonymous read.
use super::*;

mod activation;
mod active;
pub use activation::ObjectSecurityAnchorBootstrapAuthority;
pub(in crate::engine) use activation::{activate_anchor, bootstrap_anchor, open_anchor_source};
mod anchor;
pub use anchor::ObjectSecurityAnchorAuthority;
pub(in crate::engine) use anchor::{
    PreparedAnchorBinding, prepare_anchor_binding, require_unbound_anchor,
};
mod catalog;
mod control;
mod hook_trust;
mod hooks;
pub(in crate::engine) mod host;
pub(in crate::engine) use control::ControlQueryBinding;
pub(in crate::engine) use control::PreparedNeutralExtension;
pub(in crate::engine) use control::prepare_control_for_encrypted;
pub use control::{
    EncryptedObjectSecurityAnchorControl, ObjectPolicyFilePublishOptions,
    ObjectSecurityAnchorControl, ObjectSecurityAnchorControlReport,
};
mod maintenance;
pub use maintenance::ObjectSecurityHistoryMaintenanceAuthority;
mod planner;
mod principal;
mod publication;
mod readiness;
pub(in crate::engine) use readiness::check_anchor_host;
mod security_state;
mod source;
mod succession;
mod validation;

#[cfg(test)]
mod tests;

pub(in crate::engine) use active::current_active_anchor_for_host;
pub(in crate::engine) use active::floor_error as data_floor_error;
pub use active::{
    ActiveObjectPolicyLease, ActiveObjectSecurityLease, EncryptedActiveObjectSecurityLease,
};
pub(super) use catalog::{PolicyCatalog, ResourceWriteAdmission, SecurityAdmission};
pub(in crate::engine) use planner::{
    OwnedPolicyIntegrationRecord, PlannedPolicyIntegration, PreparedHookRulePublication,
    PreparedPolicyPublication, prepare_hook_rule_publication, prepare_policy_publication,
};
pub use principal::{ObjectPolicyPrincipal, ObjectPolicyRequestScope};
pub use security_state::ObjectSecurityState;
pub(in crate::engine) use source::load_encrypted_object_policy;
pub use source::{EncryptedObjectPolicyLease, ObjectPolicyLease};
pub(in crate::engine) use succession::prepare_for_host as prepare_anchor_succession;
pub use succession::{
    EncryptedObjectSecurityHistoryChunk, EncryptedPreparedObjectSecurityHistory,
    ObjectSecurityHistoryChunk, ObjectSecurityHistoryStats, PreparedObjectSecurityHistory,
};
pub use succession::{EncryptedPreparedObjectSecuritySuccession, PreparedObjectSecuritySuccession};
pub(in crate::engine) use succession::{
    prepare_history as prepare_history_for_host, work_error as history_work_error,
};
pub(super) use validation::prepare_admission;

pub const MANAGE_ACTION: &str = "security.policy.manage";
pub const MAXIMUM_TENANTS: usize = 4096;
const CATALOG_MEMORY_BYTES: usize = 4 * 1024 * 1024;
const MAXIMUM_DURABLE_POINT_BYTES: usize = 4 * 1024 * 1024;

fn identity(tenant: &str) -> String {
    format!("object-policy:{}", blake3::hash(tenant.as_bytes()).to_hex())
}

pub(super) fn deadline(millis: u64) -> Result<Deadline> {
    if !(1..=30_000).contains(&millis) {
        return Err(Error::InvalidInput(
            "object-policy deadline must be in 1..=30000 ms".into(),
        ));
    }
    Ok(Deadline::after(Duration::from_millis(millis)))
}

pub(in crate::engine) fn policy_error(error: cognivium_policy::PolicyError) -> Error {
    use cognivium_policy::PolicyError;
    match error {
        PolicyError::DeadlineExceeded => Error::DeadlineExceeded,
        PolicyError::WorkBudgetExceeded => Error::Backpressure {
            code: "OBJECT_POLICY_WORK_BUDGET".into(),
            message: "object-policy work budget exhausted".into(),
        },
        _ => Error::Forbidden,
    }
}
