mod digest;
mod grant_file;
mod provider;
mod reference;

#[cfg(test)]
mod tests;

pub use digest::{
    ApprovalDigestError, ApprovalRequestDigest, MAX_APPROVAL_REQUEST_BYTES, digest_request_json,
};
pub use grant_file::{
    ApprovalConfigurationError, ApprovalConfigurationErrorKind, GrantFileApprovalProvider,
    MAX_APPROVAL_GRANT_FILE_BYTES,
};
pub use provider::{
    ApprovalBroker, ApprovalError, ApprovalErrorKind, ApprovalOperation, ApprovalProvider,
    ApprovalRequest, DenyApprovalProvider, MAX_CONCURRENT_APPROVAL_RESOLVES,
};
pub use reference::{ApprovalReference, ApprovalReferenceError};

pub const DELETION_HOLD_ESTABLISH_TOOL: &str = "cognivium_deletion_hold_establish";
pub const DELETION_HOLD_RELEASE_TOOL: &str = "cognivium_deletion_hold_release";

pub(crate) const MAX_DELETION_ID_BYTES: usize = 4_096;

pub(crate) fn valid_deletion_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_DELETION_ID_BYTES
        && !value.chars().any(char::is_control)
}
