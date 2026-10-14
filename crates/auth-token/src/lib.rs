#![forbid(unsafe_code)]

mod algorithm;
mod claims;
mod error;
mod json;
mod jws;
mod trust;

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

use std::collections::BTreeSet;

pub use algorithm::{SignatureAlgorithm, SignatureAlgorithmRegistry, VerificationKey};
pub use error::{TokenError, TokenErrorKind};
pub use trust::{IssuerPolicy, TrustSnapshot};

/// Claims that have passed framing, signature, issuer, audience and temporal
/// validation. API-specific action and resource vocabularies are deliberately
/// applied by the caller so this crate remains reusable and dependency-neutral.
#[derive(Clone, PartialEq, Eq)]
pub struct VerifiedCapability {
    pub issuer: String,
    pub subject: String,
    pub tenant: String,
    pub audiences: BTreeSet<String>,
    pub capabilities: BTreeSet<String>,
    pub resources: BTreeSet<String>,
    pub workspaces: BTreeSet<String>,
    pub purposes: BTreeSet<String>,
    pub issued_at_seconds: u64,
    pub not_before_seconds: Option<u64>,
    pub expires_at_seconds: u64,
    pub policy_generation: u64,
    pub workspace_required: bool,
    pub purpose_required: bool,
    trust_digest: [u8; 32],
}

impl std::fmt::Debug for VerifiedCapability {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VerifiedCapability")
            .field("subject", &self.subject)
            .field("policy_generation", &self.policy_generation)
            .field("claims", &"redacted")
            .finish_non_exhaustive()
    }
}

impl VerifiedCapability {
    /// Applies the request-local half of the signed capability contract. The
    /// caller remains responsible for mapping its action and resource enums to
    /// the stable strings configured in the trust snapshot.
    pub fn authorize(
        &self,
        capability: &str,
        resource: &str,
        workspace: Option<&str>,
        purpose: Option<&str>,
    ) -> Result<(), TokenError> {
        if !self.capabilities.contains(capability) {
            return Err(TokenError::new(
                TokenErrorKind::CapabilityDenied,
                "signed capability does not authorize the requested operation",
            ));
        }
        if !self.resources.contains(resource) {
            return Err(TokenError::new(
                TokenErrorKind::ConstraintDenied,
                "resource constraint denied the request",
            ));
        }
        validate_constraint(
            &self.workspaces,
            self.workspace_required,
            workspace,
            "workspace constraint denied the request",
        )?;
        validate_constraint(
            &self.purposes,
            self.purpose_required,
            purpose,
            "purpose constraint denied the request",
        )
    }
}

fn validate_constraint(
    allowed: &BTreeSet<String>,
    required: bool,
    actual: Option<&str>,
    message: &'static str,
) -> Result<(), TokenError> {
    if required || !allowed.is_empty() {
        let actual =
            actual.ok_or_else(|| TokenError::new(TokenErrorKind::ConstraintDenied, message))?;
        if !allowed.contains(actual) {
            return Err(TokenError::new(TokenErrorKind::ConstraintDenied, message));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
