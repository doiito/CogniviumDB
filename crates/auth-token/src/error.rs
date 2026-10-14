use std::fmt::{Display, Formatter};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenErrorKind {
    Configuration,
    Malformed,
    InvalidSignature,
    InvalidIssuer,
    InvalidAudience,
    NotYetValid,
    Expired,
    Revoked,
    CapabilityDenied,
    ConstraintDenied,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenError {
    pub kind: TokenErrorKind,
    message: &'static str,
}

impl TokenError {
    pub(crate) const fn new(kind: TokenErrorKind, message: &'static str) -> Self {
        Self { kind, message }
    }

    #[must_use]
    pub const fn message(&self) -> &'static str {
        self.message
    }
}

impl Display for TokenError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message)
    }
}

impl std::error::Error for TokenError {}

pub(crate) const fn configuration(message: &'static str) -> TokenError {
    TokenError::new(TokenErrorKind::Configuration, message)
}

pub(crate) const fn malformed(message: &'static str) -> TokenError {
    TokenError::new(TokenErrorKind::Malformed, message)
}

pub(crate) const fn invalid_signature(message: &'static str) -> TokenError {
    TokenError::new(TokenErrorKind::InvalidSignature, message)
}
