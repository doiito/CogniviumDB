use std::error::Error;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OidcErrorKind {
    Configuration,
    Discovery,
    Jwks,
    Composition,
    Cache,
    Network,
    Protocol,
    Refresh,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct OidcError {
    kind: OidcErrorKind,
    message: &'static str,
}

impl OidcError {
    pub(crate) const fn new(kind: OidcErrorKind, message: &'static str) -> Self {
        Self { kind, message }
    }

    #[must_use]
    pub const fn kind(&self) -> OidcErrorKind {
        self.kind
    }

    /// Stable failure returned by external [`crate::OidcFetch`] adapters when
    /// their transport cannot produce a response. Endpoint details belong in
    /// adapter-private telemetry and are deliberately absent from this error.
    #[must_use]
    pub const fn transport_unavailable() -> Self {
        Self::new(
            OidcErrorKind::Network,
            "OIDC fetch transport is unavailable",
        )
    }
}

impl fmt::Debug for OidcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("OidcError")
            .field("kind", &self.kind)
            .field("message", &self.message)
            .finish()
    }
}

impl fmt::Display for OidcError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message)
    }
}

impl Error for OidcError {}

pub(crate) const fn configuration(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Configuration, message)
}

pub(crate) const fn discovery(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Discovery, message)
}

pub(crate) const fn jwks(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Jwks, message)
}

pub(crate) const fn composition(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Composition, message)
}

pub(crate) const fn cache(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Cache, message)
}

pub(crate) const fn network(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Network, message)
}

pub(crate) const fn protocol(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Protocol, message)
}

pub(crate) const fn refresh(message: &'static str) -> OidcError {
    OidcError::new(OidcErrorKind::Refresh, message)
}
