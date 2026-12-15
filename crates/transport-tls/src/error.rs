use std::{error::Error, fmt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsErrorKind {
    Configuration,
    Boundary,
    Path,
    Certificate,
    PrivateKey,
    Trust,
    Revocation,
    Identity,
    Policy,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TlsError {
    kind: TlsErrorKind,
    message: &'static str,
}

impl TlsError {
    pub(crate) const fn new(kind: TlsErrorKind, message: &'static str) -> Self {
        Self { kind, message }
    }

    #[must_use]
    pub const fn kind(self) -> TlsErrorKind {
        self.kind
    }
}

impl fmt::Debug for TlsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TlsError")
            .field("kind", &self.kind)
            .field("message", &self.message)
            .finish()
    }
}

impl fmt::Display for TlsError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message)
    }
}

impl Error for TlsError {}

pub(crate) const fn configuration(message: &'static str) -> TlsError {
    TlsError::new(TlsErrorKind::Configuration, message)
}

pub(crate) const fn boundary(message: &'static str) -> TlsError {
    TlsError::new(TlsErrorKind::Boundary, message)
}
