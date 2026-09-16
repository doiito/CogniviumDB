use std::fmt;

use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportFailure {
    Timeout,
    Connect,
    RequestOrResponse,
}

#[derive(Clone, PartialEq, Eq)]
pub struct ServerFailure {
    pub status: u16,
    pub code: String,
    pub retryable: bool,
    pub trace_id: String,
}

impl fmt::Debug for ServerFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServerFailure")
            .field("status", &self.status)
            .field("code", &self.code)
            .field("retryable", &self.retryable)
            .field("trace_id", &self.trace_id)
            .finish()
    }
}

impl fmt::Display for ServerFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "replication source returned HTTP {} {} (trace {})",
            self.status, self.code, self.trace_id
        )
    }
}

#[derive(Debug, Error)]
pub enum ReplicationHttpError {
    #[error("replication HTTP configuration error: {0}")]
    Configuration(String),
    #[error("replication transport failure ({kind:?}): {message}")]
    Transport {
        kind: TransportFailure,
        message: String,
    },
    #[error("replication response exceeded the {limit}-byte limit")]
    ResponseTooLarge { limit: usize },
    #[error("replication protocol error: {0}")]
    Protocol(String),
    #[error("{0}")]
    Server(Box<ServerFailure>),
}

impl ReplicationHttpError {
    pub(crate) fn configuration(message: impl Into<String>) -> Self {
        Self::Configuration(message.into())
    }

    pub(crate) fn protocol(message: impl Into<String>) -> Self {
        Self::Protocol(message.into())
    }

    pub const fn retryable(&self) -> bool {
        match self {
            Self::Transport { .. } => true,
            Self::Server(error) => error.retryable,
            Self::Configuration(_) | Self::ResponseTooLarge { .. } | Self::Protocol(_) => false,
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct ErrorEnvelope {
    pub code: String,
    pub retryable: bool,
    pub trace_id: String,
}
