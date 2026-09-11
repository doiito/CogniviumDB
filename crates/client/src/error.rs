use std::collections::BTreeMap;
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
pub struct ServerError {
    pub status: u16,
    pub code: String,
    pub retryable: bool,
    pub message: String,
    pub trace_id: String,
    pub details: BTreeMap<String, String>,
    pub raw_body: Vec<u8>,
}

impl fmt::Debug for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ServerError")
            .field("status", &self.status)
            .field("code", &self.code)
            .field("retryable", &self.retryable)
            .field("message", &self.message)
            .field("trace_id", &self.trace_id)
            .field("details", &self.details)
            .field("raw_body_bytes", &self.raw_body.len())
            .finish()
    }
}

impl fmt::Display for ServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "server returned HTTP {} {} (trace {})",
            self.status, self.code, self.trace_id
        )
    }
}

#[derive(Debug, Error)]
pub enum ClientError {
    #[error("client configuration error: {0}")]
    Configuration(String),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("transport failure ({kind:?}): {message}")]
    Transport {
        kind: TransportFailure,
        message: String,
    },
    #[error("response exceeded the configured {limit}-byte limit")]
    ResponseTooLarge { limit: usize },
    #[error("request exceeded the configured {limit}-byte limit")]
    RequestTooLarge { limit: usize },
    #[error("protocol error: {0}")]
    Protocol(String),
    #[error("{0}")]
    Server(Box<ServerError>),
    #[error("JSON codec error: {0}")]
    Json(#[from] serde_json::Error),
}

impl ClientError {
    pub(crate) fn configuration(message: impl Into<String>) -> Self {
        Self::Configuration(message.into())
    }

    pub(crate) fn request(message: impl Into<String>) -> Self {
        Self::InvalidRequest(message.into())
    }

    pub fn server(&self) -> Option<&ServerError> {
        match self {
            Self::Server(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

#[derive(Debug, Deserialize)]
pub(crate) struct ErrorEnvelope {
    pub code: String,
    pub retryable: bool,
    pub message: String,
    pub trace_id: String,
    #[serde(default)]
    pub details: BTreeMap<String, String>,
}
