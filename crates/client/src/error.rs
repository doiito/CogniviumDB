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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum GrpcStatus {
    Cancelled = 1,
    Unknown = 2,
    InvalidArgument = 3,
    DeadlineExceeded = 4,
    NotFound = 5,
    AlreadyExists = 6,
    PermissionDenied = 7,
    ResourceExhausted = 8,
    FailedPrecondition = 9,
    Aborted = 10,
    OutOfRange = 11,
    Unimplemented = 12,
    Internal = 13,
    Unavailable = 14,
    DataLoss = 15,
    Unauthenticated = 16,
}

impl GrpcStatus {
    pub(crate) fn from_wire(value: u8) -> Option<Self> {
        Some(match value {
            1 => Self::Cancelled,
            2 => Self::Unknown,
            3 => Self::InvalidArgument,
            4 => Self::DeadlineExceeded,
            5 => Self::NotFound,
            6 => Self::AlreadyExists,
            7 => Self::PermissionDenied,
            8 => Self::ResourceExhausted,
            9 => Self::FailedPrecondition,
            10 => Self::Aborted,
            11 => Self::OutOfRange,
            12 => Self::Unimplemented,
            13 => Self::Internal,
            14 => Self::Unavailable,
            15 => Self::DataLoss,
            16 => Self::Unauthenticated,
            _ => return None,
        })
    }

    #[must_use]
    pub const fn retryable(self) -> bool {
        matches!(
            self,
            Self::Aborted | Self::ResourceExhausted | Self::Unavailable
        )
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct GrpcServerError {
    status: GrpcStatus,
    resource_code: Option<&'static str>,
}

impl GrpcServerError {
    pub(crate) const fn new(status: GrpcStatus, resource_code: Option<&'static str>) -> Self {
        Self {
            status,
            resource_code,
        }
    }

    #[must_use]
    pub const fn status(&self) -> GrpcStatus {
        self.status
    }

    #[must_use]
    pub const fn retryable(&self) -> bool {
        self.status.retryable()
    }

    #[must_use]
    pub const fn resource_code(&self) -> Option<&'static str> {
        self.resource_code
    }
}

impl fmt::Debug for GrpcServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GrpcServerError")
            .field("status", &self.status)
            .field("retryable", &self.retryable())
            .field("resource_code", &self.resource_code)
            .finish()
    }
}

impl fmt::Display for GrpcServerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "gRPC server returned {:?}", self.status)
    }
}

impl std::error::Error for GrpcServerError {}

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
    #[error("request was cancelled")]
    Cancelled,
    #[error("request deadline expired")]
    DeadlineExceeded,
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
    #[error("{0}")]
    GrpcServer(Box<GrpcServerError>),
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
