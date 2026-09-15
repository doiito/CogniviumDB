use std::io;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("database is already open: {0}")]
    AlreadyOpen(String),
    #[error("database format is incompatible: {0}")]
    IncompatibleFormat(String),
    #[error("database corruption at byte {offset}: {reason}")]
    Corruption { offset: u64, reason: String },
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("resource not found")]
    NotFound,
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("{code}: {message}")]
    CodedConflict { code: String, message: String },
    #[error("{code}: {message}")]
    Backpressure { code: String, message: String },
    #[error("{code}: {message}")]
    RecoveryRequired { code: String, message: String },
    #[error("unauthorized")]
    Unauthorized,
    #[error("forbidden")]
    Forbidden,
    #[error("request deadline exceeded")]
    DeadlineExceeded,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
