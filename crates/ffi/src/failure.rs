use cogniviumdb::Error;
use serde::Serialize;

use crate::Status;

#[derive(Debug)]
pub(crate) struct Failure {
    pub status: Status,
    pub code: String,
    pub retryable: bool,
    pub message: String,
}

impl Failure {
    pub fn invalid(code: &str, message: impl Into<String>) -> Self {
        Self {
            status: Status::InvalidArgument,
            code: code.to_owned(),
            retryable: false,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            status: Status::InternalError,
            code: "INTERNAL_ERROR".to_owned(),
            retryable: false,
            message: message.into(),
        }
    }

    pub fn exhausted(message: impl Into<String>) -> Self {
        Self {
            status: Status::ResourceExhausted,
            code: "RESOURCE_EXHAUSTED".to_owned(),
            retryable: true,
            message: message.into(),
        }
    }

    pub fn with_status(mut self, status: Status) -> Self {
        self.status = status;
        self
    }

    pub fn json(&self) -> Vec<u8> {
        serde_json::to_vec(&FailureEnvelope {
            ok: false,
            error: FailureBody {
                code: &self.code,
                retryable: self.retryable,
                message: &self.message,
            },
        })
        .expect("serializing strings into a JSON failure cannot fail")
    }
}

impl From<serde_json::Error> for Failure {
    fn from(error: serde_json::Error) -> Self {
        Self::invalid("INVALID_JSON", error.to_string())
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        let (code, retryable) = match &error {
            Error::Unauthorized => ("UNAUTHORIZED", false),
            Error::Forbidden => ("FORBIDDEN", false),
            Error::NotFound => ("NOT_FOUND", false),
            Error::InvalidInput(_) | Error::Serialization(_) => ("INVALID_REQUEST", false),
            Error::Conflict(_) | Error::AlreadyOpen(_) => ("CONFLICT", false),
            Error::CodedConflict { code, .. } => (code.as_str(), false),
            Error::DeadlineExceeded => ("DEADLINE_EXCEEDED", false),
            Error::Backpressure { code, .. } => (code.as_str(), true),
            Error::RecoveryRequired { code, .. } => (code.as_str(), false),
            Error::Io(_) | Error::Corruption { .. } | Error::IncompatibleFormat(_) => {
                ("INTERNAL_ERROR", false)
            }
        };
        Self {
            status: Status::DatabaseError,
            code: code.to_owned(),
            retryable,
            message: error.to_string(),
        }
    }
}

#[derive(Serialize)]
struct FailureEnvelope<'a> {
    ok: bool,
    error: FailureBody<'a>,
}

#[derive(Serialize)]
struct FailureBody<'a> {
    code: &'a str,
    retryable: bool,
    message: &'a str,
}
