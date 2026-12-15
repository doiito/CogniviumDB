//! Shared HTTP error classification; preserves legacy envelopes and query receipts.
use super::{MAX_QUERY_FAILURE_DETAIL_BYTES, QUERY_FAILURE_DETAIL_KEY};
use crate::{Error, engine::QueryFailure};
use axum::{
    Json,
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, WWW_AUTHENTICATE},
    },
    response::{IntoResponse, Response},
};
use serde::Serialize;
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug)]
pub struct ApiError {
    error: Error,
    trace_id: String,
    query_receipt: Option<String>,
}
impl ApiError {
    pub(super) fn new(error: Error) -> Self {
        Self {
            error,
            trace_id: Uuid::now_v7().to_string(),
            query_receipt: None,
        }
    }

    pub(super) fn source_error(&self) -> &Error {
        &self.error
    }
}
impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self::new(error)
    }
}

impl From<QueryFailure> for ApiError {
    fn from(failure: QueryFailure) -> Self {
        let mut api = Self::new(failure.error);
        if let Some(receipt) = failure.receipt
            && let Ok(encoded) = serde_json::to_string(&receipt)
            && encoded.len() <= MAX_QUERY_FAILURE_DETAIL_BYTES
        {
            api.query_receipt = Some(encoded);
        }
        api
    }
}

#[derive(Debug, Serialize)]
pub(super) struct ErrorEnvelope {
    pub(super) code: String,
    pub(super) retryable: bool,
    pub(super) message: String,
    pub(super) trace_id: String,
    pub(super) details: HashMap<String, String>,
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let authorization_unavailable = matches!(
            &self.error,
            Error::Backpressure { code, .. } if code == "AUTHORIZATION_PROVIDER_UNAVAILABLE"
        );
        let (status, code) = classification(&self.error);
        let retryable = matches!(&self.error, Error::Backpressure { .. });
        let message = self.error.to_string();
        let details = self.query_receipt.map_or_else(HashMap::new, |receipt| {
            HashMap::from([(QUERY_FAILURE_DETAIL_KEY.to_owned(), receipt)])
        });
        let mut response = (
            status,
            Json(ErrorEnvelope {
                code: code.to_owned(),
                retryable,
                message,
                trace_id: self.trace_id,
                details,
            }),
        )
            .into_response();
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN)
            || authorization_unavailable
        {
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        }
        if status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

pub(super) fn classification(error: &Error) -> (StatusCode, &str) {
    match error {
        Error::Unauthorized => (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"),
        Error::Forbidden => (StatusCode::FORBIDDEN, "FORBIDDEN"),
        Error::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND"),
        Error::InvalidInput(_) | Error::Serialization(_) => {
            (StatusCode::BAD_REQUEST, "INVALID_REQUEST")
        }
        Error::Conflict(_) | Error::AlreadyOpen(_) => (StatusCode::CONFLICT, "CONFLICT"),
        Error::CodedConflict { code, .. } => (StatusCode::CONFLICT, code.as_str()),
        Error::DeadlineExceeded => (StatusCode::REQUEST_TIMEOUT, "DEADLINE_EXCEEDED"),
        Error::Backpressure { code, .. } => (StatusCode::SERVICE_UNAVAILABLE, code.as_str()),
        Error::RecoveryRequired { code, .. } => (StatusCode::SERVICE_UNAVAILABLE, code.as_str()),
        Error::Io(_) | Error::Corruption { .. } | Error::IncompatibleFormat(_) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR")
        }
    }
}
