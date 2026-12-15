//! Shared request and response contracts for encrypted HTTP routes.

use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;

use super::{ApiError, response_body};
use crate::{EncryptedDatabase, Error};

pub(super) fn idempotency_key(headers: &HeaderMap) -> Result<&str, ApiError> {
    let mut values = headers.get_all("idempotency-key").iter();
    let value = values.next().ok_or_else(missing_idempotency_key)?;
    if values.next().is_some() {
        return Err(missing_idempotency_key());
    }
    value.to_str().map_err(|_| missing_idempotency_key())
}

fn missing_idempotency_key() -> ApiError {
    ApiError::new(Error::InvalidInput(
        "exactly one valid Idempotency-Key header is required".into(),
    ))
}

pub(super) fn encoded<T: serde::Serialize>(
    db: &EncryptedDatabase,
    status: StatusCode,
    value: &T,
) -> Result<Response, ApiError> {
    response_body::private_json_with_status(status, db.encode_http_response(value)?)
}
