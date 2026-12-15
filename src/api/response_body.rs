use axum::body::Body;
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;

use super::ApiError;
use crate::Error;

pub(super) fn private_json(bytes: Bytes) -> Result<Response, ApiError> {
    private_json_with_status(StatusCode::OK, bytes)
}

pub(super) fn private_json_with_status(
    status: StatusCode,
    bytes: Bytes,
) -> Result<Response, ApiError> {
    let length =
        HeaderValue::from_str(&bytes.len().to_string()).map_err(|_| Error::Corruption {
            offset: 0,
            reason: "owned JSON response length is invalid".into(),
        })?;
    let mut response = (status, Body::from(bytes)).into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_LENGTH, length);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    Ok(response)
}
