//! Prepaid finite errors: trusted details, fixed message, sanitized code, no heap JSON.
use axum::{
    body::HttpBody,
    http::{
        HeaderValue, StatusCode,
        header::{CACHE_CONTROL, CONTENT_LENGTH},
    },
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use cognivium_common::MemoryReservation;
use serde::Serialize;
use uuid::Uuid;

use crate::{
    Error,
    api::{ApiError, error_response::classification},
    wire_json::FixedSliceWriter,
};

pub(super) const OUTPUT_BYTES: usize = 4096;
const _: () =
    assert!(std::mem::size_of::<DiagnosticOwner>() + 256 < super::dispatch::DISPATCH_MEMORY_BYTES);

struct DiagnosticOwner {
    bytes: [u8; OUTPUT_BYTES],
    length: usize,
    _reservation: MemoryReservation,
}
impl AsRef<[u8]> for DiagnosticOwner {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.length]
    }
}

pub(in crate::api) struct Contract {
    pub message: &'static str,
    pub fallback_code: &'static str,
    pub fallback_body: &'static [u8],
}

#[derive(Serialize)]
pub(in crate::api) struct EmptyDetails {}

pub(in crate::api) const SWITCH_CONTRACT: Contract = Contract {
    message: "retention switch did not return a receipt; recover using the original key and request",
    fallback_code: "RETENTION_SWITCH_FAILED",
    fallback_body: br#"{"code":"RETENTION_SWITCH_DIAGNOSTIC_FAILED","retryable":false,"message":"switch observation unavailable; recover original key","trace_id":"","details":{}}"#,
};

/// Only known finite pre-dispatch/admission/Join errors. Provider work must use encode.
pub(super) fn dispatch_response(error: ApiError) -> Result<Response, ApiError> {
    let mut response = error.into_response();
    let length = response
        .body()
        .size_hint()
        .exact()
        .ok_or_else(|| Error::InvalidInput("dispatch error size is unavailable".into()))?;
    let length = HeaderValue::from_str(&length.to_string())
        .map_err(|_| Error::InvalidInput("dispatch error size is invalid".into()))?;
    response
        .headers_mut()
        .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(CONTENT_LENGTH, length);
    Ok(response)
}

#[derive(Serialize)]
struct Envelope<'a, D: Serialize> {
    code: &'a str,
    retryable: bool,
    message: &'static str,
    trace_id: &'a str,
    details: D,
}

pub(in crate::api) fn encode(
    error: &Error,
    details: impl Serialize,
    reservation: MemoryReservation,
    contract: &Contract,
) -> Result<Response, ApiError> {
    let (status, code) = classification(error);
    let code = if !code.is_empty()
        && code.len() <= 128
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    {
        code
    } else {
        contract.fallback_code
    };
    let mut owner = DiagnosticOwner {
        bytes: [0; OUTPUT_BYTES],
        length: 0,
        _reservation: reservation,
    };
    let uuid = Uuid::now_v7();
    let mut trace_buffer = Uuid::encode_buffer();
    let trace_id = uuid.hyphenated().encode_lower(&mut trace_buffer);
    let envelope = Envelope {
        code,
        retryable: matches!(error, Error::Backpressure { .. }),
        message: contract.message,
        trace_id,
        details,
    };
    let mut writer = FixedSliceWriter::new(&mut owner.bytes);
    if serde_json::to_writer(&mut writer, &envelope).is_err() {
        return fallback(contract);
    }
    owner.length = writer.position;
    let mut response = super::response(Bytes::from_owner(owner))?;
    *response.status_mut() = status;
    Ok(response)
}

pub(super) fn fallback(contract: &Contract) -> Result<Response, ApiError> {
    let mut response = super::response(Bytes::from_static(contract.fallback_body))?;
    *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    Ok(response)
}

#[cfg(test)]
mod tests;
