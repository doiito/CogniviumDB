//! Prepaid finite diagnostics, including after the business deadline expires.
use axum::{http::StatusCode, response::Response};
use bytes::Bytes;
use cognivium_common::MemoryReservation;
use cognivium_retention_control_api::{RetentionBuildIoProgress, RetentionBuildProgressResponse};
use serde::Serialize;
use uuid::Uuid;

use crate::{
    Error, RetentionBuildProgress,
    api::{ApiError, error_response::classification},
    wire_json::FixedSliceWriter,
};

const OUTPUT_BYTES: usize = 4096;
const _: () = assert!(std::mem::size_of::<DiagnosticOwner>() + 256 < super::DISPATCH_MEMORY_BYTES);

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

#[derive(Serialize)]
struct Details<'a> {
    retention_build_progress_v1: &'a str,
}
#[derive(Serialize)]
struct Envelope<'a> {
    code: &'a str,
    retryable: bool,
    message: &'static str,
    trace_id: &'a str,
    details: Details<'a>,
}

pub(super) fn failure(
    error: &Error,
    progress: RetentionBuildProgress,
    reservation: MemoryReservation,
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
        "RETENTION_BUILD_FAILED"
    };
    let mut temporary = [0; 2048];
    let progress = RetentionBuildProgressResponse {
        version: 1,
        recovered_publication_bytes: progress.recovered_publication_bytes,
        io: progress.io.map(|io| RetentionBuildIoProgress {
            admitted_data_bytes: io.admitted_data_bytes,
            data_operations: io.data_operations,
            completed_data_bytes: io.completed_data_bytes,
            completed_read_bytes: io.completed_read_bytes,
            completed_write_bytes: io.completed_write_bytes,
            completed_unclassified_bytes: io.completed_unclassified_bytes,
            metadata_operations: io.metadata_operations,
            bootstrap_metadata_operations: io.bootstrap_metadata_operations,
            failed_operations: io.failed_operations,
            cancelled_operations: io.cancelled_operations,
        }),
        remaining_candidates: progress.remaining_candidates,
        remaining_logical_io_bytes: progress.remaining_logical_io_bytes,
    };
    let mut owner = DiagnosticOwner {
        bytes: [0; OUTPUT_BYTES],
        length: 0,
        _reservation: reservation,
    };
    let encoded = (|| {
        let mut writer = FixedSliceWriter::new(&mut temporary);
        serde_json::to_writer(&mut writer, &progress).ok()?;
        let length = writer.position;
        let progress = std::str::from_utf8(&temporary[..length]).ok()?;
        let uuid = Uuid::now_v7();
        let mut trace_buffer = Uuid::encode_buffer();
        let trace_id = uuid.hyphenated().encode_lower(&mut trace_buffer);
        let envelope = Envelope {
            code,
            retryable: matches!(error, Error::Backpressure { .. }),
            message: "retention build did not return a receipt; retry the original key and request",
            trace_id,
            details: Details {
                retention_build_progress_v1: progress,
            },
        };
        let mut writer = FixedSliceWriter::new(&mut owner.bytes);
        serde_json::to_writer(&mut writer, &envelope).ok()?;
        Some(writer.position)
    })();
    let Some(length) = encoded else {
        let mut response = super::super::response(Bytes::from_static(br#"{"code":"RETENTION_BUILD_DIAGNOSTIC_FAILED","retryable":false,"message":"build observation unavailable; recover original key","trace_id":"","details":{}}"#))?;
        *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
        return Ok(response);
    };
    owner.length = length;
    let mut response = super::super::response(Bytes::from_owner(owner))?;
    *response.status_mut() = status;
    Ok(response)
}

#[cfg(test)]
mod tests;
