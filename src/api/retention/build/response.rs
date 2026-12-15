//! Build-specific progress stays separate from the shared prepaid envelope.
#[cfg(test)]
use axum::http::StatusCode;
use axum::response::Response;
use cognivium_common::MemoryReservation;
use cognivium_retention_control_api::{RetentionBuildIoProgress, RetentionBuildProgressResponse};
use serde::Serialize;

use crate::{Error, RetentionBuildProgress, api::ApiError, wire_json::FixedSliceWriter};

use super::super::failure as wire_failure;
#[cfg(test)]
use wire_failure::OUTPUT_BYTES;

const CONTRACT: wire_failure::Contract = wire_failure::Contract {
    message: "retention build did not return a receipt; retry the original key and request",
    fallback_code: "RETENTION_BUILD_FAILED",
    fallback_body: br#"{"code":"RETENTION_BUILD_DIAGNOSTIC_FAILED","retryable":false,"message":"build observation unavailable; recover original key","trace_id":"","details":{}}"#,
};

#[derive(Serialize)]
struct Details<'a> {
    retention_build_progress_v1: &'a str,
}

pub(in crate::api) fn failure(
    error: &Error,
    progress: RetentionBuildProgress,
    reservation: MemoryReservation,
) -> Result<Response, ApiError> {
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
    let mut writer = FixedSliceWriter::new(&mut temporary);
    if serde_json::to_writer(&mut writer, &progress).is_err() {
        return wire_failure::fallback(&CONTRACT);
    }
    let length = writer.position;
    let Ok(progress) = std::str::from_utf8(&temporary[..length]) else {
        return wire_failure::fallback(&CONTRACT);
    };
    wire_failure::encode(
        error,
        Details {
            retention_build_progress_v1: progress,
        },
        reservation,
        &CONTRACT,
    )
}

#[cfg(test)]
mod tests;
