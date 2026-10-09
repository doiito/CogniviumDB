//! Owned bounded work: dropping the HTTP future never drops worker admission.
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Instant,
};

use axum::{
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, Uri},
    response::Response,
};
use cognivium_retention_control_api::RetentionBuildRequest;

use super::write;
use crate::{
    Error, RetentionBuildProgress,
    api::{ApiError, AppState, authorization::RetentionManage},
};

mod response;

const DISPATCH_MEMORY_BYTES: usize = 8192;

pub(super) async fn build_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    Path(generation): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let (request, input): (RetentionBuildRequest, _) =
        write::read_body(&state, &headers, body, started).await?;
    request.validate().map_err(super::invalid)?;
    let deadline = write::deadline(started, request.deadline_ms);
    let dispatch = state.db.reserve_retention_input(DISPATCH_MEMORY_BYTES)?;
    let key = key.to_owned();
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    tokio::task::spawn_blocking(move || {
        let _input = input;
        let result = catch_unwind(AssertUnwindSafe(|| {
            state
                .db
                .build_retention_generation(&tenant, generation, &key, &request, &scope, deadline)
        }));
        match result {
            Ok(Ok(receipt)) => match state.db.encode_retention_read(&receipt, 2048, deadline) {
                Ok(bytes) => super::response(bytes),
                Err(error) => response::failure(&error, receipt.progress(), dispatch),
            },
            Ok(Err(failure)) => response::failure(failure.error(), failure.progress(), dispatch),
            Err(_) => {
                response::failure(&worker_error(), RetentionBuildProgress::default(), dispatch)
            }
        }
    })
    .await
    .map_err(|_| ApiError::from(worker_error()))?
}

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_BUILD_WORKER_FAILED".into(),
        message: "retention build worker failed; recover using the original key".into(),
    }
}
