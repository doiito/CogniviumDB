//! Explicit CAS; one owned blocking attempt, no automatic retry or compensation.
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
use cognivium_retention_control_api::RetentionSwitchBody;
use serde::Serialize;

use super::{failure, write};
use crate::{
    Error,
    api::{ApiError, AppState, authorization::RetentionManage},
};

pub(super) const CONTRACT: failure::Contract = failure::Contract {
    message: "retention switch did not return a receipt; recover using the original key and request",
    fallback_code: "RETENTION_SWITCH_FAILED",
    fallback_body: br#"{"code":"RETENTION_SWITCH_DIAGNOSTIC_FAILED","retryable":false,"message":"switch observation unavailable; recover original key","trace_id":"","details":{}}"#,
};

#[derive(Serialize)]
struct EmptyDetails {}

pub(super) async fn activate_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    Path(generation): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, generation, headers, body, false).await
}

pub(super) async fn rollback_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    Path(generation): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, generation, headers, body, true).await
}

async fn execute(
    state: AppState,
    auth: RetentionManage,
    uri: Uri,
    generation: u64,
    headers: HeaderMap,
    body: Body,
    rollback: bool,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let (body, input): (RetentionSwitchBody, _) =
        write::read_body(&state, &headers, body, started).await?;
    let request = body.into_request(generation);
    request.validate(rollback).map_err(super::invalid)?;
    let deadline = write::deadline(started, request.limits.deadline_ms);
    let key = key.to_owned();
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    super::dispatch::run(
        state.db,
        input,
        move |db, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| {
                if rollback {
                    db.rollback_retention_generation(&tenant, &key, &request, &scope, deadline)
                } else {
                    db.activate_retention_generation(&tenant, &key, &request, &scope, deadline)
                }
            }));
            match result {
                Ok(Ok(receipt)) => match db.encode_retention_read(&receipt, 2048, deadline) {
                    Ok(bytes) => super::response(bytes),
                    Err(error) => failure::encode(&error, EmptyDetails {}, dispatch, &CONTRACT),
                },
                Ok(Err(error)) => failure::encode(&error, EmptyDetails {}, dispatch, &CONTRACT),
                Err(_) => failure::encode(&worker_error(), EmptyDetails {}, dispatch, &CONTRACT),
            }
        },
        worker_error,
    )
    .await?
}

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_SWITCH_WORKER_FAILED".into(),
        message: "retention switch worker failed; recover using the original key".into(),
    }
}
