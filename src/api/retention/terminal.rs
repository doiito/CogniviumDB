//! Exact atomic sets; original-key recovery, never HTTP retry or physical deletion.
use super::{failure, write};
use crate::{
    Error,
    api::{ApiError, AppState, authorization::RetentionManage},
};
use axum::{
    body::Body,
    extract::State,
    http::{HeaderMap, Uri},
    response::Response,
};
use cognivium_retention_control_api::{
    MAX_RETENTION_TERMINAL_HTTP_BYTES, RetentionDiscardFailedRequest, RetentionInspectionLimits,
    RetentionReclaimRequest, RetentionTerminalHttpResponse,
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Instant,
};

const CONTRACT: failure::Contract = failure::Contract {
    message: "retention terminal operation did not return a receipt; recover using the original key and request",
    fallback_code: "RETENTION_TERMINAL_FAILED",
    fallback_body: br#"{"code":"RETENTION_TERMINAL_DIAGNOSTIC_FAILED","retryable":false,"message":"terminal observation unavailable; recover original key","trace_id":"","details":{}}"#,
};

enum Request {
    Reclaim(RetentionReclaimRequest),
    Discard(RetentionDiscardFailedRequest),
}
impl Request {
    fn limits(&self) -> RetentionInspectionLimits {
        match self {
            Self::Reclaim(r) => r.limits,
            Self::Discard(r) => r.limits,
        }
    }
}

pub(super) async fn reclaim(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, headers, body, false)
        .await
        .or_else(failure::dispatch_response)
}

pub(super) async fn discard_failed(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, headers, body, true)
        .await
        .or_else(failure::dispatch_response)
}

async fn execute(
    state: AppState,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
    discard: bool,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let (request, input) = if discard {
        let (request, input): (RetentionDiscardFailedRequest, _) =
            write::read_body(&state, &headers, body, started).await?;
        request.validate().map_err(super::invalid)?;
        (Request::Discard(request), input)
    } else {
        let (request, input): (RetentionReclaimRequest, _) =
            write::read_body(&state, &headers, body, started).await?;
        request.validate().map_err(super::invalid)?;
        (Request::Reclaim(request), input)
    };
    let deadline = write::deadline(started, request.limits().deadline_ms);
    let key = key.to_owned();
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    super::dispatch::run(
        state.db,
        input,
        move |db, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| -> crate::Result<_> {
                let receipt = match &request {
                    Request::Reclaim(request) => {
                        db.reclaim_retention_generations(&tenant, &key, request, &scope, deadline)?
                    }
                    Request::Discard(request) => db.discard_failed_retention_generations(
                        &tenant, &key, request, &scope, deadline,
                    )?,
                };
                let response = RetentionTerminalHttpResponse {
                    receipt: receipt.view(),
                    physical_progress: receipt.progress(),
                };
                db.encode_retention_read(&response, MAX_RETENTION_TERMINAL_HTTP_BYTES, deadline)
            }));
            match result {
                Ok(Ok(bytes)) => super::response(bytes),
                Ok(Err(error)) => {
                    failure::encode(&error, failure::EmptyDetails {}, dispatch, &CONTRACT)
                }
                Err(_) => failure::encode(
                    &worker_error(),
                    failure::EmptyDetails {},
                    dispatch,
                    &CONTRACT,
                ),
            }
        },
        worker_error,
    )
    .await?
}

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_TERMINAL_WORKER_FAILED".into(),
        message: "retention terminal worker failed; recover using the original key".into(),
    }
}
