//! Every request is a fresh read-only inspection, never an idempotent write.
use super::{failure, write};
use crate::{
    Error,
    api::{ApiError, AppState, authorization::RetentionManage},
};
use axum::{
    body::{Body, HttpBody},
    extract::{Path, State},
    http::{
        HeaderMap, HeaderValue, Uri,
        header::{CACHE_CONTROL, CONTENT_LENGTH},
    },
    response::{IntoResponse, Response},
};
use cognivium_retention_control_api::RetentionScrubRequest;
use serde::Serialize;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Instant,
};

pub(super) const CONTRACT: failure::Contract = failure::Contract {
    message: "retention scrub did not complete; inspect target state before a new attempt",
    fallback_code: "RETENTION_SCRUB_FAILED",
    fallback_body: br#"{"code":"RETENTION_SCRUB_DIAGNOSTIC_FAILED","retryable":false,"message":"scrub observation unavailable","trace_id":"","details":{}}"#,
};

#[derive(Serialize)]
struct EmptyDetails {}

pub(super) async fn scrub_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    Path(generation): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    if headers.contains_key("idempotency-key") {
        return Err(Error::InvalidInput("scrub does not accept Idempotency-Key".into()).into());
    }
    if generation == 0 {
        return Err(Error::InvalidInput("generation must be nonzero".into()).into());
    }
    let (request, input): (RetentionScrubRequest, _) =
        write::read_body(&state, &headers, body, started).await?;
    request.limits.validate().map_err(super::invalid)?;
    let deadline = write::deadline(started, request.limits.deadline_ms);
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    match super::dispatch::run(
        state.db,
        input,
        move |db, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| {
                let receipt =
                    db.scrub_retention_generation(&tenant, generation, &request, &scope, deadline)?;
                super::response(db.encode_retention_read(&receipt, 2048, deadline)?)
                    .map_err(|_| Error::InvalidInput("scrub response length is invalid".into()))
            }));
            match result {
                Ok(Ok(response)) => Ok(response),
                Ok(Err(error)) => failure::encode(&error, EmptyDetails {}, dispatch, &CONTRACT),
                Err(_) => failure::encode(&worker_error(), EmptyDetails {}, dispatch, &CONTRACT),
            }
        },
        worker_error,
    )
    .await
    {
        Ok(result) => result,
        // Only finite dispatch admission/Join errors reach here. Preserve the
        // original common classification; there is no physical observation.
        Err(error) => {
            let mut response = error.into_response();
            let length =
                response.body().size_hint().exact().ok_or_else(|| {
                    Error::InvalidInput("dispatch error size is unavailable".into())
                })?;
            let length = HeaderValue::from_str(&length.to_string())
                .map_err(|_| Error::InvalidInput("dispatch error size is invalid".into()))?;
            response
                .headers_mut()
                .insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response.headers_mut().insert(CONTENT_LENGTH, length);
            Ok(response)
        }
    }
}

fn worker_error() -> Error {
    Error::Backpressure {
        code: "RETENTION_SCRUB_WORKER_FAILED".into(),
        message: "retention scrub worker did not complete".into(),
    }
}
