//! Fresh bounded advisory observation; never an idempotent write or escaped claim.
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
use cognivium_retention_control_api::RetentionReclamationPlanRequest;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Instant,
};

const CONTRACT: failure::Contract = failure::Contract {
    message: "retention plan did not complete; inspect catalog before a new observation",
    fallback_code: "RETENTION_PLAN_FAILED",
    fallback_body: br#"{"code":"RETENTION_PLAN_DIAGNOSTIC_FAILED","retryable":false,"message":"plan observation unavailable","trace_id":"","details":{}}"#,
};

pub(super) async fn reclamation_plan(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    execute(state, auth, uri, headers, body)
        .await
        .or_else(failure::dispatch_response)
}

async fn execute(
    state: AppState,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    if headers.contains_key("idempotency-key") {
        return Err(Error::InvalidInput("plan does not accept Idempotency-Key".into()).into());
    }
    let (request, input): (RetentionReclamationPlanRequest, _) =
        write::read_body(&state, &headers, body, started).await?;
    request.validate().map_err(super::invalid)?;
    let deadline = write::deadline(started, request.limits.deadline_ms);
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    super::dispatch::run(
        state.db,
        input,
        move |db, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| -> crate::Result<_> {
                let page = db.plan_retention_reclamation(&tenant, &request, &scope, deadline)?;
                db.encode_retention_read(&page, request.maximum_output_bytes, deadline)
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
    Error::Backpressure {
        code: "RETENTION_PLAN_WORKER_FAILED".into(),
        message: "retention planning worker did not complete".into(),
    }
}
