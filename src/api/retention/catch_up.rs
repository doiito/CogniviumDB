//! HTTP-only ownership transport; physical work stays in native control APIs.
mod command;
mod manager;
mod worker;
pub(in crate::api) use manager::SessionManager;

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
use cognivium_common::Deadline;
use cognivium_retention_control_api::{
    RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpSessionId,
    RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest,
};
use std::time::Instant;
use tokio::sync::oneshot;

const CONTRACT: failure::Contract = failure::Contract {
    message: "retention session did not complete; recover dispatched switches with the original key and request",
    fallback_code: "RETENTION_CATCH_UP_FAILED",
    fallback_body: br#"{"code":"RETENTION_CATCH_UP_DIAGNOSTIC_FAILED","retryable":false,"message":"session unavailable; recover original switch key","trace_id":"","details":{}}"#,
};

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_CATCH_UP_WORKER_FAILED".into(),
        message: "retention session worker failed; confirm any switch using its original key"
            .into(),
    }
}

async fn wait(reply: oneshot::Receiver<Result<Response, ApiError>>) -> Result<Response, ApiError> {
    match reply.await {
        Ok(result) => result,
        Err(_) => failure::dispatch_response(worker_error().into()),
    }
}

pub(super) async fn prepare(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    reject_key(&headers)?;
    let (request, input): (RetentionCatchUpRequest, _) =
        write::read_body(&state, &headers, body, started).await?;
    request.validate().map_err(super::invalid)?;
    let deadline = write::deadline(started, request.limits.deadline_ms);
    let dispatch = state
        .db
        .reserve_retention_input(super::dispatch::DISPATCH_MEMORY_BYTES)?;
    let scope = auth.scope()?;
    let (reply, response) = oneshot::channel();
    if let Err(error) = state.retention_sessions.prepare(
        state.db,
        command::Prepare {
            request,
            scope,
            input,
            dispatch,
            reply,
        },
        deadline,
    ) {
        return failure::dispatch_response(error);
    }
    wait(response).await
}

fn reject_key(headers: &HeaderMap) -> Result<(), ApiError> {
    if headers.contains_key("idempotency-key") {
        return Err(Error::InvalidInput(
            "non-durable session actions reject Idempotency-Key".into(),
        )
        .into());
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Action {
    Status,
    Advance,
    Refresh,
    Cancel,
    Activate,
    Rollback,
}

async fn execute(
    state: AppState,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
    action: Action,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    write::reject_query(&uri)?;
    let key = if matches!(action, Action::Activate | Action::Rollback) {
        Some(write::key(&headers)?.to_owned())
    } else {
        reject_key(&headers)?;
        None
    };
    let scope = auth.scope()?;
    let reading = async {
        if matches!(action, Action::Activate | Action::Rollback) {
            let (request, input): (RetentionCatchUpSessionSwitchRequest, _) =
                write::read_body(&state, &headers, body, started).await?;
            if request.expected_active == Some(0)
                || (matches!(action, Action::Rollback) && request.expected_active.is_none())
            {
                return Err(Error::InvalidInput("invalid retention session CAS".into()).into());
            }
            Ok::<_, ApiError>((request.session, request.expected_active, input))
        } else {
            let (request, input): (RetentionCatchUpSessionRequest, _) =
                write::read_body(&state, &headers, body, started).await?;
            Ok::<_, ApiError>((request.session, None, input))
        }
    };
    let (id, expected, input) =
        if let Some(deadline) = state.retention_sessions.body_deadline(scope.fingerprint()) {
            tokio::time::timeout(deadline.remaining(), reading)
                .await
                .map_err(|_| Error::DeadlineExceeded)??
        } else {
            reading.await?
        };
    let dispatch = state
        .db
        .reserve_retention_input(super::dispatch::DISPATCH_MEMORY_BYTES)?;
    if matches!(action, Action::Cancel) {
        let control = state.retention_sessions.cancel(id, scope.fingerprint())?;
        let deadline = control.deadline;
        tokio::time::timeout(deadline.remaining(), control.wait_done())
            .await
            .map_err(|_| Error::DeadlineExceeded)?;
        drop(control);
        drop(input);
        drop(dispatch);
        return super::response(state.db.encode_retention_read(
            &RetentionCatchUpCancelled { released: true },
            2048,
            deadline,
        )?);
    }
    let operation = match action {
        Action::Status => command::Operation::Status,
        Action::Advance => command::Operation::Advance,
        Action::Refresh => command::Operation::Refresh,
        Action::Activate => command::Operation::Activate {
            key: key.expect("validated switch key"),
            expected,
        },
        Action::Rollback => command::Operation::Rollback {
            key: key.expect("validated switch key"),
            expected: expected.expect("validated rollback CAS"),
        },
        Action::Cancel => unreachable!(),
    };
    match state
        .retention_sessions
        .submit(id, scope, operation, input, dispatch)
    {
        Ok(reply) => wait(reply).await,
        Err(error) => failure::dispatch_response(error),
    }
}

macro_rules! route {
    ($name:ident, $action:ident) => {
        pub(super) async fn $name(
            State(state): State<AppState>,
            auth: RetentionManage,
            uri: Uri,
            headers: HeaderMap,
            body: Body,
        ) -> Result<Response, ApiError> {
            execute(state, auth, uri, headers, body, Action::$action).await
        }
    };
}
route!(status, Status);
route!(advance, Advance);
route!(refresh, Refresh);
route!(cancel, Cancel);
route!(activate, Activate);
route!(rollback, Rollback);
