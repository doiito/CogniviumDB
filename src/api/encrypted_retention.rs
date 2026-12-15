//! Same wire contract with an original live witness and owned blocking worker.
use super::EncryptedDatabaseState;
use crate::api::retention::{build::response::failure, write};
use crate::api::{ApiError, authorization::retention_write::RetentionAuthorization};
use crate::{EncryptedDatabase, Error, QueryIdentityVerifier, RetentionBuildProgress};
use axum::{
    Router,
    body::Body,
    extract::{FromRequestParts, Path, State},
    http::{HeaderMap, Uri, request::Parts},
    response::Response,
    routing::post,
};
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_retention_control_api::{
    MAX_RETENTION_WRITE_TIMEOUT_MILLIS, RetentionBuildRequest, RetentionRegisterRequest,
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use tokio::{sync::oneshot, task::JoinSet};
#[path = "encrypted_retention/switch.rs"]
mod switch;

pub(super) fn routes() -> Router<EncryptedDatabaseState> {
    Router::new()
        .route(
            "/v1/retention/generations",
            post(register_encrypted_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/build",
            post(build_encrypted_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/activate",
            post(switch::activate_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/rollback",
            post(switch::rollback_generation),
        )
}
struct RetentionManageWrite(RetentionAuthorization);
impl FromRequestParts<EncryptedDatabaseState> for RetentionManageWrite {
    type Rejection = ApiError;
    async fn from_request_parts(
        parts: &mut Parts,
        state: &EncryptedDatabaseState,
    ) -> Result<Self, ApiError> {
        RetentionAuthorization::capture(
            parts,
            &state.db,
            &state.authorizer,
            state.runtime.transport.as_ref(),
        )
        .map(Self)
    }
}
async fn register_encrypted_generation(
    State(state): State<EncryptedDatabaseState>,
    auth: RetentionManageWrite,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let (request, input): (RetentionRegisterRequest, _) =
        read_body(&state, &headers, body, &auth.0).await?;
    request
        .validate()
        .map_err(|e| Error::InvalidInput(e.message))?;
    let deadline = auth.0.deadline(request.deadline_ms);
    let key = key.to_owned();
    run(
        state.db,
        input,
        auth.0,
        deadline,
        worker_error,
        move |db, auth, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.register_retention_generation_verified(
                    "system",
                    &key,
                    &request,
                    auth.scope(),
                    deadline,
                    Some(auth),
                )
            }));
            match result {
                Ok(Ok(receipt)) => match db.encode_retention_http(&receipt, 2048, deadline) {
                    Ok(bytes) => crate::api::response_body::private_json(bytes),
                    Err(error) => failure(&error, RetentionBuildProgress::default(), dispatch),
                },
                Ok(Err(error)) => failure(&error, RetentionBuildProgress::default(), dispatch),
                Err(_) => failure(&worker_error(), RetentionBuildProgress::default(), dispatch),
            }
        },
    )
    .await
}
async fn build_encrypted_generation(
    State(state): State<EncryptedDatabaseState>,
    auth: RetentionManageWrite,
    uri: Uri,
    Path(generation): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    write::reject_query(&uri)?;
    let key = write::key(&headers)?;
    let generation = generation
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| Error::InvalidInput("generation must be a nonzero u64".into()))?;
    let (request, input): (RetentionBuildRequest, _) =
        read_body(&state, &headers, body, &auth.0).await?;
    request
        .validate()
        .map_err(|e| Error::InvalidInput(e.message))?;
    let deadline = auth.0.deadline(request.deadline_ms);
    let key = key.to_owned();
    run(
        state.db,
        input,
        auth.0,
        deadline,
        worker_error,
        move |db, auth, dispatch| {
            let result = catch_unwind(AssertUnwindSafe(|| {
                db.build_retention_generation_verified(
                    "system",
                    generation,
                    &key,
                    &request,
                    auth.scope(),
                    deadline,
                    Some(auth),
                )
            }));
            match result {
                Ok(Ok(receipt)) => match db.encode_retention_http(&receipt, 2048, deadline) {
                    Ok(bytes) => crate::api::response_body::private_json(bytes),
                    Err(error) => failure(&error, receipt.progress(), dispatch),
                },
                Ok(Err(error)) => failure(error.error(), error.progress(), dispatch),
                Err(_) => failure(&worker_error(), RetentionBuildProgress::default(), dispatch),
            }
        },
    )
    .await
}
fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_BUILD_WORKER_FAILED".into(),
        message: "retention worker failed; recover original key and request".into(),
    }
}
struct Work<F> {
    db: Arc<EncryptedDatabase>,
    auth: RetentionAuthorization,
    job: Option<F>,
    _input: MemoryReservation,
}

async fn read_body<T: serde::de::DeserializeOwned>(
    state: &EncryptedDatabaseState,
    headers: &HeaderMap,
    body: Body,
    auth: &RetentionAuthorization,
) -> Result<(T, MemoryReservation), ApiError> {
    tokio::time::timeout(
        auth.deadline(MAX_RETENTION_WRITE_TIMEOUT_MILLIS)
            .remaining(),
        write::read_body_with(state.max_body_bytes, headers, body, auth.started(), |n| {
            state.db.reserve_retention_http(n)
        }),
    )
    .await
    .map_err(|_| Error::DeadlineExceeded)?
}

async fn run<F>(
    db: Arc<EncryptedDatabase>,
    input: MemoryReservation,
    auth: RetentionAuthorization,
    deadline: Deadline,
    worker_error: fn() -> Error,
    job: F,
) -> Result<Response, ApiError>
where
    F: FnOnce(
            &EncryptedDatabase,
            &RetentionAuthorization,
            MemoryReservation,
        ) -> Result<Response, ApiError>
        + Send
        + 'static,
{
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let dispatch = db.reserve_retention_http(8192)?;
    let (ready, available) = oneshot::channel();
    let (submit, receive) = oneshot::channel::<Work<F>>();
    let mut workers = JoinSet::new();
    workers.spawn_blocking(move || {
        ready.send(()).map_err(|_| Error::DeadlineExceeded)?;
        let mut work = receive
            .blocking_recv()
            .map_err(|_| Error::DeadlineExceeded)?;
        // Accepted work, identity and fees survive cancellation of the caller.
        work.auth.require_database(&work.db)?;
        work.auth.verify(deadline)?;
        work.job.take().expect("one admitted request")(&work.db, &work.auth, dispatch)
    });
    tokio::time::timeout(deadline.remaining(), available)
        .await
        .map_err(|_| Error::DeadlineExceeded)?
        .map_err(|_| worker_error())?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    submit
        .send(Work {
            db,
            auth,
            job: Some(job),
            _input: input,
        })
        .map_err(|_| worker_error())?;
    workers
        .join_next()
        .await
        .ok_or_else(worker_error)?
        .map_err(|_| worker_error())?
}
