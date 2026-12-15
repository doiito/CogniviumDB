//! Authorization is extracted before headers/path/body are interpreted.
use std::time::{Duration, Instant};

use axum::body::{Body, to_bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Uri};
use axum::response::Response;
use cognivium_common::{Deadline, MemoryReservation};
use cognivium_retention_control_api::{
    MAX_RETENTION_WRITE_BODY_BYTES, MAX_RETENTION_WRITE_TIMEOUT_MILLIS, RetentionFailRequest,
    RetentionRegisterRequest,
};
use serde::de::DeserializeOwned;

use crate::Error;
use crate::api::authorization::RetentionManage;
use crate::api::{ApiError, AppState};

pub(super) async fn register_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    reject_query(&uri)?;
    let key = key(&headers)?;
    let (request, input): (RetentionRegisterRequest, _) =
        read_body(&state, &headers, body, started).await?;
    request.validate().map_err(super::invalid)?;
    let deadline = deadline(started, request.deadline_ms);
    let key = key.to_owned();
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    super::dispatch::run(
        state.db,
        input,
        move |db, _dispatch| {
            let receipt =
                db.register_retention_generation(&tenant, &key, &request, &scope, deadline)?;
            super::response(db.encode_retention_read(&receipt, 2048, deadline)?)
        },
        worker_error,
    )
    .await?
}

pub(super) async fn fail_generation(
    State(state): State<AppState>,
    auth: RetentionManage,
    uri: Uri,
    Path(generation): Path<u64>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    reject_query(&uri)?;
    let key = key(&headers)?;
    let (request, input): (RetentionFailRequest, _) =
        read_body(&state, &headers, body, started).await?;
    request.validate().map_err(super::invalid)?;
    let deadline = deadline(started, request.deadline_ms);
    let key = key.to_owned();
    let scope = auth.scope()?;
    let tenant = auth.tenant().to_owned();
    super::dispatch::run(
        state.db,
        input,
        move |db, _dispatch| {
            let receipt = db
                .fail_retention_generation(&tenant, generation, &key, &request, &scope, deadline)?;
            super::response(db.encode_retention_read(&receipt, 2048, deadline)?)
        },
        worker_error,
    )
    .await?
}

fn worker_error() -> Error {
    Error::RecoveryRequired {
        code: "RETENTION_WRITE_WORKER_FAILED".into(),
        message: "retention write worker failed; recover using the original key".into(),
    }
}

pub(in crate::api) fn deadline(started: Instant, millis: u64) -> Deadline {
    Deadline::after(Duration::from_millis(millis).saturating_sub(started.elapsed()))
}

pub(in crate::api) fn reject_query(uri: &Uri) -> Result<(), ApiError> {
    if uri.query().is_some() {
        return Err(Error::InvalidInput(
            "retention write query parameters are not accepted".into(),
        )
        .into());
    }
    Ok(())
}

pub(in crate::api) fn key(headers: &HeaderMap) -> Result<&str, ApiError> {
    if headers.get_all("idempotency-key").iter().count() != 1 {
        return Err(Error::InvalidInput("exactly one Idempotency-Key is required".into()).into());
    }
    let key = super::super::idempotency_key(headers)?;
    if key.is_empty()
        || key.len() > 512
        || key.trim() != key
        || key.bytes().any(|b| b.is_ascii_control())
    {
        return Err(Error::InvalidInput("retention Idempotency-Key is invalid".into()).into());
    }
    Ok(key)
}

pub(super) async fn read_body<T: DeserializeOwned>(
    state: &AppState,
    headers: &HeaderMap,
    body: Body,
    started: Instant,
) -> Result<(T, MemoryReservation), ApiError> {
    read_body_with(state.max_body_bytes, headers, body, started, |bytes| {
        state.db.reserve_retention_input(bytes)
    })
    .await
}

pub(in crate::api) async fn read_body_with<T: DeserializeOwned>(
    max_body_bytes: usize,
    headers: &HeaderMap,
    body: Body,
    started: Instant,
    reserve: impl FnOnce(usize) -> crate::Result<MemoryReservation>,
) -> Result<(T, MemoryReservation), ApiError> {
    let json = headers.get_all("content-type").iter().count() == 1
        && headers
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"))
            });
    if !json {
        return Err(Error::InvalidInput("retention writes require application/json".into()).into());
    }
    let maximum = max_body_bytes.min(MAX_RETENTION_WRITE_BODY_BYTES);
    let memory = reserve(maximum * 4 + 4096)?;
    let remaining =
        Duration::from_millis(MAX_RETENTION_WRITE_TIMEOUT_MILLIS).saturating_sub(started.elapsed());
    let bytes = tokio::time::timeout(remaining, to_bytes(body, maximum))
        .await
        .map_err(|_| Error::DeadlineExceeded)?
        .map_err(|_| {
            Error::InvalidInput("retention body exceeds its byte limit or could not be read".into())
        })?;
    let request = serde_json::from_slice(&bytes)
        .map_err(|_| Error::InvalidInput("retention body is invalid".into()))?;
    Ok((request, memory))
}
