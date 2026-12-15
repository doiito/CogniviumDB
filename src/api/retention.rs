//! Database-scoped administrative reads. Authorization precedes all parsing.
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{
    HeaderValue, Uri,
    header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE},
};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use cognivium_common::{Deadline, MemoryReservation, ResourceBudget};
use cognivium_retention_control_api::{
    MAX_RETENTION_QUERY_BYTES, RetentionGenerationsRequest, RetentionReadRequest,
};
use serde::de::DeserializeOwned;

use super::authorization::RetentionRead;
use super::{ApiError, AppState};
use crate::Error;

pub(in crate::api) mod build;
pub(super) mod catch_up;
mod dispatch;
pub(in crate::api) mod failure;
mod plan;
mod scrub;
mod switch;
mod terminal;
pub(in crate::api) mod write;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/retention/catch-up", post(catch_up::prepare))
        .route("/v1/retention/catch-up/status", post(catch_up::status))
        .route("/v1/retention/catch-up/advance", post(catch_up::advance))
        .route("/v1/retention/catch-up/refresh", post(catch_up::refresh))
        .route("/v1/retention/catch-up/cancel", post(catch_up::cancel))
        .route("/v1/retention/catch-up/activate", post(catch_up::activate))
        .route("/v1/retention/catch-up/rollback", post(catch_up::rollback))
        .route(
            "/v1/retention/generations",
            get(generations).post(write::register_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/build",
            post(build::build_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/fail",
            post(write::fail_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/activate",
            post(switch::activate_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/rollback",
            post(switch::rollback_generation),
        )
        .route(
            "/v1/retention/generations/{generation}/scrub",
            post(scrub::scrub_generation),
        )
        .route("/v1/retention/generations/{generation}", get(generation))
        .route("/v1/retention/health", get(health))
        .route(
            "/v1/retention/reclamation-plan",
            post(plan::reclamation_plan),
        )
        .route("/v1/retention/reclaim", post(terminal::reclaim))
        .route(
            "/v1/retention/discard-failed",
            post(terminal::discard_failed),
        )
}

async fn generations(
    State(state): State<AppState>,
    auth: RetentionRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let (request, _input_memory): (RetentionGenerationsRequest, _) = parse_query(&state.db, &uri)?;
    request.validate().map_err(invalid)?;
    let deadline = Deadline::after(
        Duration::from_millis(request.deadline_ms).saturating_sub(started.elapsed()),
    );
    let mut work = ResourceBudget::new(request.maximum_examined, 0, deadline);
    let page =
        state
            .db
            .retention_generations(auth.tenant(), &auth.scope()?, &request, &mut work)?;
    let bytes = state
        .db
        .encode_retention_read(&page, request.maximum_output_bytes, deadline)?;
    response(bytes)
}

async fn generation(
    State(state): State<AppState>,
    auth: RetentionRead,
    uri: Uri,
    Path(generation): Path<u64>,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let (request, _input_memory): (RetentionReadRequest, _) = parse_query(&state.db, &uri)?;
    request.validate().map_err(invalid)?;
    let deadline = Deadline::after(
        Duration::from_millis(request.deadline_ms).saturating_sub(started.elapsed()),
    );
    let metadata = state
        .db
        .retention_generation(auth.tenant(), generation, deadline)?;
    response(state.db.encode_retention_read(&metadata, 2048, deadline)?)
}

async fn health(
    State(state): State<AppState>,
    auth: RetentionRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let started = Instant::now();
    let (request, _input_memory): (RetentionReadRequest, _) = parse_query(&state.db, &uri)?;
    request.validate().map_err(invalid)?;
    let deadline = Deadline::after(
        Duration::from_millis(request.deadline_ms).saturating_sub(started.elapsed()),
    );
    let health = state.db.retention_health(auth.tenant(), deadline)?;
    response(state.db.encode_retention_read(&health, 2048, deadline)?)
}

fn parse_query<T: DeserializeOwned>(
    db: &crate::Database,
    uri: &Uri,
) -> Result<(T, MemoryReservation), ApiError> {
    if uri
        .query()
        .is_some_and(|query| query.len() > MAX_RETENTION_QUERY_BYTES)
    {
        return Err(Error::InvalidInput("retention query exceeds its byte limit".into()).into());
    }
    // Admit the bounded URL decode/String allocations before Query serde.
    let memory = db.reserve_retention_input(MAX_RETENTION_QUERY_BYTES * 2 + 512)?;
    let Query(value) = Query::<T>::try_from_uri(uri)
        .map_err(|_| Error::InvalidInput("retention query is invalid".into()))?;
    Ok((value, memory))
}

fn invalid(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("{}: {}", error.code, error.message))
}

fn response(bytes: bytes::Bytes) -> Result<Response, ApiError> {
    let length = HeaderValue::from_str(&bytes.len().to_string())
        .map_err(|_| Error::InvalidInput("response length is invalid".into()))?;
    let mut response = Body::from(bytes).into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_LENGTH, length);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(response)
}

#[cfg(test)]
mod tests;
