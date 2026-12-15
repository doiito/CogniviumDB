use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderValue, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use cognivium_common::{Deadline, MemoryReservation};

use super::authorization::SchemaRead;
use super::{ApiError, AppState};
use crate::model::{MAX_SCHEMA_PAGE_QUERY_BYTES, SchemaPageRequest};
use crate::{Error, Result};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/schema/contexts/pages", get(context_pages))
        .route("/v1/schema/shapes/pages", get(shape_set_pages))
        .route("/v1/schema/ontologies/pages", get(ontology_pages))
        .route("/v1/schema/projections/pages", get(projection_set_pages))
}

async fn context_pages(
    State(state): State<AppState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request(&uri, |bytes| state.db.reserve_schema_page_input(bytes))?;
    response(state.db.encode_context_page_response(
        auth.tenant(),
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

async fn shape_set_pages(
    State(state): State<AppState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request(&uri, |bytes| state.db.reserve_schema_page_input(bytes))?;
    response(state.db.encode_shape_set_page_response(
        auth.tenant(),
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

async fn ontology_pages(
    State(state): State<AppState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request(&uri, |bytes| state.db.reserve_schema_page_input(bytes))?;
    response(state.db.encode_ontology_page_response(
        auth.tenant(),
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

async fn projection_set_pages(
    State(state): State<AppState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request(&uri, |bytes| state.db.reserve_schema_page_input(bytes))?;
    response(state.db.encode_projection_set_page_response(
        auth.tenant(),
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

pub(super) fn request(
    uri: &Uri,
    reserve: impl FnOnce(usize) -> Result<MemoryReservation>,
) -> Result<(SchemaPageRequest, Deadline, MemoryReservation), ApiError> {
    let started = Instant::now();
    if uri
        .query()
        .is_some_and(|query| query.len() > MAX_SCHEMA_PAGE_QUERY_BYTES)
    {
        return Err(Error::InvalidInput("schema page query exceeds its byte limit".into()).into());
    }
    let memory = reserve(MAX_SCHEMA_PAGE_QUERY_BYTES * 2 + 512)?;
    let Query(value) = Query::<SchemaPageRequest>::try_from_uri(uri)
        .map_err(|_| Error::InvalidInput("schema page query is invalid".into()))?;
    value.validate()?;
    let deadline =
        Deadline::after(Duration::from_millis(value.deadline_ms).saturating_sub(started.elapsed()));
    Ok((value, deadline, memory))
}

fn response(bytes: bytes::Bytes) -> Result<Response, ApiError> {
    let length = HeaderValue::from_str(&bytes.len().to_string())
        .map_err(|_| Error::InvalidInput("schema page response length is invalid".into()))?;
    let mut response = Body::from(bytes).into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CONTENT_LENGTH, length);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    Ok(response)
}

#[cfg(test)]
mod tests;
