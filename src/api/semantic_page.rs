use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::Uri;
use axum::response::Response;
use axum::routing::get;
use cognivium_common::{Deadline, MemoryReservation};
use serde::de::DeserializeOwned;

use super::authorization::{SchemaRead, SemanticRead};
use super::{ApiError, AppState, response_body};
use crate::model::{
    MAX_SEMANTIC_PAGE_QUERY_BYTES, ProjectionRowsPageRequest, SemanticDerivedPageRequest,
};
use crate::{Error, Result};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/v1/semantic/documents/{id}/derived/pages",
            get(derived_pages),
        )
        .route(
            "/v1/projections/{projection_set_id}/rows/pages",
            get(projection_row_pages),
        )
}

async fn derived_pages(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: SemanticRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request::<SemanticDerivedPageRequest>(&uri, |n| state.db.reserve_semantic_page_input(n))?;
    response_body::private_json(state.db.encode_semantic_derived_page_response(
        auth.tenant(),
        &id,
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

async fn projection_row_pages(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (request, deadline, _input) =
        request::<ProjectionRowsPageRequest>(&uri, |n| state.db.reserve_semantic_page_input(n))?;
    response_body::private_json(state.db.encode_projection_rows_page_response(
        auth.tenant(),
        &projection_set_id,
        &auth.scope()?,
        &request,
        deadline,
    )?)
}

pub(super) trait PageRequest {
    fn validate(&self) -> crate::Result<()>;
    fn deadline_ms(&self) -> u64;
}

impl PageRequest for SemanticDerivedPageRequest {
    fn validate(&self) -> crate::Result<()> {
        Self::validate(self)
    }

    fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }
}

impl PageRequest for ProjectionRowsPageRequest {
    fn validate(&self) -> crate::Result<()> {
        Self::validate(self)
    }

    fn deadline_ms(&self) -> u64 {
        self.deadline_ms
    }
}

pub(super) fn request<T: DeserializeOwned + PageRequest>(
    uri: &Uri,
    reserve: impl FnOnce(usize) -> crate::Result<MemoryReservation>,
) -> Result<(T, Deadline, MemoryReservation), ApiError> {
    let started = Instant::now();
    if uri
        .query()
        .is_some_and(|query| query.len() > MAX_SEMANTIC_PAGE_QUERY_BYTES)
    {
        return Err(
            Error::InvalidInput("semantic page query exceeds its byte limit".into()).into(),
        );
    }
    let input = reserve(MAX_SEMANTIC_PAGE_QUERY_BYTES * 2 + 512)?;
    let Query(request) = Query::<T>::try_from_uri(uri)
        .map_err(|_| Error::InvalidInput("semantic page query is invalid".into()))?;
    request.validate()?;
    let deadline = Deadline::after(
        Duration::from_millis(request.deadline_ms()).saturating_sub(started.elapsed()),
    );
    Ok((request, deadline, input))
}
