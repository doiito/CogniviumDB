//! Assemble the complete authenticated encrypted database router.

#[path = "encrypted_retention.rs"]
mod retention;
#[path = "encrypted_semantic.rs"]
mod semantic;

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;

use super::authorization::{
    Action, AuthorizedPrincipal, SharedAuthorizer, extract_authorized_request,
};
use super::encrypted_http::{encoded, idempotency_key};
use super::encrypted_knowledge::encrypted_knowledge_router_with_runtime;
use super::encrypted_memory::router_with_runtime as encrypted_memory_router_with_runtime;
use super::encrypted_observability::EncryptedObservabilityRuntime;
use super::{ApiError, ApiKeys, protocol_version};
use crate::model::{
    IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest, IndexRollbackRequest,
};
use crate::{EncryptedDatabase, Error};

#[derive(Clone)]
struct EncryptedDatabaseState {
    max_body_bytes: usize,
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    runtime: EncryptedObservabilityRuntime,
}

/// Complete closed HTTP surface for the currently proven encrypted runtime.
///
/// The narrower observability and Knowledge routers remain available with
/// their original route inventories for embedders that require them.
pub fn encrypted_database_router(
    db: Arc<EncryptedDatabase>,
    keys: ApiKeys,
    max_body_bytes: usize,
) -> Router {
    encrypted_database_router_with_authorizer(db, keys.authorizer(), max_body_bytes)
}

pub fn encrypted_database_router_with_authorizer(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
) -> Router {
    encrypted_database_router_with_runtime(
        db,
        authorizer,
        max_body_bytes,
        EncryptedObservabilityRuntime::default(),
    )
}

pub fn encrypted_database_router_with_runtime(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    runtime: EncryptedObservabilityRuntime,
) -> Router {
    let existing = encrypted_knowledge_router_with_runtime(
        db.clone(),
        authorizer.clone(),
        max_body_bytes,
        runtime.clone(),
    );
    let memories = encrypted_memory_router_with_runtime(
        db.clone(),
        authorizer.clone(),
        max_body_bytes,
        runtime.clone(),
    );
    let state = EncryptedDatabaseState {
        max_body_bytes,
        db,
        authorizer,
        runtime,
    };
    let indexes = Router::new()
        .route("/v1/indexes/generations", post(build_generation))
        .route(
            "/v1/indexes/{index_id}/active-generation",
            get(active_generation),
        )
        .route(
            "/v1/indexes/{index_id}/generations/{generation}",
            get(generation),
        )
        .route("/v1/indexes/{index_id}/activate", post(activate_generation))
        .route("/v1/indexes/{index_id}/rollback", post(rollback_generation))
        .route("/v1/indexes/{index_id}/reclaim", post(reclaim_generations))
        .merge(semantic::routes())
        .merge(retention::routes())
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(protocol_version))
        .with_state(state);
    existing.merge(memories).merge(indexes)
}

macro_rules! encrypted_authorization {
    ($name:ident, $action:expr) => {
        struct $name(AuthorizedPrincipal);

        impl FromRequestParts<EncryptedDatabaseState> for $name {
            type Rejection = ApiError;

            async fn from_request_parts(
                parts: &mut Parts,
                state: &EncryptedDatabaseState,
            ) -> Result<Self, Self::Rejection> {
                extract_authorized_request(
                    parts,
                    &state.authorizer,
                    state.runtime.transport.as_ref(),
                    $action,
                    "authorization",
                )
                .map(Self)
            }
        }
    };
}

encrypted_authorization!(SchemaRead, Action::SchemaRead);
encrypted_authorization!(SchemaManage, Action::SchemaManage);
encrypted_authorization!(SemanticRead, Action::SemanticRead);
encrypted_authorization!(SemanticWrite, Action::SemanticWrite);
encrypted_authorization!(IndexRead, Action::IndexRead);
encrypted_authorization!(IndexManage, Action::IndexManage);

async fn build_generation(
    State(state): State<EncryptedDatabaseState>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexBuildRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .build_index_generation(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn active_generation(
    State(state): State<EncryptedDatabaseState>,
    Path(index_id): Path<String>,
    auth: IndexRead,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .active_index_generation(auth.0.tenant(), &index_id)?
        .ok_or(Error::NotFound)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn generation(
    State(state): State<EncryptedDatabaseState>,
    Path((index_id, generation)): Path<(String, u64)>,
    auth: IndexRead,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .index_generation(auth.0.tenant(), &index_id, generation)?
        .ok_or(Error::NotFound)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn activate_generation(
    State(state): State<EncryptedDatabaseState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexActivationRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.activate_index_generation(
        auth.0.tenant(),
        &index_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn rollback_generation(
    State(state): State<EncryptedDatabaseState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexRollbackRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.rollback_index_generation(
        auth.0.tenant(),
        &index_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn reclaim_generations(
    State(state): State<EncryptedDatabaseState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexReclaimRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.reclaim_index_generations(
        auth.0.tenant(),
        &index_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}
