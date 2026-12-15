//! Closed authenticated HTTP surface for encrypted Memory authority routes.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;

use super::authorization::{
    Action, AuthorizedPrincipal, SharedAuthorizer, extract_authorized_request,
};
use super::encrypted_http::{encoded, idempotency_key};
use super::encrypted_observability::EncryptedObservabilityRuntime;
use super::{ApiError, protocol_version};
use crate::model::{
    DeleteRequest, ExecutionReceiptWriteRequest, MemoryConsolidationRequest,
    MemoryFeedbackAdjudicationRequest, MemoryFeedbackAdjudicationSearchRequest,
    MemoryFeedbackSearchRequest, MemoryFeedbackWriteRequest, MemorySearchRequest,
    MemoryTtlReapRequest, MemoryWriteRequest, ProvenanceWriteRequest,
};
use crate::{EncryptedDatabase, MemoryFeedbackPrincipal};

#[derive(Clone)]
struct EncryptedMemoryState {
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    runtime: EncryptedObservabilityRuntime,
}

pub(super) fn router_with_runtime(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    runtime: EncryptedObservabilityRuntime,
) -> Router {
    let state = EncryptedMemoryState {
        db,
        authorizer,
        runtime,
    };
    Router::new()
        .route("/v1/memories", post(upsert_memory).get(memories))
        .route("/v1/memories/search", post(search_memories))
        .route(
            "/v1/memories/maintenance/reap-expired",
            post(reap_expired_memories),
        )
        .route("/v1/memories/{id}", delete(delete_memory))
        .route("/v1/memory-feedback", post(record_memory_feedback))
        .route(
            "/v1/memory-feedback/reviewed",
            post(record_reviewed_memory_feedback),
        )
        .route("/v1/memory-feedback/search", post(search_memory_feedback))
        .route(
            "/v1/memory-feedback/{id}/adjudications",
            post(adjudicate_memory_feedback),
        )
        .route(
            "/v1/memory-feedback/{id}/adjudication",
            get(get_memory_feedback_adjudication),
        )
        .route(
            "/v1/memory-feedback/{id}/adjudications/search",
            post(search_memory_feedback_adjudications),
        )
        .route("/v1/memory-feedback/{id}", get(get_memory_feedback))
        .route("/v1/memory-consolidations", post(consolidate_memory))
        .route(
            "/v1/memory-consolidations/{id}",
            get(get_memory_consolidation),
        )
        .route("/v1/provenance/refs", post(register_provenance))
        .route("/v1/provenance/refs/{id}", get(get_provenance))
        .route("/v1/execution-receipts", post(record_execution))
        .route("/v1/execution-receipts/{id}", get(get_execution))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(protocol_version))
        .with_state(state)
}

macro_rules! encrypted_authorization {
    ($name:ident, $action:expr) => {
        struct $name(AuthorizedPrincipal);

        impl FromRequestParts<EncryptedMemoryState> for $name {
            type Rejection = ApiError;

            async fn from_request_parts(
                parts: &mut Parts,
                state: &EncryptedMemoryState,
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

encrypted_authorization!(MemoryRead, Action::MemoryRead);
encrypted_authorization!(MemoryWrite, Action::MemoryWrite);
encrypted_authorization!(MemoryManage, Action::MemoryManage);
encrypted_authorization!(ProvenanceRead, Action::ProvenanceRead);
encrypted_authorization!(ProvenanceWrite, Action::ProvenanceWrite);
encrypted_authorization!(ReceiptRead, Action::ReceiptRead);
encrypted_authorization!(ReceiptWrite, Action::ReceiptWrite);

async fn upsert_memory(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<MemoryWriteRequest>,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .upsert_memory(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

#[derive(Debug, Deserialize)]
struct MemoryQuery {
    agent_id: Option<String>,
}

async fn memories(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryRead,
    Query(query): Query<MemoryQuery>,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .memories(auth.0.tenant(), query.agent_id.as_deref())?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn search_memories(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryRead,
    Json(request): Json<MemorySearchRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.search_memories(auth.0.tenant(), &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn reap_expired_memories(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryTtlReapRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .reap_expired_memories(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn delete_memory(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<DeleteRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .delete_memory(auth.0.tenant(), &id, idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn record_memory_feedback(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackWriteRequest>,
) -> Result<Response, ApiError> {
    let principal = MemoryFeedbackPrincipal::authenticated(
        auth.0.subject(),
        auth.0.policy_generation(),
        *auth.0.context_digest(),
    )?;
    let response = state.db.record_memory_feedback(
        auth.0.tenant(),
        idempotency_key(&headers)?,
        &request,
        &principal,
    )?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn record_reviewed_memory_feedback(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackWriteRequest>,
) -> Result<Response, ApiError> {
    let principal = MemoryFeedbackPrincipal::reviewed(
        auth.0.subject(),
        auth.0.policy_generation(),
        *auth.0.context_digest(),
    )?;
    let response = state.db.record_memory_feedback(
        auth.0.tenant(),
        idempotency_key(&headers)?,
        &request,
        &principal,
    )?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn get_memory_feedback(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Response, ApiError> {
    let response = state.db.memory_feedback(auth.0.tenant(), &id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn search_memory_feedback(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryRead,
    Json(request): Json<MemoryFeedbackSearchRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.search_memory_feedback(auth.0.tenant(), &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn adjudicate_memory_feedback(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackAdjudicationRequest>,
) -> Result<Response, ApiError> {
    let principal = MemoryFeedbackPrincipal::reviewed(
        auth.0.subject(),
        auth.0.policy_generation(),
        *auth.0.context_digest(),
    )?;
    let response = state.db.adjudicate_memory_feedback(
        auth.0.tenant(),
        idempotency_key(&headers)?,
        &id,
        &request,
        &principal,
    )?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn get_memory_feedback_adjudication(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .memory_feedback_adjudication(auth.0.tenant(), &id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn search_memory_feedback_adjudications(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryRead,
    Json(request): Json<MemoryFeedbackAdjudicationSearchRequest>,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .search_memory_feedback_adjudications(auth.0.tenant(), &id, &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn consolidate_memory(
    State(state): State<EncryptedMemoryState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryConsolidationRequest>,
) -> Result<Response, ApiError> {
    let principal = MemoryFeedbackPrincipal::reviewed(
        auth.0.subject(),
        auth.0.policy_generation(),
        *auth.0.context_digest(),
    )?;
    let response = state.db.consolidate_memory(
        auth.0.tenant(),
        idempotency_key(&headers)?,
        &request,
        &principal,
    )?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn get_memory_consolidation(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Response, ApiError> {
    let response = state.db.memory_consolidation(auth.0.tenant(), &id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn register_provenance(
    State(state): State<EncryptedMemoryState>,
    auth: ProvenanceWrite,
    headers: HeaderMap,
    Json(request): Json<ProvenanceWriteRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .register_provenance(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn get_provenance(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: ProvenanceRead,
) -> Result<Response, ApiError> {
    let response = state.db.provenance_ref(auth.0.tenant(), &id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn record_execution(
    State(state): State<EncryptedMemoryState>,
    auth: ReceiptWrite,
    headers: HeaderMap,
    Json(request): Json<ExecutionReceiptWriteRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .record_execution(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn get_execution(
    State(state): State<EncryptedMemoryState>,
    Path(id): Path<String>,
    auth: ReceiptRead,
) -> Result<Response, ApiError> {
    let response = state.db.execution_receipt(auth.0.tenant(), &id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}
