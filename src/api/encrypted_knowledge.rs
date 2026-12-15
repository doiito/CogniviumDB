//! Closed authenticated HTTP surface for proven encrypted Knowledge operations.

use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::middleware;
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;

use super::authorization::{
    Action, AuthorizedPrincipal, SharedAuthorizer, extract_authorized_request,
};
use super::encrypted_http::{encoded, idempotency_key};
use super::encrypted_observability::{
    EncryptedObservabilityRuntime, encrypted_observability_router_with_runtime,
};
use super::{ApiError, ApiKeys, protocol_version};
use crate::EncryptedDatabase;
use crate::model::{
    ClaimBatchTransitionRequest, ClaimTransitionRequest, ContradictionPageRequest,
    ObservationInput, ObservationStatus, OpenContradictionRequest, PromotionRequest,
    ResolveContradictionRequest, RetrievalRequest,
};

#[derive(Clone)]
struct EncryptedKnowledgeState {
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    runtime: EncryptedObservabilityRuntime,
}

pub fn encrypted_knowledge_router(
    db: Arc<EncryptedDatabase>,
    keys: ApiKeys,
    max_body_bytes: usize,
) -> Router {
    encrypted_knowledge_router_with_authorizer(db, keys.authorizer(), max_body_bytes)
}

pub fn encrypted_knowledge_router_with_authorizer(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
) -> Router {
    encrypted_knowledge_router_with_runtime(
        db,
        authorizer,
        max_body_bytes,
        EncryptedObservabilityRuntime::default(),
    )
}

pub fn encrypted_knowledge_router_with_runtime(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    runtime: EncryptedObservabilityRuntime,
) -> Router {
    let observability = encrypted_observability_router_with_runtime(
        db.clone(),
        authorizer.clone(),
        max_body_bytes,
        runtime.clone(),
    );
    let state = EncryptedKnowledgeState {
        db,
        authorizer,
        runtime,
    };
    let business = Router::new()
        .route("/v1/knowledge/external-observations", post(ingest))
        .route("/v1/knowledge/promotions/{observation_id}", post(promote))
        .route(
            "/v1/knowledge/claims/{claim_id}/transitions",
            post(transition_claim),
        )
        .route(
            "/v1/knowledge/claims/{claim_id}/governance",
            get(claim_governance),
        )
        .route(
            "/v1/knowledge/claims/batch-transitions",
            post(transition_claims_batch),
        )
        .route(
            "/v1/knowledge/contradictions",
            post(open_contradiction).get(contradictions_for_claim),
        )
        .route(
            "/v1/knowledge/contradictions/{relation_id}",
            get(contradiction_relation),
        )
        .route(
            "/v1/knowledge/contradictions/{relation_id}/resolutions",
            post(resolve_contradiction),
        )
        .route("/v1/retrieval/graph-rag", post(graph_rag))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(protocol_version))
        .with_state(state);
    observability.merge(business)
}

macro_rules! encrypted_authorization {
    ($name:ident, $action:expr) => {
        struct $name(AuthorizedPrincipal);

        impl FromRequestParts<EncryptedKnowledgeState> for $name {
            type Rejection = ApiError;

            async fn from_request_parts(
                parts: &mut Parts,
                state: &EncryptedKnowledgeState,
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

encrypted_authorization!(KnowledgeRead, Action::KnowledgeRead);
encrypted_authorization!(KnowledgeWrite, Action::KnowledgeWrite);
encrypted_authorization!(RetrievalExecute, Action::RetrievalExecute);

async fn ingest(
    State(state): State<EncryptedKnowledgeState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(input): Json<ObservationInput>,
) -> Result<Response, ApiError> {
    let response = state
        .db
        .ingest(auth.0.tenant(), idempotency_key(&headers)?, input)?;
    let status = match response.status {
        ObservationStatus::Committed => StatusCode::CREATED,
        ObservationStatus::ReviewRequired => StatusCode::ACCEPTED,
        ObservationStatus::Rejected => StatusCode::UNPROCESSABLE_ENTITY,
        ObservationStatus::Expired => StatusCode::GONE,
    };
    encoded(state.db.as_ref(), status, &response)
}

async fn promote(
    State(state): State<EncryptedKnowledgeState>,
    Path(observation_id): Path<String>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<PromotionRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.promote(
        auth.0.tenant(),
        &observation_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::CREATED, &response)
}

async fn transition_claim(
    State(state): State<EncryptedKnowledgeState>,
    Path(claim_id): Path<String>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<ClaimTransitionRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.transition_claim(
        auth.0.tenant(),
        &claim_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn transition_claims_batch(
    State(state): State<EncryptedKnowledgeState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<ClaimBatchTransitionRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .transition_claims_batch(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn claim_governance(
    State(state): State<EncryptedKnowledgeState>,
    Path(claim_id): Path<String>,
    auth: KnowledgeRead,
) -> Result<Response, ApiError> {
    let response = state.db.claim_governance(auth.0.tenant(), &claim_id)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn open_contradiction(
    State(state): State<EncryptedKnowledgeState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<OpenContradictionRequest>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .open_contradiction(auth.0.tenant(), idempotency_key(&headers)?, &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn resolve_contradiction(
    State(state): State<EncryptedKnowledgeState>,
    Path(relation_id): Path<String>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<ResolveContradictionRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.resolve_contradiction(
        auth.0.tenant(),
        &relation_id,
        idempotency_key(&headers)?,
        &request,
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

#[derive(Debug, Deserialize)]
struct ContradictionQuery {
    claim_id: String,
    snapshot_seq: Option<u64>,
    include_resolved: Option<bool>,
    after: Option<String>,
    max_rows: Option<usize>,
    max_materialized_bytes: Option<usize>,
    deadline_ms: Option<u64>,
}

async fn contradictions_for_claim(
    State(state): State<EncryptedKnowledgeState>,
    auth: KnowledgeRead,
    Query(query): Query<ContradictionQuery>,
) -> Result<Response, ApiError> {
    let response = state.db.contradictions_for_claim(
        auth.0.tenant(),
        &ContradictionPageRequest {
            claim_id: query.claim_id,
            snapshot_seq: query.snapshot_seq,
            include_resolved: query.include_resolved.unwrap_or(false),
            after: query.after,
            max_rows: query.max_rows.unwrap_or(100),
            max_materialized_bytes: query.max_materialized_bytes.unwrap_or(4 * 1024 * 1024),
            deadline_ms: query.deadline_ms.unwrap_or(5_000),
        },
    )?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

#[derive(Debug, Deserialize)]
struct ContradictionLookupQuery {
    snapshot_seq: Option<u64>,
}

async fn contradiction_relation(
    State(state): State<EncryptedKnowledgeState>,
    Path(relation_id): Path<String>,
    auth: KnowledgeRead,
    Query(query): Query<ContradictionLookupQuery>,
) -> Result<Response, ApiError> {
    let response =
        state
            .db
            .contradiction_relation(auth.0.tenant(), &relation_id, query.snapshot_seq)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}

async fn graph_rag(
    State(state): State<EncryptedKnowledgeState>,
    auth: RetrievalExecute,
    Json(request): Json<RetrievalRequest>,
) -> Result<Response, ApiError> {
    let response = state.db.retrieve(auth.0.tenant(), &request)?;
    encoded(state.db.as_ref(), StatusCode::OK, &response)
}
