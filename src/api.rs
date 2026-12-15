use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
#[cfg(test)]
use axum::http::header::WWW_AUTHENTICATE;
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

use cognivium_transport_tls::{ReloadableTls, TransportMetricSnapshot};

use crate::engine::{Database, now_millis};
use crate::error::Error;
use crate::model::*;

mod authorization;
mod authorized_point_body;
mod database_bound_authorizer;
mod encrypted_http;
mod encrypted_index;
mod encrypted_knowledge;
mod encrypted_memory;
mod encrypted_observability;
mod error_response;
mod grpc_query;
mod hook_trust;
mod observation_point;
mod query_audit_read;
mod query_body;
mod query_page_body;
mod query_route;
mod resource_point;
mod response_body;
pub use error_response::ApiError;
use error_response::ErrorEnvelope;
mod hot_router;
mod memory_feedback;
mod reloadable_authorizer;
mod replication;
mod retention;
mod runtime_security;
mod schema_page;
mod semantic_page;
mod signed_tokens;
pub use runtime_security::RouterRuntimeSecurity;
mod static_keys;

pub use authorization::{
    APPROVAL_AUTHORIZATION_HEADER, Action, AuthenticatedResourceWrite, AuthorizationDenial,
    AuthorizationMetrics, AuthorizationObservation, AuthorizationProvider, AuthorizedPrincipal,
    DataQueryTransport, DenialReason, PURPOSE_HEADER, RequestSecurityContext, SharedAuthorizer,
    WORKSPACE_HEADER, authorize_data_query, authorize_data_query_with_transport,
};
use authorization::{
    AuditRead, DeletionGovern, EventAck, EventRead, IndexManage, IndexRead, KnowledgeManage,
    KnowledgeRead, KnowledgeWrite, MemoryManage, MemoryRead, MemoryWrite, MetricsRead,
    ProvenanceRead, ProvenanceWrite, QueryExecute, QueryPageExecute, ReceiptRead, ReceiptWrite,
    ResourceManage, ResourceRead, ResourceWrite, RetrievalExecute, SchemaManage, SchemaRead,
    SecurityPolicyManage, SemanticRead, SemanticWrite,
};
pub use database_bound_authorizer::DatabaseBoundAuthorizer;
pub use encrypted_index::{
    encrypted_database_router, encrypted_database_router_with_authorizer,
    encrypted_database_router_with_runtime,
};
pub use encrypted_knowledge::{
    encrypted_knowledge_router, encrypted_knowledge_router_with_authorizer,
    encrypted_knowledge_router_with_runtime,
};
pub use encrypted_observability::{
    EncryptedObservabilityRuntime, encrypted_observability_router,
    encrypted_observability_router_with_authorizer, encrypted_observability_router_with_runtime,
};
pub use hot_router::HotRouter;
pub use reloadable_authorizer::ReloadableAuthorizer;
pub use signed_tokens::{SignedTokenMetricSink, SignedTokenOptions, SignedTokenProvider};
pub use static_keys::ApiKeys;

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";
const MAX_QUERY_FAILURE_DETAIL_BYTES: usize = 32 * 1024;
const QUERY_FAILURE_DETAIL_KEY: &str = "query_receipt_v1";

#[derive(Debug, Clone)]
pub(crate) struct AppState {
    retention_sessions: retention::catch_up::SessionManager,
    pub(crate) db: Arc<Database>,
    pub(crate) authorizer: SharedAuthorizer,
    pub(crate) transport: Option<Arc<ReloadableTls>>,
    readiness: Option<Arc<AtomicBool>>,
    object_security: Option<Arc<crate::ObjectSecurityAnchorControl>>,
    pub(crate) max_body_bytes: usize,
}

pub fn router(db: Arc<Database>, keys: ApiKeys, max_body_bytes: usize) -> Router {
    router_with_authorizer(db, keys.authorizer(), max_body_bytes)
}

pub fn router_with_authorizer(
    db: Arc<Database>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
) -> Router {
    router_with_optional_security(db, authorizer, max_body_bytes, None, None)
}

pub fn router_with_readiness(
    db: Arc<Database>,
    keys: ApiKeys,
    max_body_bytes: usize,
    readiness: Arc<AtomicBool>,
) -> Router {
    router_with_authorizer_and_readiness(db, keys.authorizer(), max_body_bytes, readiness)
}

pub fn router_with_authorizer_and_readiness(
    db: Arc<Database>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    readiness: Arc<AtomicBool>,
) -> Router {
    router_with_optional_security(db, authorizer, max_body_bytes, Some(readiness), None)
}

pub fn router_with_authorizer_readiness_and_transport(
    db: Arc<Database>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    readiness: Arc<AtomicBool>,
    transport: Arc<ReloadableTls>,
) -> Router {
    router_with_optional_security(
        db,
        authorizer,
        max_body_bytes,
        Some(readiness),
        Some(transport),
    )
}

fn router_with_optional_security(
    db: Arc<Database>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    readiness: Option<Arc<AtomicBool>>,
    transport: Option<Arc<ReloadableTls>>,
) -> Router {
    router_with_runtime_security(
        db,
        authorizer,
        max_body_bytes,
        RouterRuntimeSecurity {
            readiness,
            transport,
            object_security: None,
        },
    )
}

pub fn router_with_runtime_security(
    db: Arc<Database>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    security: RouterRuntimeSecurity,
) -> Router {
    let state = AppState {
        retention_sessions: Default::default(),
        db,
        authorizer,
        transport: security.transport,
        readiness: security.readiness,
        object_security: security.object_security,
        max_body_bytes,
    };
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/health/security", get(runtime_security::security_ready))
        .route("/metrics", get(metrics))
        .route("/v1/knowledge/external-observations", post(ingest))
        .merge(observation_point::routes())
        .route(
            "/v1/knowledge/observations/maintenance/reap-expired",
            post(reap_expired_observations),
        )
        .route("/v1/knowledge/promotions/{observation_id}", post(promote))
        .route(
            "/v1/knowledge/claims/{claim_id}/transitions",
            post(transition_claim),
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
        .route("/v1/schema/contexts", post(register_context).get(contexts))
        .route(
            "/v1/schema/shapes",
            post(register_shape_set).get(shape_sets),
        )
        .route(
            "/v1/schema/shapes/{shape_set_id}/activate",
            post(activate_shape_set),
        )
        .route(
            "/v1/schema/ontologies",
            post(register_ontology).get(ontologies),
        )
        .route(
            "/v1/schema/ontologies/{ontology_id}/activate",
            post(activate_ontology),
        )
        .route(
            "/v1/schema/projections",
            post(register_projection_set).get(projection_sets),
        )
        .route(
            "/v1/schema/projections/{projection_set_id}/build",
            post(build_projection_set),
        )
        .route(
            "/v1/schema/projections/{projection_set_id}/activate",
            post(activate_projection_set),
        )
        .route("/v1/semantic/process", post(process_semantic_document))
        .route("/v1/semantic/documents", post(upsert_semantic_document))
        .route("/v1/semantic/documents/{id}", get(semantic_document))
        .route(
            "/v1/semantic/documents/{id}/export",
            get(export_semantic_document),
        )
        .route("/v1/semantic/documents/{id}/derived", get(semantic_derived))
        .route(
            "/v1/projections/{projection_set_id}/rows",
            get(projection_rows),
        )
        .route("/v1/knowledge/claims/current", get(current_claims))
        .route("/v1/knowledge/verify-answer", post(verify_answer))
        .route("/v1/resources", post(upsert_resource))
        .route("/v1/resources/search", post(search_resources))
        .route(
            "/v1/resources/maintenance/reap-retained",
            post(reap_retained_artifacts),
        )
        .route("/v1/resources/deletions/{id}", get(get_deletion_record))
        .route(
            "/v1/resources/deletions/{id}/hold/establish",
            post(establish_deletion_hold),
        )
        .route(
            "/v1/resources/deletions/{id}/hold/release",
            post(release_deletion_hold),
        )
        .route(
            "/v1/resources/{id}",
            get(resource_point::get_resource).delete(delete_resource),
        )
        .route("/v1/memories", post(upsert_memory).get(memories))
        .route("/v1/memories/search", post(search_memories))
        .route(
            "/v1/memories/maintenance/reap-expired",
            post(reap_expired_memories),
        )
        .route("/v1/memories/{id}", delete(delete_memory))
        .route(
            "/v1/memory-feedback",
            post(memory_feedback::record_memory_feedback),
        )
        .route(
            "/v1/memory-feedback/reviewed",
            post(memory_feedback::record_reviewed_memory_feedback),
        )
        .route(
            "/v1/memory-feedback/search",
            post(memory_feedback::search_memory_feedback),
        )
        .route(
            "/v1/memory-feedback/{id}/adjudications",
            post(memory_feedback::adjudicate_memory_feedback),
        )
        .route(
            "/v1/memory-feedback/{id}/adjudication",
            get(memory_feedback::get_memory_feedback_adjudication),
        )
        .route(
            "/v1/memory-feedback/{id}/adjudications/search",
            post(memory_feedback::search_memory_feedback_adjudications),
        )
        .route(
            "/v1/memory-feedback/{id}",
            get(memory_feedback::get_memory_feedback),
        )
        .route(
            "/v1/memory-consolidations",
            post(memory_feedback::consolidate_memory),
        )
        .route(
            "/v1/memory-consolidations/{id}",
            get(memory_feedback::get_memory_consolidation),
        )
        .route("/v1/provenance/refs", post(register_provenance))
        .route("/v1/provenance/refs/{id}", get(get_provenance))
        .route("/v1/execution-receipts", post(record_execution))
        .route("/v1/execution-receipts/{id}", get(get_execution))
        .route("/v1/events/outbox", get(outbox))
        .route("/v1/events/outbox/ack", post(ack_outbox))
        .route(
            "/v1/security/hook-trust/rotate",
            post(hook_trust::rotate).layer(DefaultBodyLimit::max(
                crate::security_wire::MAXIMUM_HOOK_TRUST_BYTES,
            )),
        )
        .route("/v1/query", post(query_route::query_language))
        .route("/v1/query/pages", post(query_route::query_language_page))
        .route(
            "/cognivium.query.v1.QueryService/StreamPages",
            post(grpc_query::stream_pages),
        )
        .route("/v1/graph/analytics", post(graph_analytics))
        .route("/v1/indexes/generations", post(build_index_generation))
        .route("/v1/indexes/health", get(index_health))
        .route("/v1/indexes/maintenance/run", post(run_index_maintenance))
        .route("/v1/indexes/{index_id}/generations", get(index_generations))
        .route(
            "/v1/indexes/{index_id}/activate",
            post(activate_index_generation),
        )
        .route(
            "/v1/indexes/{index_id}/rollback",
            post(rollback_index_generation),
        )
        .route(
            "/v1/indexes/{index_id}/reclaim",
            post(reclaim_index_generations),
        )
        .route("/v1/audit", get(audit))
        .route("/v1/audit/query-pages", get(query_audit_read::history))
        .route("/v1/retrieval/graph-rag", post(graph_rag))
        .merge(schema_page::routes())
        .merge(semantic_page::routes())
        .merge(replication::routes())
        .merge(retention::routes())
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(protocol_version))
        .with_state(state)
}

async fn protocol_version(request: Request, next: Next) -> Response {
    let requested = request.headers().get(PROTOCOL_VERSION_HEADER);
    let mut response = if requested.is_none_or(|value| value == PROTOCOL_VERSION) {
        next.run(request).await
    } else if request.uri().path() == "/cognivium.query.v1.QueryService/StreamPages" {
        grpc_query::reject(grpc_query::Code::Unimplemented)
    } else {
        let trace_id = Uuid::now_v7().to_string();
        (
            StatusCode::BAD_REQUEST,
            Json(ErrorEnvelope {
                code: "UNSUPPORTED_PROTOCOL_VERSION".to_owned(),
                retryable: false,
                message: "unsupported CogniviumDB protocol version".to_owned(),
                trace_id,
                details: HashMap::from([(
                    "supported_version".to_owned(),
                    PROTOCOL_VERSION.to_owned(),
                )]),
            }),
        )
            .into_response()
    };
    response.headers_mut().insert(
        PROTOCOL_VERSION_HEADER,
        HeaderValue::from_static(PROTOCOL_VERSION),
    );
    response
}

async fn live() -> Json<Health> {
    Json(Health {
        status: "ok",
        commit_seq: None,
    })
}
async fn ready(State(state): State<AppState>) -> Response {
    let metrics = state.db.metrics();
    let generation_ready = state
        .readiness
        .as_ref()
        .is_none_or(|ready| ready.load(Ordering::Acquire));
    match metrics {
        Ok(metrics)
            if state.db.is_ready()
                && generation_ready
                && state.authorizer.is_available()
                && state.object_security.as_ref().is_none_or(|control| {
                    control
                        .check_all_data_tenants(
                            &state.db,
                            cognivium_common::Deadline::after(std::time::Duration::from_millis(
                                100,
                            )),
                        )
                        .is_ok()
                })
                && state
                    .transport
                    .as_ref()
                    .is_none_or(|transport| transport.is_available()) =>
        {
            (
                StatusCode::OK,
                Json(Health {
                    status: "ready",
                    commit_seq: Some(metrics.commit_seq),
                }),
            )
                .into_response()
        }
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(Health {
                status: "not_ready",
                commit_seq: None,
            }),
        )
            .into_response(),
    }
}

async fn metrics(
    State(state): State<AppState>,
    auth: MetricsRead,
) -> Result<Json<MetricsResponse>, ApiError> {
    let _tenant = auth.tenant();
    Ok(Json(MetricsResponse {
        database: state.db.metrics()?,
        authorization: state.authorizer.metrics(),
        transport: state.transport.as_ref().map(|value| value.metrics()),
    }))
}

async fn ingest(
    State(state): State<AppState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(input): Json<ObservationInput>,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    let response = state.db.ingest(tenant, key, input)?;
    let status = match response.status {
        ObservationStatus::Committed => StatusCode::CREATED,
        ObservationStatus::ReviewRequired => StatusCode::ACCEPTED,
        ObservationStatus::Rejected => StatusCode::UNPROCESSABLE_ENTITY,
        ObservationStatus::Expired => StatusCode::GONE,
    };
    Ok((status, Json(response)).into_response())
}

async fn graph_rag(
    State(state): State<AppState>,
    auth: RetrievalExecute,
    Json(request): Json<RetrievalRequest>,
) -> Result<Json<EvidenceBundle>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.retrieve(tenant, &request)?))
}

async fn promote(
    State(state): State<AppState>,
    axum::extract::Path(observation_id): axum::extract::Path<String>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<PromotionRequest>,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.promote(tenant, &observation_id, key, &request)?),
    )
        .into_response())
}

async fn reap_expired_observations(
    State(state): State<AppState>,
    auth: KnowledgeManage,
    Json(request): Json<ObservationQuarantineReapRequest>,
) -> Result<Json<ObservationQuarantineReapResponse>, ApiError> {
    Ok(Json(
        state
            .db
            .reap_expired_observations(auth.tenant(), &request)?,
    ))
}

async fn transition_claim(
    State(state): State<AppState>,
    axum::extract::Path(claim_id): axum::extract::Path<String>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<ClaimTransitionRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    Ok(Json(
        state
            .db
            .transition_claim(tenant, &claim_id, key, &request)?,
    ))
}

async fn transition_claims_batch(
    State(state): State<AppState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<ClaimBatchTransitionRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    Ok(Json(
        state.db.transition_claims_batch(tenant, key, &request)?,
    ))
}

async fn open_contradiction(
    State(state): State<AppState>,
    auth: KnowledgeWrite,
    headers: HeaderMap,
    Json(request): Json<OpenContradictionRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.open_contradiction(tenant, key, &request)?))
}

async fn resolve_contradiction(
    State(state): State<AppState>,
    auth: KnowledgeWrite,
    Path(relation_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ResolveContradictionRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.resolve_contradiction(
        tenant,
        &relation_id,
        key,
        &request,
    )?))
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
    State(state): State<AppState>,
    auth: KnowledgeRead,
    Query(query): Query<ContradictionQuery>,
) -> Result<Json<ContradictionPage>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.contradictions_for_claim(
        tenant,
        &ContradictionPageRequest {
            claim_id: query.claim_id,
            snapshot_seq: query.snapshot_seq,
            include_resolved: query.include_resolved.unwrap_or(false),
            after: query.after,
            max_rows: query.max_rows.unwrap_or(100),
            max_materialized_bytes: query.max_materialized_bytes.unwrap_or(4 * 1024 * 1024),
            deadline_ms: query.deadline_ms.unwrap_or(5_000),
        },
    )?))
}

#[derive(Debug, Deserialize)]
struct ContradictionLookupQuery {
    snapshot_seq: Option<u64>,
}

async fn contradiction_relation(
    State(state): State<AppState>,
    auth: KnowledgeRead,
    Path(relation_id): Path<String>,
    Query(query): Query<ContradictionLookupQuery>,
) -> Result<Json<ContradictionRelation>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.contradiction_relation(
        tenant,
        &relation_id,
        query.snapshot_seq,
    )?))
}

async fn register_context(
    State(state): State<AppState>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ContextRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_context(tenant, key, &request)?),
    ))
}

async fn contexts(State(state): State<AppState>, auth: SchemaRead) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    schema_list_response(state.db.encode_contexts_response(tenant)?)
}

async fn process_semantic_document(
    State(state): State<AppState>,
    auth: SemanticWrite,
    Json(request): Json<SemanticProcessRequest>,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    response_body::private_json(
        state
            .db
            .encode_semantic_process_response(tenant, &request)?,
    )
}

async fn register_shape_set(
    State(state): State<AppState>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ShapeSetRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_shape_set(tenant, key, &request)?),
    ))
}

async fn activate_shape_set(
    State(state): State<AppState>,
    Path(shape_set_id): Path<String>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ShapeSetActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_shape_set(
        tenant,
        &shape_set_id,
        key,
        &request,
    )?))
}

async fn shape_sets(State(state): State<AppState>, auth: SchemaRead) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    schema_list_response(state.db.encode_shape_sets_response(tenant)?)
}

async fn register_ontology(
    State(state): State<AppState>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<OntologyRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_ontology(tenant, key, &request)?),
    ))
}

async fn activate_ontology(
    State(state): State<AppState>,
    Path(ontology_id): Path<String>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<OntologyActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_ontology(
        tenant,
        &ontology_id,
        key,
        &request,
    )?))
}

async fn ontologies(State(state): State<AppState>, auth: SchemaRead) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    schema_list_response(state.db.encode_ontologies_response(tenant)?)
}

async fn register_projection_set(
    State(state): State<AppState>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_projection_set(tenant, key, &request)?),
    ))
}

async fn projection_sets(
    State(state): State<AppState>,
    auth: SchemaRead,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    schema_list_response(state.db.encode_projection_sets_response(tenant)?)
}

fn schema_list_response(bytes: bytes::Bytes) -> Result<Response, ApiError> {
    let length =
        HeaderValue::from_str(&bytes.len().to_string()).map_err(|error| Error::Corruption {
            offset: 0,
            reason: format!("schema list wire content length is invalid: {error}"),
        })?;
    let mut response = Response::new(Body::from(bytes));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response.headers_mut().insert(CONTENT_LENGTH, length);
    Ok(response)
}

async fn build_projection_set(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetBuildRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.build_projection_set(
        tenant,
        &projection_set_id,
        key,
        &request,
    )?))
}

async fn activate_projection_set(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    auth: SchemaManage,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_projection_set(
        tenant,
        &projection_set_id,
        key,
        &request,
    )?))
}

async fn upsert_semantic_document(
    State(state): State<AppState>,
    auth: SemanticWrite,
    headers: HeaderMap,
    Json(request): Json<SemanticDocumentWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.upsert_semantic_document(tenant, key, &request)?),
    ))
}

async fn semantic_document(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: SemanticRead,
    Query(query): Query<ResourceQuery>,
) -> Result<Json<SemanticDocumentRecord>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.semantic_document(
        tenant,
        &id,
        query.snapshot_seq,
    )?))
}

async fn export_semantic_document(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: SemanticRead,
    Query(request): Query<SemanticExportRequest>,
) -> Result<Response, ApiError> {
    let export = state
        .db
        .export_semantic_document(auth.tenant(), &id, &request)?;
    semantic_export_response(export)
}

fn semantic_export_response<T: Into<Body>>(
    export: SemanticDocumentExport<T>,
) -> Result<Response, ApiError> {
    let content_type =
        HeaderValue::from_str(&export.media_type).map_err(|error| Error::Corruption {
            offset: 0,
            reason: format!("semantic export media type is invalid: {error}"),
        })?;
    let content_length =
        HeaderValue::from_str(&export.content_bytes.to_string()).map_err(|error| {
            Error::Corruption {
                offset: 0,
                reason: format!("semantic export content length is invalid: {error}"),
            }
        })?;
    let export_profile = semantic_export_header(&export.profile)?;
    let dataset_digest = semantic_export_header(&export.dataset_digest)?;
    let content_digest = semantic_export_header(&export.content_digest)?;
    let context_hash = semantic_export_header(&export.context_hash)?;
    let document_version = semantic_export_header(&export.semantic_document_version.to_string())?;
    let snapshot_seq = semantic_export_header(&export.snapshot_seq.to_string())?;
    let context_generation = semantic_export_header(&export.context_generation.to_string())?;
    let mut response = Response::new(export.content.into());
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, content_type);
    headers.insert(CONTENT_LENGTH, content_length);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    headers.insert("x-cognivium-export-profile", export_profile);
    headers.insert("x-cognivium-dataset-digest", dataset_digest);
    headers.insert("x-cognivium-content-digest", content_digest);
    headers.insert("x-cognivium-context-hash", context_hash);
    headers.insert("x-cognivium-document-version", document_version);
    headers.insert("x-cognivium-snapshot-seq", snapshot_seq);
    headers.insert("x-cognivium-context-generation", context_generation);
    Ok(response)
}

fn semantic_export_header(value: &str) -> Result<HeaderValue, ApiError> {
    HeaderValue::from_str(value)
        .map_err(|error| Error::Corruption {
            offset: 0,
            reason: format!("semantic export proof header is invalid: {error}"),
        })
        .map_err(ApiError::from)
}

async fn semantic_derived(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: SemanticRead,
    Query(query): Query<ResourceQuery>,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    response_body::private_json(state.db.encode_semantic_derived_response(
        tenant,
        &id,
        query.snapshot_seq,
    )?)
}

#[derive(Debug, Deserialize)]
struct ProjectionRowsQuery {
    generation: Option<u64>,
}

async fn projection_rows(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    auth: SchemaRead,
    Query(query): Query<ProjectionRowsQuery>,
) -> Result<Response, ApiError> {
    let tenant = auth.tenant();
    response_body::private_json(state.db.encode_projection_rows_response(
        tenant,
        &projection_set_id,
        query.generation,
    )?)
}

#[derive(Debug, Deserialize)]
struct ClaimsQuery {
    valid_time: Option<TimestampMillis>,
    snapshot_seq: Option<u64>,
    limit: Option<usize>,
}
async fn current_claims(
    State(state): State<AppState>,
    auth: KnowledgeRead,
    Query(query): Query<ClaimsQuery>,
) -> Result<Json<Vec<Claim>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.current_claims(
        tenant,
        query.valid_time.unwrap_or_else(now_millis),
        query.snapshot_seq,
        query.limit.unwrap_or(100),
    )?))
}

async fn verify_answer(
    State(state): State<AppState>,
    auth: KnowledgeRead,
    Json(request): Json<VerifyAnswerRequest>,
) -> Result<Json<Vec<VerifyAnswerItem>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.verify_answer(tenant, &request)?))
}

fn idempotency_key(headers: &HeaderMap) -> Result<&str, ApiError> {
    let mut values = headers.get_all("idempotency-key").iter();
    let value = values.next();
    if value.is_none() || values.next().is_some() {
        return Err(ApiError::new(Error::InvalidInput(
            "exactly one Idempotency-Key header is required".into(),
        )));
    }
    value.and_then(|value| value.to_str().ok()).ok_or_else(|| {
        ApiError::new(Error::InvalidInput(
            "exactly one valid Idempotency-Key header is required".into(),
        ))
    })
}

async fn upsert_resource(
    State(state): State<AppState>,
    auth: ResourceWrite,
    headers: HeaderMap,
    Json(request): Json<ResourceWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(auth.upsert(&state.db, key, &request)?),
    ))
}

async fn search_resources(
    State(state): State<AppState>,
    auth: ResourceRead,
    Json(request): Json<ResourceSearchRequest>,
) -> Result<Json<Vec<ResourceObject>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.search_resources(tenant, &request)?))
}

#[derive(Debug, Deserialize)]
struct ResourceQuery {
    snapshot_seq: Option<u64>,
}

async fn delete_resource(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: ResourceWrite,
    headers: HeaderMap,
    Json(request): Json<DeleteRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let key = idempotency_key(&headers)?;
    Ok(Json(auth.delete(&state.db, &id, key, &request)?))
}

async fn reap_retained_artifacts(
    State(state): State<AppState>,
    auth: ResourceManage,
    Json(request): Json<ArtifactRetentionReapRequest>,
) -> Result<Json<ArtifactRetentionReapResponse>, ApiError> {
    Ok(Json(
        state.db.reap_retained_artifacts(auth.tenant(), &request)?,
    ))
}

async fn get_deletion_record(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: ResourceManage,
) -> Result<Json<DeletionRecord>, ApiError> {
    Ok(Json(state.db.deletion_record(auth.tenant(), &id)?))
}

async fn establish_deletion_hold(
    State(state): State<AppState>,
    Path(id): Path<String>,
    authorization: DeletionGovern,
    Json(request): Json<crate::DeletionHoldRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let approval = authorization.approval();
    Ok(Json(state.db.establish_deletion_hold_approved(
        authorization.tenant(),
        &id,
        &request,
        &approval,
    )?))
}

async fn release_deletion_hold(
    State(state): State<AppState>,
    Path(id): Path<String>,
    authorization: DeletionGovern,
    Json(request): Json<crate::DeletionHoldReleaseRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let approval = authorization.approval();
    Ok(Json(state.db.release_deletion_hold_approved(
        authorization.tenant(),
        &id,
        &request,
        &approval,
    )?))
}

async fn upsert_memory(
    State(state): State<AppState>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<MemoryWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.upsert_memory(tenant, key, &request)?),
    ))
}

#[derive(Debug, Deserialize)]
struct MemoryQuery {
    agent_id: Option<String>,
}

async fn memories(
    State(state): State<AppState>,
    auth: MemoryRead,
    Query(query): Query<MemoryQuery>,
) -> Result<Json<Vec<MemoryRecord>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.memories(tenant, query.agent_id.as_deref())?))
}

async fn search_memories(
    State(state): State<AppState>,
    auth: MemoryRead,
    Json(request): Json<MemorySearchRequest>,
) -> Result<Json<MemorySearchResponse>, ApiError> {
    Ok(Json(state.db.search_memories(auth.tenant(), &request)?))
}

async fn reap_expired_memories(
    State(state): State<AppState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryTtlReapRequest>,
) -> Result<Json<MemoryTtlReapResponse>, ApiError> {
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.reap_expired_memories(
        auth.tenant(),
        key,
        &request,
    )?))
}

async fn delete_memory(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<DeleteRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.delete_memory(tenant, &id, key, &request)?))
}

async fn register_provenance(
    State(state): State<AppState>,
    auth: ProvenanceWrite,
    headers: HeaderMap,
    Json(request): Json<ProvenanceWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_provenance(tenant, key, &request)?),
    ))
}

async fn get_provenance(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: ProvenanceRead,
) -> Result<Json<ExternalProvenanceRef>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.provenance_ref(tenant, &id)?))
}

async fn record_execution(
    State(state): State<AppState>,
    auth: ReceiptWrite,
    headers: HeaderMap,
    Json(request): Json<ExecutionReceiptWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.record_execution(tenant, key, &request)?),
    ))
}

async fn get_execution(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: ReceiptRead,
) -> Result<Json<ExecutionReceipt>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.execution_receipt(tenant, &id)?))
}

#[derive(Debug, Deserialize)]
struct CursorQuery {
    after_seq: Option<u64>,
    limit: Option<usize>,
    consumer: Option<String>,
}
async fn outbox(
    State(state): State<AppState>,
    auth: EventRead,
    Query(query): Query<CursorQuery>,
) -> Result<Json<Vec<OutboxEvent>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(if let Some(consumer) = query.consumer {
        state.db.outbox_for_consumer(
            tenant,
            &consumer,
            query.after_seq,
            query.limit.unwrap_or(100),
        )?
    } else {
        state.db.outbox(
            tenant,
            query.after_seq.unwrap_or(0),
            query.limit.unwrap_or(100),
        )?
    }))
}

async fn ack_outbox(
    State(state): State<AppState>,
    auth: EventAck,
    headers: HeaderMap,
    Json(request): Json<OutboxAckRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.ack_outbox(tenant, key, &request)?))
}

async fn graph_analytics(
    State(state): State<AppState>,
    auth: KnowledgeRead,
    Json(request): Json<GraphAnalyticsReadRequest>,
) -> Result<Json<cognivium_graph_analytics_api::GraphAnalyticsResponse>, ApiError> {
    Ok(Json(state.db.graph_analytics(auth.tenant(), &request)?))
}

async fn build_index_generation(
    State(state): State<AppState>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexBuildRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.build_index_generation(tenant, key, &request)?),
    ))
}

async fn index_generations(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    auth: IndexRead,
) -> Result<Json<Vec<GenerationRecord>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.index_generations(tenant, &index_id)?))
}

async fn index_health(
    State(state): State<AppState>,
    auth: IndexRead,
) -> Result<Json<Vec<IndexHealthRecord>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.index_health(tenant)?))
}

async fn run_index_maintenance(
    State(state): State<AppState>,
    auth: IndexManage,
) -> Result<Json<IndexMaintenanceResponse>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.run_index_maintenance(tenant)?))
}

async fn activate_index_generation(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexActivationRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_index_generation(
        tenant, &index_id, key, &request,
    )?))
}

async fn rollback_index_generation(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexRollbackRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.rollback_index_generation(
        tenant, &index_id, key, &request,
    )?))
}

async fn reclaim_index_generations(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    auth: IndexManage,
    headers: HeaderMap,
    Json(request): Json<IndexReclaimRequest>,
) -> Result<Json<IndexReclaimResponse>, ApiError> {
    let tenant = auth.tenant();
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.reclaim_index_generations(
        tenant, &index_id, key, &request,
    )?))
}
async fn audit(
    State(state): State<AppState>,
    auth: AuditRead,
    Query(query): Query<CursorQuery>,
) -> Result<Json<Vec<AuditEvent>>, ApiError> {
    let tenant = auth.tenant();
    Ok(Json(state.db.audit(
        tenant,
        query.after_seq.unwrap_or(0),
        query.limit.unwrap_or(100),
    )?))
}

#[derive(Debug, Serialize)]
struct MetricsResponse {
    #[serde(flatten)]
    database: crate::engine::MetricsSnapshot,
    authorization: AuthorizationMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    transport: Option<TransportMetricSnapshot>,
}

#[derive(Debug, Serialize)]
struct Health {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_seq: Option<u64>,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::engine::DatabaseConfig;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    mod authorization_reload_tests;
    mod index_idempotency_tests;
    mod resource_write_identity_tests;
    mod retrieval_budget_tests;
    mod schema_list_wire_tests;
    mod semantic_derived_tests;
    mod semantic_process_tests;
    mod transport_tests;
    mod ttl_authorization_tests;

    const EXPLAIN_QUERY: &str =
        r#"{"cypher":"EXPLAIN MATCH (c:Claim) RETURN c.id LIMIT 1","valid_time":1}"#;

    fn query_http_request() -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/v1/query")
            .header("content-type", "application/json")
            .header("authorization", "Bearer query-key")
            .body(Body::from(EXPLAIN_QUERY))
            .unwrap()
    }

    fn query_app(db: Arc<Database>) -> Router {
        router(
            db,
            ApiKeys::parse("query-key=tenant-a|roles=reader|allow=query.execute").unwrap(),
            1024 * 1024,
        )
    }

    fn episodic_memory(id: &str, text: &str, event_time: i64) -> MemoryWriteRequest {
        MemoryWriteRequest {
            id: Some(id.into()),
            kind: MemoryKind::Episodic,
            agent_id: "agent-http".into(),
            content: serde_json::json!({"result": id}),
            text: text.into(),
            source_digest: Some("sha256:12345678".into()),
            provenance_ids: Vec::new(),
            event_time: Some(event_time),
            expires_at: None,
            expected_version: None,
        }
    }

    #[tokio::test]
    async fn external_generation_readiness_fences_health_without_disabling_routes() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let readiness = Arc::new(AtomicBool::new(false));
        let app = router_with_readiness(
            db,
            ApiKeys::parse("ready-key=tenant-a").unwrap(),
            1024,
            readiness.clone(),
        );
        let ready = || {
            Request::builder()
                .uri("/health/ready")
                .body(Body::empty())
                .unwrap()
        };
        assert_eq!(
            app.clone().oneshot(ready()).await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        readiness.store(true, Ordering::Release);
        assert_eq!(app.oneshot(ready()).await.unwrap().status(), StatusCode::OK);
    }

    fn graph_observation(source: &str, destination: &str) -> ObservationInput {
        ObservationInput {
            subject: source.into(),
            predicate: "related".into(),
            object: TypedValue::Resource(destination.into()),
            valid_from: 0,
            valid_to: None,
            confidence: 0.99,
            evidence: EvidenceInput {
                artifact_id: None,
                artifact_uri: "urn:http:graph-analytics".into(),
                content_hash: "sha256:http-graph-analytics".into(),
                locator: "row:1".into(),
                trust: 0.99,
            },
            text: format!("{source} related {destination}"),
            embedding: Vec::new(),
            context_hash: None,
            attributes: BTreeMap::new(),
        }
    }

    #[tokio::test]
    async fn query_wire_body_is_exact_and_owns_memory_until_last_bytes_drop() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let query: QueryRequest = serde_json::from_str(EXPLAIN_QUERY).unwrap();
        let expected = serde_json::to_vec(&db.query("tenant-a", &query).unwrap()).unwrap();
        assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
        let app = query_app(db.clone());
        let response = app.oneshot(query_http_request()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(CONTENT_TYPE).unwrap(),
            "application/json"
        );
        assert_eq!(
            response.headers().get(PROTOCOL_VERSION_HEADER).unwrap(),
            PROTOCOL_VERSION
        );
        let declared_length: usize = response
            .headers()
            .get(CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let active = db.metrics().unwrap();
        assert!(active.query_wire_memory.used > 0);
        assert_eq!(active.query_result_memory.used, 0);
        assert_eq!(active.query_wire_encoded_responses_total, 1);

        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(bytes.len(), declared_length);
        assert_eq!(bytes.as_ref(), expected);
        let decoded: QueryResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded.snapshot_seq, 0);
        assert_eq!(
            db.metrics().unwrap().query_wire_memory.used,
            active.query_wire_memory.used
        );
        drop(bytes);
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, 0);
    }

    #[tokio::test]
    async fn query_failure_receipt_is_bounded_redacted_and_shared_by_page_start() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        for number in 0..3 {
            db.upsert_resource(
                "tenant-a",
                &format!("query-failure-http-{number}"),
                &ResourceWriteRequest {
                    id: Some(format!("query-failure-http-{number}")),
                    payload: ResourcePayload::Resource {
                        iri: format!("urn:query-failure-http:{number}"),
                        types: vec!["query-failure-http".into()],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        }
        let snapshot = db.metrics().unwrap().commit_seq;
        db.upsert_resource(
            "tenant-b",
            "query-failure-http-later",
            &ResourceWriteRequest {
                id: Some("query-failure-http-later".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:query-failure-http:later".into(),
                    types: vec!["query-failure-http".into()],
                    scope: "test".into(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
        let mut query = query_request_for_http(&format!(
            "EXPLAIN ANALYZE MATCH (r:Resource) AS OF SYSTEM TIME {snapshot} RETURN r.id LIMIT 3"
        ));
        query.max_scan_rows = 1;
        query.deadline_ms = 10_000;
        let app = query_app(db.clone());

        let request = |body: Vec<u8>, authorized: bool, paged: bool| {
            Request::builder()
                .method("POST")
                .uri(if paged {
                    "/v1/query/pages"
                } else {
                    "/v1/query"
                })
                .header("content-type", "application/json")
                .header(
                    "authorization",
                    if authorized {
                        "Bearer query-key"
                    } else {
                        "Bearer invalid-key"
                    },
                )
                .body(Body::from(body))
                .unwrap()
        };

        let direct = app
            .clone()
            .oneshot(request(serde_json::to_vec(&query).unwrap(), true, false))
            .await
            .unwrap();
        assert_eq!(direct.status(), StatusCode::BAD_REQUEST);
        let direct = to_bytes(direct.into_body(), 1024 * 1024).await.unwrap();
        let envelope: serde_json::Value = serde_json::from_slice(&direct).unwrap();
        assert_eq!(envelope["code"], "INVALID_REQUEST");
        let encoded = envelope["details"][QUERY_FAILURE_DETAIL_KEY]
            .as_str()
            .expect("execution receipt detail");
        assert!(encoded.len() <= MAX_QUERY_FAILURE_DETAIL_BYTES);
        assert!(!encoded.contains("tenant-a"));
        assert!(!encoded.contains("MATCH"));
        let receipt: QueryFailureReceipt = serde_json::from_str(encoded).unwrap();
        assert_eq!(receipt.version, crate::QUERY_FAILURE_RECEIPT_VERSION);
        assert_eq!(receipt.stage, QueryFailureStage::RowProcessing);
        assert_eq!(receipt.scanned_rows, Some(2));

        let page_body = serde_json::to_vec(&QueryPageRequest {
            query: Some(query.clone()),
            continuation: None,
            page_rows: Some(1),
            execution: None,
        })
        .unwrap();
        let page = app
            .clone()
            .oneshot(request(page_body.clone(), true, true))
            .await
            .unwrap();
        assert_eq!(page.status(), StatusCode::BAD_REQUEST);
        let page = to_bytes(page.into_body(), 1024 * 1024).await.unwrap();
        let page: serde_json::Value = serde_json::from_slice(&page).unwrap();
        assert!(page["details"][QUERY_FAILURE_DETAIL_KEY].is_string());
        assert_eq!(db.metrics().unwrap().query_page_active_sessions, 0);
        assert_eq!(db.metrics().unwrap().query_page_active_tokens, 0);

        let unauthorized = app.oneshot(request(page_body, false, true)).await.unwrap();
        assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
        let unauthorized = to_bytes(unauthorized.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let unauthorized: serde_json::Value = serde_json::from_slice(&unauthorized).unwrap();
        assert_eq!(unauthorized["details"], serde_json::json!({}));
    }

    #[tokio::test]
    async fn query_wire_rejection_releases_engine_result_and_is_retryable() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(dir.path());
        config.resources.query_wire_memory_hard_bytes = 1;
        let db = Arc::new(Database::open(config).unwrap());
        let response = query_app(db.clone())
            .oneshot(query_http_request())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
        assert_eq!(error["retryable"], true);
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.query_result_memory.used, 0);
        assert_eq!(metrics.query_wire_memory.used, 0);
        assert_eq!(metrics.query_wire_memory_rejections, 1);
        assert_eq!(metrics.query_wire_encoded_responses_total, 0);
    }

    #[tokio::test]
    async fn query_page_http_contract_preserves_order_and_exact_content_length() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        for number in 0..3 {
            db.upsert_resource(
                "tenant-a",
                &format!("query-page-http-{number}"),
                &ResourceWriteRequest {
                    id: Some(format!("query-page-http-{number}")),
                    payload: ResourcePayload::Resource {
                        iri: format!("urn:query-page-http:{number}"),
                        types: vec!["query-page-http".into()],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        }
        let query = query_request_for_http("MATCH (r:Resource) RETURN r.id LIMIT 3");
        let expected = db.query("tenant-a", &query).unwrap().rows;
        let app = query_app(db.clone());
        let first_request = serde_json::to_vec(&QueryPageRequest {
            query: Some(query),
            continuation: None,
            page_rows: Some(1),
            execution: None,
        })
        .unwrap();
        let first = app
            .clone()
            .oneshot(query_page_http_request(first_request))
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let declared: usize = first
            .headers()
            .get(CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let bytes = to_bytes(first.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(bytes.len(), declared);
        let first: QueryPageResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(first.rows, expected[..1]);
        assert!(!first.complete);
        assert_eq!(first.receipt.row_offset, 0);
        assert_eq!(first.receipt.next_row_offset, 1);
        let second_request = serde_json::to_vec(&QueryPageRequest {
            query: None,
            continuation: first.continuation,
            page_rows: None,
            execution: None,
        })
        .unwrap();
        drop(bytes);
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, 0);
        let second = app
            .oneshot(query_page_http_request(second_request))
            .await
            .unwrap();
        assert_eq!(second.status(), StatusCode::OK);
        let bytes = to_bytes(second.into_body(), 1024 * 1024).await.unwrap();
        let second: QueryPageResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(second.rows, expected[1..2]);
        assert_eq!(second.receipt.ordinal, 1);
        assert!(db.metrics().unwrap().query_page_active_sessions > 0);
    }

    #[tokio::test]
    async fn query_page_http_streams_fixed_snapshot_with_explicit_receipt_shape() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        for number in 0..3 {
            db.upsert_resource(
                "tenant-a",
                &format!("query-page-http-stream-{number}"),
                &ResourceWriteRequest {
                    id: Some(format!("query-page-http-stream-{number}")),
                    payload: ResourcePayload::Resource {
                        iri: format!("urn:query-page-http-stream:{number}"),
                        types: vec!["query-page-http-stream".into()],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        }
        let body = serde_json::to_vec(&QueryPageRequest {
            query: Some(query_request_for_http(
                "MATCH (r:Resource) RETURN r.id LIMIT 3",
            )),
            continuation: None,
            page_rows: Some(1),
            execution: Some(QueryPageExecution::Streaming),
        })
        .unwrap();
        let response = query_app(db.clone())
            .oneshot(query_page_http_request(body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let wire: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(wire["receipt"]["execution"], "streaming");
        assert_eq!(wire["receipt"]["source_complete"], false);
        assert!(wire["receipt"]["total_rows"].is_null());
        assert_eq!(wire["receipt"]["ordered_identity_candidates"], 1);
        assert_eq!(wire["receipt"]["authority_point_reads"], 1);
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.query_page_streaming_sessions_total, 1);
        assert_eq!(metrics.query_page_streaming_pages_total, 1);
        assert_eq!(
            metrics.ordered_identity_provider_id,
            "builtin.ordered.persistent-avl"
        );
        assert_eq!(metrics.ordered_identity_provider_version, 1);
        assert_eq!(metrics.ordered_identity_watermark, 3);
        assert_eq!(metrics.ordered_identity_entries, 3);
        assert!(metrics.ordered_identity_memory.used > 0);
    }

    #[tokio::test]
    async fn query_page_wire_rejection_rolls_back_new_session_and_memory() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(dir.path());
        config.resources.query_wire_memory_hard_bytes = 1;
        config.query_pages.maximum_sessions = 1;
        let db = Arc::new(Database::open(config).unwrap());
        for number in 0..2 {
            db.upsert_resource(
                "tenant-a",
                &format!("query-page-wire-failure-{number}"),
                &ResourceWriteRequest {
                    id: Some(format!("query-page-wire-failure-{number}")),
                    payload: ResourcePayload::Resource {
                        iri: format!("urn:query-page-wire-failure:{number}"),
                        types: vec!["query-page-wire-failure".into()],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        }
        let request = serde_json::to_vec(&QueryPageRequest {
            query: Some(query_request_for_http(
                "MATCH (r:Resource) RETURN r.id LIMIT 2",
            )),
            continuation: None,
            page_rows: Some(1),
            execution: None,
        })
        .unwrap();
        let response = query_app(db.clone())
            .oneshot(query_page_http_request(request))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.query_page_active_sessions, 0);
        assert_eq!(metrics.query_page_active_tokens, 0);
        assert_eq!(metrics.query_result_memory.used, 0);
        assert_eq!(metrics.query_wire_memory.used, 0);
    }

    fn query_request_for_http(cypher: &str) -> QueryRequest {
        QueryRequest {
            cypher: cypher.into(),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: 100,
            max_scan_rows: 1_000,
            max_join_build_rows: 1_000,
            max_path_frontier: 1_000,
            max_expanded_edges: 1_000,
            max_sort_rows: 1_000,
            deadline_ms: 1_000,
            consistency: "strict".into(),
        }
    }

    fn query_page_http_request(body: Vec<u8>) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/v1/query/pages")
            .header("content-type", "application/json")
            .header("authorization", "Bearer query-key")
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    async fn concurrent_query_bodies_share_limit_and_retry_after_owner_drop() {
        let calibration_dir = tempfile::tempdir().unwrap();
        let calibration =
            Arc::new(Database::open(DatabaseConfig::new(calibration_dir.path())).unwrap());
        let calibration_response = query_app(calibration.clone())
            .oneshot(query_http_request())
            .await
            .unwrap();
        assert_eq!(calibration_response.status(), StatusCode::OK);
        let exact_admission = calibration.metrics().unwrap().query_wire_memory.peak;
        drop(calibration_response);
        assert_eq!(calibration.metrics().unwrap().query_wire_memory.used, 0);

        let dir = tempfile::tempdir().unwrap();
        let mut config = DatabaseConfig::new(dir.path());
        config.resources.query_wire_memory_hard_bytes = exact_admission;
        let db = Arc::new(Database::open(config).unwrap());
        let app = query_app(db.clone());
        let first = app.clone().oneshot(query_http_request()).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let retained = db.metrics().unwrap().query_wire_memory.used;
        assert!(retained > 0);

        let rejected = app.clone().oneshot(query_http_request()).await.unwrap();
        assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
        let rejected_body = to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&rejected_body).unwrap();
        assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, retained);
        assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);

        drop(first);
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, 0);
        let retry = app.oneshot(query_http_request()).await.unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn authentication_and_ingest_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db.clone(),
            ApiKeys::parse("test-key=tenant-a").unwrap(),
            1024 * 1024,
        );
        let request = Request::builder().method("POST").uri("/v1/knowledge/external-observations")
            .header("content-type", "application/json").header("authorization", "Bearer test-key").header("idempotency-key", "k1")
            .body(Body::from(r#"{"subject":"e:a","predicate":"p","object":{"type":"string","value":"v"},"confidence":0.9,"evidence":{"artifact_uri":"urn:a","content_hash":"sha256:a","locator":"line:1","trust":0.9}}"#)).unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        assert_eq!(
            response.headers().get(PROTOCOL_VERSION_HEADER).unwrap(),
            PROTOCOL_VERSION
        );
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(std::str::from_utf8(&body).unwrap().contains("commitSeq"));
    }

    #[tokio::test]
    async fn read_only_replica_keeps_reads_ready_and_rejects_http_writes() {
        let dir = tempfile::tempdir().unwrap();
        let primary = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        primary
            .ingest("tenant-a", "seed", graph_observation("e:a", "e:b"))
            .unwrap();
        drop(primary);

        let mut config = DatabaseConfig::new(dir.path());
        config.access_mode = crate::engine::DatabaseAccessMode::ReadOnlyReplica;
        let db = Arc::new(Database::open(config).unwrap());
        let app = router(
            db.clone(),
            ApiKeys::parse("test-key=tenant-a").unwrap(),
            1024 * 1024,
        );

        let ready = Request::builder()
            .uri("/health/ready")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(ready).await.unwrap().status(),
            StatusCode::OK
        );

        let write = Request::builder()
            .method("POST")
            .uri("/v1/knowledge/external-observations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-key")
            .header("idempotency-key", "must-not-commit")
            .body(Body::from(
                r#"{"subject":"e:a","predicate":"p","object":{"type":"string","value":"v"},"confidence":0.9,"evidence":{"artifact_uri":"urn:a","content_hash":"sha256:a","locator":"line:1","trust":0.9}}"#,
            ))
            .unwrap();
        let response = app.oneshot(write).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "READ_ONLY_REPLICA");
        assert_eq!(error["retryable"], false);
        assert_eq!(db.metrics().unwrap().commit_seq, 1);
    }

    #[tokio::test]
    async fn graph_analytics_build_activate_and_read_work_over_http() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        for (key, source, destination) in [
            ("http-graph-a-b", "entity:a", "entity:b"),
            ("http-graph-b-c", "entity:b", "entity:c"),
            ("http-graph-c-a", "entity:c", "entity:a"),
        ] {
            db.ingest("tenant-a", key, graph_observation(source, destination))
                .unwrap();
        }
        let app = router(
            db.clone(),
            ApiKeys::parse(
                "admin-key=system|roles=operator|allow=index.manage+index.read,reader-key=tenant-a|roles=reader|allow=knowledge.read",
            )
            .unwrap(),
            1024 * 1024,
        );
        let build = Request::builder()
            .method("POST")
            .uri("/v1/indexes/generations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer admin-key")
            .header("idempotency-key", "http-build-analytics")
            .body(Body::from(
                r#"{"index_id":"claim-graph-analytics","provider":"builtin.graph.analytics.paged","config":{"analytics":{"max_vertices":100,"max_edges":100,"max_result_rows":100},"external":{"run_memory_bytes":4194304,"fan_in":2,"maximum_runs":128,"maximum_scratch_bytes":268435456,"maximum_final_bytes":134217728}}}"#,
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(build).await.unwrap().status(),
            StatusCode::CREATED
        );
        let activate = Request::builder()
            .method("POST")
            .uri("/v1/indexes/claim-graph-analytics/activate")
            .header("content-type", "application/json")
            .header("authorization", "Bearer admin-key")
            .header("idempotency-key", "http-activate-analytics")
            .body(Body::from(r#"{"generation":2}"#))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(activate).await.unwrap().status(),
            StatusCode::OK
        );
        let query = Request::builder()
            .method("POST")
            .uri("/v1/graph/analytics")
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(
                r#"{"job_id":"pagerank","limit":2,"expected_source_snapshot":3}"#,
            ))
            .unwrap();
        let response = app.clone().oneshot(query).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["result_generation"], 2);
        assert_eq!(value["metadata"]["source_snapshot"], 3);
        assert_eq!(value["rows"].as_array().unwrap().len(), 2);
        assert_eq!(value["next_offset"], 2);

        db.ingest(
            "tenant-a",
            "http-graph-c-d",
            graph_observation("entity:c", "entity:d"),
        )
        .unwrap();
        let stale_query = Request::builder()
            .method("POST")
            .uri("/v1/graph/analytics")
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(r#"{"job_id":"pagerank","limit":2}"#))
            .unwrap();
        let stale = app.oneshot(stale_query).await.unwrap();
        assert_eq!(stale.status(), StatusCode::CONFLICT);
        let stale_body = to_bytes(stale.into_body(), 1024 * 1024).await.unwrap();
        let stale_value: serde_json::Value = serde_json::from_slice(&stale_body).unwrap();
        assert_eq!(stale_value["code"], "GRAPH_ANALYTICS_STALE");
    }

    #[tokio::test]
    async fn artifact_bound_evidence_is_validated_and_persisted_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db.clone(),
            ApiKeys::parse("test-key=tenant-a").unwrap(),
            1024 * 1024,
        );
        let create = Request::builder()
            .method("POST")
            .uri("/v1/resources")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-key")
            .header("idempotency-key", "artifact-create")
            .body(Body::from(
                r#"{"id":"artifact-http","payload":{"kind":"artifact","uri":"urn:http:artifact","content_digest":"sha256:http-artifact","mime_type":"text/plain"},"attributes":{}}"#,
            ))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(create).await.unwrap().status(),
            StatusCode::CREATED
        );

        let ingest = Request::builder()
            .method("POST")
            .uri("/v1/knowledge/external-observations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer test-key")
            .header("idempotency-key", "bound-ingest")
            .body(Body::from(
                r#"{"subject":"e:a","predicate":"p","object":{"type":"string","value":"v"},"confidence":0.9,"evidence":{"artifact_id":"artifact-http","artifact_uri":"urn:http:artifact","content_hash":"sha256:http-artifact","locator":"line:1","trust":0.9}}"#,
            ))
            .unwrap();
        assert_eq!(
            app.oneshot(ingest).await.unwrap().status(),
            StatusCode::CREATED
        );
        let result = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 2 RETURN e.artifact_id, e.artifact_version, e.artifact_system_from LIMIT 1".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 1,
                    max_scan_rows: 10,
                    max_join_build_rows: 10,
                    max_path_frontier: 10,
                    max_expanded_edges: 10,
                    max_sort_rows: 10,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(result.rows[0]["e.artifact_id"], "artifact-http");
        assert_eq!(result.rows[0]["e.artifact_version"], 1);
        assert_eq!(result.rows[0]["e.artifact_system_from"], 1);
    }

    #[tokio::test]
    async fn protocol_version_is_negotiated_before_auth_and_present_on_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
            ApiKeys::parse("test-key=tenant-a").unwrap(),
            1024 * 1024,
        );
        let unsupported = Request::builder()
            .uri("/metrics")
            .header(PROTOCOL_VERSION_HEADER, "2")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(unsupported).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            response.headers().get(PROTOCOL_VERSION_HEADER).unwrap(),
            PROTOCOL_VERSION
        );
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "UNSUPPORTED_PROTOCOL_VERSION");
        assert_eq!(error["retryable"], false);
        assert_eq!(error["details"]["supported_version"], PROTOCOL_VERSION);

        let missing = Request::builder()
            .uri("/does-not-exist")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(missing).await.unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers().get(PROTOCOL_VERSION_HEADER).unwrap(),
            PROTOCOL_VERSION
        );
    }

    #[tokio::test]
    async fn authorization_precedes_body_extraction_and_returns_safe_headers() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
            ApiKeys::parse("reader-key=tenant-a|subject=reader|roles=reader").unwrap(),
            16,
        );
        let request = Request::builder()
            .method("POST")
            .uri("/v1/knowledge/external-observations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(
                "this body is invalid and exceeds the configured limit",
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(response.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        assert!(response.headers().get(WWW_AUTHENTICATE).is_none());
        let body = to_bytes(response.into_body(), 1_024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "FORBIDDEN");
    }

    #[tokio::test]
    async fn memory_search_is_versioned_and_reader_authorized_over_http() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        db.upsert_memory(
            "tenant-a",
            "memory-http",
            &episodic_memory("memory-http", "completed inspection", 123),
        )
        .unwrap();
        let app = router(
            db,
            ApiKeys::parse("reader-key=tenant-a|roles=reader").unwrap(),
            4_096,
        );
        let request = Request::builder()
            .method("POST")
            .uri("/v1/memories/search")
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(
                r#"{"agent_id":"agent-http","text":"inspection","event_from":123,"event_to":124,"trace":true}"#,
            ))
            .unwrap();
        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4_096).await.unwrap();
        let response: MemorySearchResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!(response.records.len(), 1);
        assert_eq!(response.records[0].id, "memory-http");
        let trace = response.trace.unwrap();
        assert_eq!(trace.access_operator, "memory_index_intersection");
        assert_eq!(trace.intersection_candidates, Some(1));
        assert_eq!(trace.authority_examined, 1);
    }

    #[tokio::test]
    async fn memory_feedback_authority_and_subject_come_from_the_authenticated_route() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        db.upsert_memory(
            "tenant-a",
            "feedback-http-memory",
            &episodic_memory("memory-feedback-http", "completed inspection", 123),
        )
        .unwrap();
        db.upsert_memory(
            "tenant-a",
            "feedback-http-memory-second",
            &episodic_memory(
                "memory-feedback-http-second",
                "completed independent inspection",
                124,
            ),
        )
        .unwrap();
        let app = router(
            db,
            ApiKeys::parse(
                "writer-key=tenant-a|subject=alice|allow=memory.write,manager-key=tenant-a|subject=bob|allow=memory.manage,reader-key=tenant-a|subject=reader|allow=memory.read",
            )
            .unwrap(),
            16 * 1024,
        );
        let body = serde_json::json!({
            "target": {
                "target_type": "memory",
                "memory_id": "memory-feedback-http",
                "version": 1
            },
            "actor_kind": "user",
            "signal": "helpful",
            "reason": "owner confirmed the outcome"
        });
        let ordinary = Request::builder()
            .method("POST")
            .uri("/v1/memory-feedback")
            .header("content-type", "application/json")
            .header("authorization", "Bearer writer-key")
            .header("idempotency-key", "feedback-http-ordinary")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap();
        let response = app.clone().oneshot(ordinary).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
        let created: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();

        let get = Request::builder()
            .uri(format!("/v1/memory-feedback/{}", created.id))
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(get).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
        let stored: MemoryFeedbackRecord = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(stored.actor_subject, "alice");
        assert_eq!(stored.authority, MemoryFeedbackAuthority::Authenticated);
        let denied = Request::builder()
            .method("POST")
            .uri("/v1/memory-feedback/reviewed")
            .header("content-type", "application/json")
            .header("authorization", "Bearer writer-key")
            .header("idempotency-key", "feedback-http-denied")
            .body(Body::from("invalid body that must not be parsed"))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let mut reviewed_body = body;
        reviewed_body["signal"] = serde_json::json!("correct");
        let reviewed = Request::builder()
            .method("POST")
            .uri("/v1/memory-feedback/reviewed")
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .header("idempotency-key", "feedback-http-reviewed")
            .body(Body::from(serde_json::to_vec(&reviewed_body).unwrap()))
            .unwrap();
        let response = app.clone().oneshot(reviewed).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
        let _: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
        let search = Request::builder()
            .method("POST")
            .uri("/v1/memory-feedback/search")
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({
                    "target": {
                        "target_type": "memory",
                        "memory_id": "memory-feedback-http",
                        "version": 1
                    },
                    "limit": 10
                }))
                .unwrap(),
            ))
            .unwrap();
        let response = app.clone().oneshot(search).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
        let searched: MemoryFeedbackSearchResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(searched.records.len(), 2);
        assert_eq!(searched.records[1].actor_subject, "bob");
        assert_eq!(
            searched.records[1].authority,
            MemoryFeedbackAuthority::Reviewed
        );
        let consolidate = Request::builder()
            .method("POST")
            .uri("/v1/memory-consolidations")
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .header("idempotency-key", "feedback-http-consolidate")
            .body(Body::from(
                serde_json::to_vec(&serde_json::json!({
                    "id": "memory-feedback-http-lesson",
                    "mode": "derive_lesson",
                    "source_memories": [
                        {"memory_id": "memory-feedback-http", "version": 1},
                        {"memory_id": "memory-feedback-http-second", "version": 1}
                    ],
                    "agent_id": "agent-http",
                    "content": {"lesson": "inspection completed"},
                    "text": "inspection lesson"
                }))
                .unwrap(),
            ))
            .unwrap();
        let response = app.clone().oneshot(consolidate).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
        let consolidated: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();

        let get = Request::builder()
            .uri(format!("/v1/memory-consolidations/{}", consolidated.id))
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(get).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
        let proof: MemoryConsolidationRecord = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(proof.target_memory_id, "memory-feedback-http-lesson");
        assert_eq!(proof.feedback_ids.len(), 2);
        assert!(proof.feedback_adjudication_ids.is_empty());

        let denied = Request::builder()
            .method("POST")
            .uri(format!("/v1/memory-feedback/{}/adjudications", created.id))
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .header("idempotency-key", "feedback-http-adjudication-denied")
            .body(Body::from("invalid body that must not be parsed"))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let adjudication_body = serde_json::json!({
            "disposition": "invalidated",
            "expected_revision": 0,
            "expected_revision_commit_seq": created.commit_seq,
            "reason": "independent review found superseding evidence"
        });
        let adjudicate = Request::builder()
            .method("POST")
            .uri(format!("/v1/memory-feedback/{}/adjudications", created.id))
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .header("idempotency-key", "feedback-http-adjudication")
            .body(Body::from(serde_json::to_vec(&adjudication_body).unwrap()))
            .unwrap();
        let response = app.clone().oneshot(adjudicate).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
        let adjudicated: ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(adjudicated.version, 1);

        let current = Request::builder()
            .uri(format!("/v1/memory-feedback/{}/adjudication", created.id))
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(current).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 4_096).await.unwrap();
        let current: MemoryFeedbackAdjudicationState = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(current.disposition, MemoryFeedbackDisposition::Invalidated);
        assert_eq!(
            current.adjudication_id.as_deref(),
            Some(adjudicated.id.as_str())
        );

        let history = Request::builder()
            .method("POST")
            .uri(format!(
                "/v1/memory-feedback/{}/adjudications/search",
                created.id
            ))
            .header("content-type", "application/json")
            .header("authorization", "Bearer reader-key")
            .body(Body::from(r#"{"limit":1}"#))
            .unwrap();
        let response = app.oneshot(history).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
        let history: MemoryFeedbackAdjudicationSearchResponse =
            serde_json::from_slice(&bytes).unwrap();
        assert_eq!(history.records.len(), 1);
        assert_eq!(history.records[0].id, adjudicated.id);
    }

    #[tokio::test]
    async fn memory_ttl_reaper_requires_manage_before_body_and_commits_over_http() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let expiry = now_millis() + 10;
        db.upsert_memory(
            "tenant-a",
            "ttl-http-create",
            &MemoryWriteRequest {
                id: Some("memory-ttl-http".into()),
                kind: MemoryKind::Working,
                agent_id: "agent-http".into(),
                content: serde_json::json!({"temporary": true}),
                text: "temporary context".into(),
                source_digest: None,
                provenance_ids: Vec::new(),
                event_time: None,
                expires_at: Some(expiry),
                expected_version: None,
            },
        )
        .unwrap();
        while now_millis() < expiry {
            tokio::task::yield_now().await;
        }
        let app = router(
            db.clone(),
            ApiKeys::parse(
                "manager-key=tenant-a|allow=memory.manage,writer-key=tenant-a|allow=memory.write",
            )
            .unwrap(),
            1_024,
        );
        let denied = Request::builder()
            .method("POST")
            .uri("/v1/memories/maintenance/reap-expired")
            .header("content-type", "application/json")
            .header("authorization", "Bearer writer-key")
            .body(Body::from("invalid body that must not be parsed"))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let missing_key = Request::builder()
            .method("POST")
            .uri("/v1/memories/maintenance/reap-expired")
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .body(Body::from(format!(
                "{{\"cutoff\":{expiry},\"max_items\":1,\"deadline_ms\":1000}}"
            )))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(missing_key).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(db.metrics().unwrap().commit_seq, 1);

        let allowed = Request::builder()
            .method("POST")
            .uri("/v1/memories/maintenance/reap-expired")
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .header("idempotency-key", "memory-ttl-http")
            .body(Body::from(format!(
                "{{\"cutoff\":{expiry},\"max_items\":1,\"deadline_ms\":1000}}"
            )))
            .unwrap();
        let response = app.clone().oneshot(allowed).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 4_096).await.unwrap();
        let response: MemoryTtlReapResponse = serde_json::from_slice(&body).unwrap();
        assert_eq!((response.scanned, response.reaped), (1, 1));
        assert_eq!(db.metrics().unwrap().memory_expiration_entries, 0);
        assert!(db.memories("tenant-a", None).unwrap().is_empty());
    }

    #[tokio::test]
    async fn artifact_retention_requires_resource_manage_before_body_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
            ApiKeys::parse(
                "manager-key=tenant-a|allow=resource.manage,writer-key=tenant-a|allow=resource.write",
            )
            .unwrap(),
            1_024,
        );
        let denied = Request::builder()
            .method("POST")
            .uri("/v1/resources/maintenance/reap-retained")
            .header("content-type", "application/json")
            .header("authorization", "Bearer writer-key")
            .body(Body::from("invalid body that must not be parsed"))
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let allowed = Request::builder()
            .method("POST")
            .uri("/v1/resources/maintenance/reap-retained")
            .header("content-type", "application/json")
            .header("authorization", "Bearer manager-key")
            .body(Body::from(format!(
                "{{\"cutoff\":{},\"max_artifacts\":1,\"max_dependencies_per_artifact\":1,\"deadline_ms\":1000}}",
                now_millis()
            )))
            .unwrap();
        let response = app.clone().oneshot(allowed).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(response.into_body(), 4_096).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["code"], "RETENTION_RUNTIME_UNAVAILABLE");

        let deletion_id = "deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let denied = Request::builder()
            .method("GET")
            .uri(format!("/v1/resources/deletions/{deletion_id}"))
            .header("authorization", "Bearer writer-key")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
        let missing = Request::builder()
            .method("GET")
            .uri(format!("/v1/resources/deletions/{deletion_id}"))
            .header("authorization", "Bearer manager-key")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(missing).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn deletion_hold_requires_two_distinct_governors_before_body_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db.clone(),
            ApiKeys::parse(
                "primary-key=tenant-a|subject=alice|allow=deletion.govern,approval-key=tenant-a|subject=bob|allow=deletion.govern,same-key=tenant-a|subject=alice|allow=deletion.govern,cross-key=tenant-b|subject=carol|allow=deletion.govern,writer-key=tenant-a|roles=writer,legacy-owner=tenant-a",
            )
            .unwrap(),
            1_024,
        );
        let deletion_id = "deletion:00000000000000000001:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let uri = format!("/v1/resources/deletions/{deletion_id}/hold/establish");

        for (primary, approval, expected) in [
            ("writer-key", Some("approval-key"), StatusCode::FORBIDDEN),
            ("legacy-owner", Some("approval-key"), StatusCode::FORBIDDEN),
            ("primary-key", None, StatusCode::UNAUTHORIZED),
            ("primary-key", Some("same-key"), StatusCode::FORBIDDEN),
            ("primary-key", Some("cross-key"), StatusCode::FORBIDDEN),
        ] {
            let mut request = Request::builder()
                .method("POST")
                .uri(&uri)
                .header("content-type", "application/json")
                .header("authorization", format!("Bearer {primary}"));
            if let Some(approval) = approval {
                request =
                    request.header(APPROVAL_AUTHORIZATION_HEADER, format!("Bearer {approval}"));
            }
            let response = app
                .clone()
                .oneshot(
                    request
                        .body(Body::from("invalid body that must not be parsed"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), expected);
            assert_eq!(db.metrics().unwrap().commit_seq, 0);
        }

        let authenticated_invalid = Request::builder()
            .method("POST")
            .uri(&uri)
            .header("content-type", "application/json")
            .header("authorization", "Bearer primary-key")
            .header(APPROVAL_AUTHORIZATION_HEADER, "Bearer approval-key")
            .body(Body::from("invalid body"))
            .unwrap();
        assert_eq!(
            app.clone()
                .oneshot(authenticated_invalid)
                .await
                .unwrap()
                .status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(db.metrics().unwrap().commit_seq, 0);

        let authenticated_missing = Request::builder()
            .method("POST")
            .uri(&uri)
            .header("content-type", "application/json")
            .header("authorization", "Bearer primary-key")
            .header(
                APPROVAL_AUTHORIZATION_HEADER,
                "Bearer approval-key",
            )
            .body(Body::from(
                r#"{"source":"legal.case.v1","reason":"secret","expected_revision":1,"expected_revision_commit_seq":1}"#,
            ))
            .unwrap();
        assert_eq!(
            app.oneshot(authenticated_missing).await.unwrap().status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(db.metrics().unwrap().commit_seq, 0);
    }

    #[tokio::test]
    async fn missing_or_malformed_credentials_are_uniform_unauthorized_responses() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
            ApiKeys::parse("reader-key=tenant-a|roles=reader").unwrap(),
            1_024,
        );
        for authorization in [None, Some("Basic reader-key"), Some("Bearer unknown-key")] {
            let mut request = Request::builder().uri("/v1/knowledge/claims/current");
            if let Some(authorization) = authorization {
                request = request.header("authorization", authorization);
            }
            let response = app
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_eq!(response.headers().get(CACHE_CONTROL).unwrap(), "no-store");
            assert_eq!(response.headers().get(WWW_AUTHENTICATE).unwrap(), "Bearer");
            let body = to_bytes(response.into_body(), 1_024).await.unwrap();
            let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(error["code"], "UNAUTHORIZED");
            assert_eq!(error["details"], serde_json::json!({}));
        }

        let unknown_with_invalid_context = Request::builder()
            .uri("/v1/knowledge/claims/current")
            .header("authorization", "Bearer unknown-key")
            .header(PURPOSE_HEADER, "not valid")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone()
                .oneshot(unknown_with_invalid_context)
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED
        );

        let valid_with_invalid_context = Request::builder()
            .uri("/v1/knowledge/claims/current")
            .header("authorization", "Bearer reader-key")
            .header(PURPOSE_HEADER, "not valid")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(valid_with_invalid_context)
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn request_context_constraints_and_authorization_metrics_are_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
            ApiKeys::parse(
                "query-key=tenant-a|subject=query-agent|roles=reader+operator|allow=query.execute+knowledge.read+metrics.read|purposes=rag|workspaces=prod|resources=query+knowledge+metrics",
            )
            .unwrap(),
            1_024 * 1_024,
        );

        let denied = Request::builder()
            .uri("/v1/knowledge/claims/current")
            .header("authorization", "Bearer query-key")
            .header(PURPOSE_HEADER, "rag")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(denied).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );

        let allowed = Request::builder()
            .uri("/v1/knowledge/claims/current")
            .header("authorization", "Bearer query-key")
            .header(PURPOSE_HEADER, "rag")
            .header(WORKSPACE_HEADER, "prod")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.clone().oneshot(allowed).await.unwrap().status(),
            StatusCode::OK
        );

        let metrics = Request::builder()
            .uri("/metrics")
            .header("authorization", "Bearer query-key")
            .header(PURPOSE_HEADER, "rag")
            .header(WORKSPACE_HEADER, "prod")
            .body(Body::empty())
            .unwrap();
        let response = app.oneshot(metrics).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["authorization"]["attempts"], 3);
        assert_eq!(value["authorization"]["authorized"], 2);
        assert_eq!(value["authorization"]["forbidden"], 1);
        assert_eq!(value["authorization"]["constraintDenied"], 1);
        assert_eq!(value["authorization"]["configurationGeneration"], 1);
        assert_eq!(value["query_egress_handoffs_total"], 0);
        assert_eq!(value["query_egress_handoff_bytes_total"], 0);
        assert_eq!(value["query_egress_continuations_total"], 0);
        assert!(value["learned_sparse_inference"].is_null());
    }

    #[tokio::test]
    async fn semantic_export_returns_exact_media_body_proofs_and_bounded_failures() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let registered = db
            .register_context(
                "tenant-a",
                "http-semantic-export-context",
                &ContextRegistrationRequest {
                    context_id: "http-semantic-export".into(),
                    document: serde_json::json!({"@context": {
                        "label": {"@id": "urn:label", "@language": "en"}
                    }}),
                    actor: "schema-admin".into(),
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        db.upsert_semantic_document(
            "tenant-a",
            "http-semantic-export-write",
            &SemanticDocumentWriteRequest {
                id: Some("http-semantic-export-document".into()),
                context_hash: registered.resource_id,
                document: serde_json::json!({
                    "@id": "urn:http:semantic:1",
                    "label": "durable"
                }),
                ontology_id: None,
                projection_set_id: None,
                expected_version: None,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
        let app = router(
            db,
            ApiKeys::parse("reader-key=tenant-a|roles=reader,other-key=tenant-b|roles=reader")
                .unwrap(),
            1024 * 1024,
        );

        let compacted = Request::builder()
            .uri("/v1/semantic/documents/http-semantic-export-document/export")
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(compacted).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(CONTENT_TYPE).unwrap(),
            "application/ld+json; charset=utf-8"
        );
        assert_eq!(
            response.headers().get(CACHE_CONTROL).unwrap(),
            "private, no-store"
        );
        assert_eq!(
            response
                .headers()
                .get("x-cognivium-export-profile")
                .unwrap(),
            cognivium_semantic::SEMANTIC_EXPORT_PROFILE
        );
        assert!(
            response
                .headers()
                .get("x-cognivium-dataset-digest")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("blake3:")
        );
        assert!(
            response
                .headers()
                .get("x-cognivium-context-hash")
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("blake3:")
        );
        let declared: usize = response
            .headers()
            .get(CONTENT_LENGTH)
            .unwrap()
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
            .await
            .unwrap();
        assert_eq!(body.len(), declared);
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["label"], "durable");
        assert!(json.get("@context").is_some());

        let nquads = Request::builder()
            .uri("/v1/semantic/documents/http-semantic-export-document/export?format=n_quads")
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(nquads).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(CONTENT_TYPE).unwrap(),
            "application/n-quads; charset=utf-8"
        );
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert!(
            std::str::from_utf8(&body)
                .unwrap()
                .contains("\"durable\"@en")
        );

        for (authorization, expected) in [
            (None, StatusCode::UNAUTHORIZED),
            (Some("Bearer other-key"), StatusCode::NOT_FOUND),
        ] {
            let mut request = Request::builder()
                .uri("/v1/semantic/documents/http-semantic-export-document/export");
            if let Some(authorization) = authorization {
                request = request.header("authorization", authorization);
            }
            assert_eq!(
                app.clone()
                    .oneshot(request.body(Body::empty()).unwrap())
                    .await
                    .unwrap()
                    .status(),
                expected
            );
        }

        let bounded = Request::builder()
            .uri("/v1/semantic/documents/http-semantic-export-document/export?maximum_bytes=1")
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        let response = app.clone().oneshot(bounded).await.unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(error["code"], "SEMANTIC_EXPORT_LIMIT");
        assert_eq!(error["retryable"], true);

        let invalid = Request::builder()
            .uri("/v1/semantic/documents/http-semantic-export-document/export?format=unknown")
            .header("authorization", "Bearer reader-key")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            app.oneshot(invalid).await.unwrap().status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn every_registered_business_route_is_fail_closed_without_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(db, ApiKeys::parse("owner-key=tenant-a").unwrap(), 1_024);
        let routes = [
            ("GET", "/metrics"),
            ("POST", "/v1/knowledge/external-observations"),
            ("POST", "/v1/knowledge/promotions/observation-1"),
            ("POST", "/v1/knowledge/claims/claim-1/transitions"),
            ("POST", "/v1/knowledge/claims/batch-transitions"),
            ("POST", "/v1/knowledge/contradictions"),
            ("GET", "/v1/knowledge/contradictions"),
            ("GET", "/v1/knowledge/contradictions/relation-1"),
            (
                "POST",
                "/v1/knowledge/contradictions/relation-1/resolutions",
            ),
            ("POST", "/v1/schema/contexts"),
            ("GET", "/v1/schema/contexts"),
            ("POST", "/v1/schema/shapes"),
            ("GET", "/v1/schema/shapes"),
            ("POST", "/v1/schema/shapes/shape-1/activate"),
            ("POST", "/v1/schema/ontologies"),
            ("GET", "/v1/schema/ontologies"),
            ("POST", "/v1/schema/ontologies/ontology-1/activate"),
            ("POST", "/v1/schema/projections"),
            ("GET", "/v1/schema/projections"),
            ("POST", "/v1/schema/projections/projection-1/build"),
            ("POST", "/v1/schema/projections/projection-1/activate"),
            ("POST", "/v1/semantic/process"),
            ("POST", "/v1/semantic/documents"),
            ("GET", "/v1/semantic/documents/document-1"),
            ("GET", "/v1/semantic/documents/document-1/export"),
            ("GET", "/v1/semantic/documents/document-1/derived"),
            ("GET", "/v1/projections/projection-1/rows"),
            ("GET", "/v1/knowledge/claims/current"),
            ("POST", "/v1/knowledge/verify-answer"),
            ("POST", "/v1/resources"),
            ("POST", "/v1/resources/search"),
            ("POST", "/v1/resources/maintenance/reap-retained"),
            ("GET", "/v1/resources/resource-1"),
            ("DELETE", "/v1/resources/resource-1"),
            ("POST", "/v1/memories"),
            ("GET", "/v1/memories"),
            ("POST", "/v1/memories/search"),
            ("POST", "/v1/memories/maintenance/reap-expired"),
            ("DELETE", "/v1/memories/memory-1"),
            ("POST", "/v1/memory-feedback"),
            ("POST", "/v1/memory-feedback/reviewed"),
            ("POST", "/v1/memory-feedback/search"),
            ("POST", "/v1/memory-feedback/feedback-1/adjudications"),
            ("GET", "/v1/memory-feedback/feedback-1/adjudication"),
            (
                "POST",
                "/v1/memory-feedback/feedback-1/adjudications/search",
            ),
            ("GET", "/v1/memory-feedback/feedback-1"),
            ("POST", "/v1/memory-consolidations"),
            ("GET", "/v1/memory-consolidations/consolidation-1"),
            ("POST", "/v1/provenance/refs"),
            ("GET", "/v1/provenance/refs/ref-1"),
            ("POST", "/v1/execution-receipts"),
            ("GET", "/v1/execution-receipts/receipt-1"),
            ("GET", "/v1/events/outbox"),
            ("POST", "/v1/events/outbox/ack"),
            ("POST", "/v1/query"),
            ("POST", "/v1/query/pages"),
            ("POST", "/v1/indexes/generations"),
            ("GET", "/v1/indexes/health"),
            ("POST", "/v1/indexes/maintenance/run"),
            ("GET", "/v1/indexes/claim-vector/generations"),
            ("POST", "/v1/indexes/claim-vector/activate"),
            ("POST", "/v1/indexes/claim-vector/rollback"),
            ("POST", "/v1/indexes/claim-vector/reclaim"),
            ("GET", "/v1/audit"),
            ("GET", "/v1/audit/query-pages"),
            ("POST", "/v1/retrieval/graph-rag"),
        ];
        for (method, path) in routes {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from("not-json"))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{method} {path} must authenticate before any business extractor"
            );
        }
    }
}
