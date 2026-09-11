use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;
use uuid::Uuid;

use crate::engine::{Database, now_millis};
use crate::error::Error;
use crate::model::*;

pub const PROTOCOL_VERSION: &str = "1";
pub const PROTOCOL_VERSION_HEADER: &str = "x-cognivium-protocol-version";

#[derive(Debug, Clone)]
pub struct ApiKeys {
    entries: Vec<([u8; 32], String)>,
}

impl ApiKeys {
    pub fn parse(specification: &str) -> Result<Self, Error> {
        let mut entries = Vec::new();
        for item in specification
            .split(',')
            .filter(|item| !item.trim().is_empty())
        {
            let (key, tenant) = item.split_once('=').ok_or_else(|| {
                Error::InvalidInput("API key configuration must use key=tenant".into())
            })?;
            if key.len() < 8 || tenant.trim().is_empty() {
                return Err(Error::InvalidInput(
                    "API keys require at least 8 characters and a non-empty tenant".into(),
                ));
            }
            entries.push((*blake3::hash(key.as_bytes()).as_bytes(), tenant.to_owned()));
        }
        if entries.is_empty() {
            return Err(Error::InvalidInput(
                "at least one API key is required".into(),
            ));
        }
        Ok(Self { entries })
    }

    fn tenant(&self, headers: &HeaderMap) -> Result<String, ApiError> {
        let value = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(|| ApiError::new(Error::Unauthorized))?;
        let digest = blake3::hash(value.as_bytes());
        self.entries
            .iter()
            .find(|(expected, _)| constant_time_equal(expected, digest.as_bytes()))
            .map(|(_, tenant)| tenant.clone())
            .ok_or_else(|| ApiError::new(Error::Unauthorized))
    }
}

fn constant_time_equal(left: &[u8; 32], right: &[u8; 32]) -> bool {
    left.iter()
        .zip(right)
        .fold(0_u8, |difference, (a, b)| difference | (a ^ b))
        == 0
}

#[derive(Debug, Clone)]
struct AppState {
    db: Arc<Database>,
    keys: ApiKeys,
}

pub fn router(db: Arc<Database>, keys: ApiKeys, max_body_bytes: usize) -> Router {
    let state = AppState { db, keys };
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/v1/knowledge/external-observations", post(ingest))
        .route("/v1/knowledge/promotions/{observation_id}", post(promote))
        .route(
            "/v1/knowledge/claims/{claim_id}/transitions",
            post(transition_claim),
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
            "/v1/resources/{id}",
            get(get_resource).delete(delete_resource),
        )
        .route("/v1/memories", post(upsert_memory).get(memories))
        .route("/v1/memories/{id}", delete(delete_memory))
        .route("/v1/provenance/refs", post(register_provenance))
        .route("/v1/provenance/refs/{id}", get(get_provenance))
        .route("/v1/execution-receipts", post(record_execution))
        .route("/v1/execution-receipts/{id}", get(get_execution))
        .route("/v1/events/outbox", get(outbox))
        .route("/v1/events/outbox/ack", post(ack_outbox))
        .route("/v1/query", post(query_language))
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
        .route("/v1/retrieval/graph-rag", post(graph_rag))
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
    match metrics {
        Ok(metrics) if state.db.is_ready() => (
            StatusCode::OK,
            Json(Health {
                status: "ready",
                commit_seq: Some(metrics.commit_seq),
            }),
        )
            .into_response(),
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
    headers: HeaderMap,
) -> Result<Json<crate::engine::MetricsSnapshot>, ApiError> {
    let _tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.metrics()?))
}

async fn ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<ObservationInput>,
) -> Result<Response, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })?;
    let response = state.db.ingest(&tenant, key, input)?;
    let status = match response.status {
        ObservationStatus::Committed => StatusCode::CREATED,
        ObservationStatus::ReviewRequired => StatusCode::ACCEPTED,
        ObservationStatus::Rejected => StatusCode::UNPROCESSABLE_ENTITY,
    };
    Ok((status, Json(response)).into_response())
}

async fn graph_rag(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<RetrievalRequest>,
) -> Result<Json<EvidenceBundle>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.retrieve(&tenant, &request)?))
}

async fn promote(
    State(state): State<AppState>,
    axum::extract::Path(observation_id): axum::extract::Path<String>,
    headers: HeaderMap,
    Json(request): Json<PromotionRequest>,
) -> Result<Response, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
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
        Json(state.db.promote(&tenant, &observation_id, key, &request)?),
    )
        .into_response())
}

async fn transition_claim(
    State(state): State<AppState>,
    axum::extract::Path(claim_id): axum::extract::Path<String>,
    headers: HeaderMap,
    Json(request): Json<ClaimTransitionRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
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
            .transition_claim(&tenant, &claim_id, key, &request)?,
    ))
}

async fn register_context(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ContextRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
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
        Json(state.db.register_context(&tenant, key, &request)?),
    ))
}

async fn contexts(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ContextRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.contexts(&tenant)?))
}

async fn process_semantic_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<SemanticProcessRequest>,
) -> Result<Json<ProcessedDocument>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.process_semantic_document(&tenant, &request)?))
}

async fn register_shape_set(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ShapeSetRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_shape_set(&tenant, key, &request)?),
    ))
}

async fn activate_shape_set(
    State(state): State<AppState>,
    Path(shape_set_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ShapeSetActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_shape_set(
        &tenant,
        &shape_set_id,
        key,
        &request,
    )?))
}

async fn shape_sets(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ShapeSetRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.shape_sets(&tenant)?))
}

async fn register_ontology(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<OntologyRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_ontology(&tenant, key, &request)?),
    ))
}

async fn activate_ontology(
    State(state): State<AppState>,
    Path(ontology_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<OntologyActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_ontology(
        &tenant,
        &ontology_id,
        key,
        &request,
    )?))
}

async fn ontologies(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<OntologyRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.ontologies(&tenant)?))
}

async fn register_projection_set(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetRegistrationRequest>,
) -> Result<(StatusCode, Json<ManagementResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_projection_set(&tenant, key, &request)?),
    ))
}

async fn projection_sets(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<ProjectionSetRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.projection_sets(&tenant)?))
}

async fn build_projection_set(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetBuildRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.build_projection_set(
        &tenant,
        &projection_set_id,
        key,
        &request,
    )?))
}

async fn activate_projection_set(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ProjectionSetActivationRequest>,
) -> Result<Json<ManagementResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_projection_set(
        &tenant,
        &projection_set_id,
        key,
        &request,
    )?))
}

async fn upsert_semantic_document(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<SemanticDocumentWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.upsert_semantic_document(&tenant, key, &request)?),
    ))
}

async fn semantic_document(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ResourceQuery>,
) -> Result<Json<SemanticDocumentRecord>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.semantic_document(
        &tenant,
        &id,
        query.snapshot_seq,
    )?))
}

async fn semantic_derived(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ResourceQuery>,
) -> Result<Json<Vec<DerivedSemanticRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.semantic_derived(
        &tenant,
        &id,
        query.snapshot_seq,
    )?))
}

#[derive(Debug, Deserialize)]
struct ProjectionRowsQuery {
    generation: Option<u64>,
}

async fn projection_rows(
    State(state): State<AppState>,
    Path(projection_set_id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ProjectionRowsQuery>,
) -> Result<Json<Vec<TypedProjectionRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.projection_rows(
        &tenant,
        &projection_set_id,
        query.generation,
    )?))
}

#[derive(Debug, Deserialize)]
struct ClaimsQuery {
    valid_time: Option<TimestampMillis>,
    snapshot_seq: Option<u64>,
    limit: Option<usize>,
}
async fn current_claims(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ClaimsQuery>,
) -> Result<Json<Vec<Claim>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.current_claims(
        &tenant,
        query.valid_time.unwrap_or_else(now_millis),
        query.snapshot_seq,
        query.limit.unwrap_or(100),
    )?))
}

async fn verify_answer(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<VerifyAnswerRequest>,
) -> Result<Json<Vec<VerifyAnswerItem>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.verify_answer(&tenant, &request)?))
}

fn idempotency_key(headers: &HeaderMap) -> Result<&str, ApiError> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| {
            ApiError::new(Error::InvalidInput(
                "Idempotency-Key header is required".into(),
            ))
        })
}

async fn upsert_resource(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ResourceWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.upsert_resource(&tenant, key, &request)?),
    ))
}

async fn search_resources(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ResourceSearchRequest>,
) -> Result<Json<Vec<ResourceObject>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.search_resources(&tenant, &request)?))
}

async fn get_resource(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<ResourceQuery>,
) -> Result<Json<ResourceObject>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.resource(&tenant, &id, query.snapshot_seq)?))
}

#[derive(Debug, Deserialize)]
struct ResourceQuery {
    snapshot_seq: Option<u64>,
}

async fn delete_resource(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<DeleteRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.delete_resource(&tenant, &id, key, &request)?))
}

async fn upsert_memory(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<MemoryWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.upsert_memory(&tenant, key, &request)?),
    ))
}

#[derive(Debug, Deserialize)]
struct MemoryQuery {
    agent_id: Option<String>,
}

async fn memories(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<MemoryQuery>,
) -> Result<Json<Vec<MemoryRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.memories(&tenant, query.agent_id.as_deref())?))
}

async fn delete_memory(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<DeleteRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.delete_memory(&tenant, &id, key, &request)?))
}

async fn register_provenance(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ProvenanceWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.register_provenance(&tenant, key, &request)?),
    ))
}

async fn get_provenance(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<ExternalProvenanceRef>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.provenance_ref(&tenant, &id)?))
}

async fn record_execution(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ExecutionReceiptWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.record_execution(&tenant, key, &request)?),
    ))
}

async fn get_execution(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<ExecutionReceipt>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.execution_receipt(&tenant, &id)?))
}

#[derive(Debug, Deserialize)]
struct CursorQuery {
    after_seq: Option<u64>,
    limit: Option<usize>,
    consumer: Option<String>,
}
async fn outbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<CursorQuery>,
) -> Result<Json<Vec<OutboxEvent>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(if let Some(consumer) = query.consumer {
        state.db.outbox_for_consumer(
            &tenant,
            &consumer,
            query.after_seq,
            query.limit.unwrap_or(100),
        )?
    } else {
        state.db.outbox(
            &tenant,
            query.after_seq.unwrap_or(0),
            query.limit.unwrap_or(100),
        )?
    }))
}

async fn ack_outbox(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<OutboxAckRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.ack_outbox(&tenant, key, &request)?))
}

async fn query_language(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<QueryRequest>,
) -> Result<Json<QueryResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.query(&tenant, &request)?))
}

async fn build_index_generation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<IndexBuildRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok((
        StatusCode::CREATED,
        Json(state.db.build_index_generation(&tenant, key, &request)?),
    ))
}

async fn index_generations(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<GenerationRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.index_generations(&tenant, &index_id)?))
}

async fn index_health(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Vec<IndexHealthRecord>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.index_health(&tenant)?))
}

async fn run_index_maintenance(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<IndexMaintenanceResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.run_index_maintenance(&tenant)?))
}

async fn activate_index_generation(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<IndexActivationRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.activate_index_generation(
        &tenant, &index_id, key, &request,
    )?))
}

async fn rollback_index_generation(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<IndexRollbackRequest>,
) -> Result<Json<ManagedWriteResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.rollback_index_generation(
        &tenant, &index_id, key, &request,
    )?))
}

async fn reclaim_index_generations(
    State(state): State<AppState>,
    Path(index_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<IndexReclaimRequest>,
) -> Result<Json<IndexReclaimResponse>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    let key = idempotency_key(&headers)?;
    Ok(Json(state.db.reclaim_index_generations(
        &tenant, &index_id, key, &request,
    )?))
}
async fn audit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<CursorQuery>,
) -> Result<Json<Vec<AuditEvent>>, ApiError> {
    let tenant = state.keys.tenant(&headers)?;
    Ok(Json(state.db.audit(
        &tenant,
        query.after_seq.unwrap_or(0),
        query.limit.unwrap_or(100),
    )?))
}

#[derive(Debug, Serialize)]
struct Health {
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    commit_seq: Option<u64>,
}

#[derive(Debug)]
pub struct ApiError {
    error: Error,
    trace_id: String,
}
impl ApiError {
    fn new(error: Error) -> Self {
        Self {
            error,
            trace_id: Uuid::now_v7().to_string(),
        }
    }
}
impl From<Error> for ApiError {
    fn from(error: Error) -> Self {
        Self::new(error)
    }
}

#[derive(Debug, Serialize)]
struct ErrorEnvelope {
    code: String,
    retryable: bool,
    message: String,
    trace_id: String,
    details: HashMap<String, String>,
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = match &self.error {
            Error::Unauthorized => (StatusCode::UNAUTHORIZED, "UNAUTHORIZED"),
            Error::Forbidden => (StatusCode::FORBIDDEN, "FORBIDDEN"),
            Error::NotFound => (StatusCode::NOT_FOUND, "NOT_FOUND"),
            Error::InvalidInput(_) | Error::Serialization(_) => {
                (StatusCode::BAD_REQUEST, "INVALID_REQUEST")
            }
            Error::Conflict(_) | Error::AlreadyOpen(_) => (StatusCode::CONFLICT, "CONFLICT"),
            Error::DeadlineExceeded => (StatusCode::REQUEST_TIMEOUT, "DEADLINE_EXCEEDED"),
            Error::Backpressure { code, .. } => (StatusCode::SERVICE_UNAVAILABLE, code.as_str()),
            Error::RecoveryRequired { code, .. } => {
                (StatusCode::SERVICE_UNAVAILABLE, code.as_str())
            }
            Error::Io(_) | Error::Corruption { .. } | Error::IncompatibleFormat(_) => {
                (StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR")
            }
        };
        (
            status,
            Json(ErrorEnvelope {
                code: code.to_owned(),
                retryable: matches!(self.error, Error::Backpressure { .. }),
                message: self.error.to_string(),
                trace_id: self.trace_id,
                details: HashMap::new(),
            }),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::DatabaseConfig;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    #[tokio::test]
    async fn authentication_and_ingest_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let app = router(
            db,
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
}
