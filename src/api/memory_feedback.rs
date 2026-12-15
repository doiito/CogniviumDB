//! Authenticated HTTP handlers for durable Memory feedback and consolidation.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};

use super::authorization::{MemoryManage, MemoryRead, MemoryWrite};
use super::{ApiError, AppState, idempotency_key};
use crate::model::{
    ManagedWriteResponse, MemoryConsolidationRecord, MemoryConsolidationRequest,
    MemoryFeedbackAdjudicationRequest, MemoryFeedbackAdjudicationSearchRequest,
    MemoryFeedbackAdjudicationSearchResponse, MemoryFeedbackAdjudicationState,
    MemoryFeedbackRecord, MemoryFeedbackSearchRequest, MemoryFeedbackSearchResponse,
    MemoryFeedbackWriteRequest,
};

pub(super) async fn record_memory_feedback(
    State(state): State<AppState>,
    auth: MemoryWrite,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let key = idempotency_key(&headers)?;
    let principal = auth.feedback_principal()?;
    Ok((
        StatusCode::CREATED,
        Json(
            state
                .db
                .record_memory_feedback(auth.tenant(), key, &request, &principal)?,
        ),
    ))
}

pub(super) async fn record_reviewed_memory_feedback(
    State(state): State<AppState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackWriteRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let key = idempotency_key(&headers)?;
    let principal = auth.reviewed_feedback_principal()?;
    Ok((
        StatusCode::CREATED,
        Json(
            state
                .db
                .record_memory_feedback(auth.tenant(), key, &request, &principal)?,
        ),
    ))
}

pub(super) async fn get_memory_feedback(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Json<MemoryFeedbackRecord>, ApiError> {
    Ok(Json(state.db.memory_feedback(auth.tenant(), &id)?))
}

pub(super) async fn search_memory_feedback(
    State(state): State<AppState>,
    auth: MemoryRead,
    Json(request): Json<MemoryFeedbackSearchRequest>,
) -> Result<Json<MemoryFeedbackSearchResponse>, ApiError> {
    Ok(Json(
        state.db.search_memory_feedback(auth.tenant(), &request)?,
    ))
}

pub(super) async fn adjudicate_memory_feedback(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryFeedbackAdjudicationRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let key = idempotency_key(&headers)?;
    let principal = auth.reviewed_feedback_principal()?;
    Ok((
        StatusCode::CREATED,
        Json(
            state
                .db
                .adjudicate_memory_feedback(auth.tenant(), key, &id, &request, &principal)?,
        ),
    ))
}

pub(super) async fn get_memory_feedback_adjudication(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Json<MemoryFeedbackAdjudicationState>, ApiError> {
    Ok(Json(
        state.db.memory_feedback_adjudication(auth.tenant(), &id)?,
    ))
}

pub(super) async fn search_memory_feedback_adjudications(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryRead,
    Json(request): Json<MemoryFeedbackAdjudicationSearchRequest>,
) -> Result<Json<MemoryFeedbackAdjudicationSearchResponse>, ApiError> {
    Ok(Json(state.db.search_memory_feedback_adjudications(
        auth.tenant(),
        &id,
        &request,
    )?))
}

pub(super) async fn consolidate_memory(
    State(state): State<AppState>,
    auth: MemoryManage,
    headers: HeaderMap,
    Json(request): Json<MemoryConsolidationRequest>,
) -> Result<(StatusCode, Json<ManagedWriteResponse>), ApiError> {
    let key = idempotency_key(&headers)?;
    let principal = auth.reviewed_feedback_principal()?;
    Ok((
        StatusCode::CREATED,
        Json(
            state
                .db
                .consolidate_memory(auth.tenant(), key, &request, &principal)?,
        ),
    ))
}

pub(super) async fn get_memory_consolidation(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: MemoryRead,
) -> Result<Json<MemoryConsolidationRecord>, ApiError> {
    Ok(Json(state.db.memory_consolidation(auth.tenant(), &id)?))
}
