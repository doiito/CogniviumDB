//! Authenticated HTTP observability for the explicit encrypted database owner.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::extract::{DefaultBodyLimit, FromRequestParts, State};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use cognivium_transport_tls::{ReloadableTls, TransportMetricSnapshot};
use serde::Serialize;
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;

use super::authorization::{
    Action, AuthorizationMetrics, AuthorizedPrincipal, SharedAuthorizer, extract_authorized_request,
};
use super::{ApiError, ApiKeys, Health, protocol_version};
use crate::{EncryptedDatabase, EncryptedDatabaseMetricsSnapshot};

/// Independent availability gates shared with the daemon generation that owns
/// an encrypted observability router.
#[derive(Debug, Clone, Default)]
pub struct EncryptedObservabilityRuntime {
    pub readiness: Option<Arc<AtomicBool>>,
    pub transport: Option<Arc<ReloadableTls>>,
}

#[derive(Clone)]
struct EncryptedObservabilityState {
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    readiness: Option<Arc<AtomicBool>>,
    transport: Option<Arc<ReloadableTls>>,
}

pub fn encrypted_observability_router(
    db: Arc<EncryptedDatabase>,
    keys: ApiKeys,
    max_body_bytes: usize,
) -> Router {
    encrypted_observability_router_with_authorizer(db, keys.authorizer(), max_body_bytes)
}

pub fn encrypted_observability_router_with_authorizer(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
) -> Router {
    encrypted_observability_router_with_runtime(
        db,
        authorizer,
        max_body_bytes,
        EncryptedObservabilityRuntime::default(),
    )
}

pub fn encrypted_observability_router_with_runtime(
    db: Arc<EncryptedDatabase>,
    authorizer: SharedAuthorizer,
    max_body_bytes: usize,
    runtime: EncryptedObservabilityRuntime,
) -> Router {
    let state = EncryptedObservabilityState {
        db,
        authorizer,
        readiness: runtime.readiness,
        transport: runtime.transport,
    };
    Router::new()
        .route("/health/live", get(super::live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .layer(DefaultBodyLimit::max(max_body_bytes))
        .layer(CatchPanicLayer::new())
        .layer(TraceLayer::new_for_http())
        .layer(middleware::from_fn(protocol_version))
        .with_state(state)
}

async fn ready(State(state): State<EncryptedObservabilityState>) -> Response {
    let generation_ready = state
        .readiness
        .as_ref()
        .is_none_or(|ready| ready.load(Ordering::Acquire));
    match state.db.metrics() {
        Ok(metrics)
            if metrics.ready
                && generation_ready
                && state.authorizer.is_available()
                && state
                    .transport
                    .as_ref()
                    .is_none_or(|transport| transport.is_available()) =>
        {
            (
                StatusCode::OK,
                Json(Health {
                    status: "ready",
                    commit_seq: Some(metrics.wal_head),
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

struct EncryptedMetricsRead(AuthorizedPrincipal);

impl FromRequestParts<EncryptedObservabilityState> for EncryptedMetricsRead {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &EncryptedObservabilityState,
    ) -> Result<Self, Self::Rejection> {
        extract_authorized_request(
            parts,
            &state.authorizer,
            state.transport.as_ref(),
            Action::MetricsRead,
            "authorization",
        )
        .map(Self)
    }
}

async fn metrics(
    State(state): State<EncryptedObservabilityState>,
    auth: EncryptedMetricsRead,
) -> Result<Json<EncryptedMetricsResponse>, ApiError> {
    let _tenant = auth.0.tenant();
    Ok(Json(EncryptedMetricsResponse {
        database: state.db.metrics()?,
        authorization: state.authorizer.metrics(),
        transport: state.transport.as_ref().map(|value| value.metrics()),
    }))
}

#[derive(Debug, Serialize)]
struct EncryptedMetricsResponse {
    #[serde(flatten)]
    database: EncryptedDatabaseMetricsSnapshot,
    authorization: AuthorizationMetrics,
    #[serde(skip_serializing_if = "Option::is_none")]
    transport: Option<TransportMetricSnapshot>,
}
