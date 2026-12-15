//! Authenticated writes for the encrypted semantic catalog and documents.
#[path = "encrypted_semantic_input.rs"]
mod input;
#[path = "encrypted_semantic_results.rs"]
mod results;
#[path = "encrypted_schema_pages.rs"]
mod schema_pages;
#[path = "encrypted_schema_read.rs"]
mod schema_read;
use super::{EncryptedDatabaseState, SchemaManage, SemanticWrite};
use crate::api::{ApiError, encrypted_http::idempotency_key};
use crate::engine::EncryptedSemanticWrite;
use crate::model::{
    ContextRegistrationRequest, OntologyActivationRequest, OntologyRegistrationRequest,
    ProjectionSetActivationRequest, ProjectionSetBuildRequest, ProjectionSetRegistrationRequest,
    SemanticDocumentWriteRequest, ShapeSetActivationRequest, ShapeSetRegistrationRequest,
};
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::{get, post},
};
use input::SemanticJson;

pub(super) fn routes() -> Router<EncryptedDatabaseState> {
    Router::new()
        .route(
            "/v1/schema/contexts/pages",
            get(schema_pages::encrypted_context_pages),
        )
        .route(
            "/v1/schema/shapes/pages",
            get(schema_pages::encrypted_shape_set_pages),
        )
        .route(
            "/v1/schema/ontologies/pages",
            get(schema_pages::encrypted_ontology_pages),
        )
        .route(
            "/v1/schema/projections/pages",
            get(schema_pages::encrypted_projection_set_pages),
        )
        .route(
            "/v1/schema/contexts",
            post(register_context).get(schema_read::list_contexts),
        )
        .route(
            "/v1/schema/shapes",
            post(register_shape_set).get(schema_read::list_shape_sets),
        )
        .route(
            "/v1/schema/shapes/{shape_set_id}/activate",
            post(activate_shape_set),
        )
        .route(
            "/v1/schema/ontologies",
            post(register_ontology).get(schema_read::list_ontologies),
        )
        .route(
            "/v1/schema/ontologies/{ontology_id}/activate",
            post(activate_ontology),
        )
        .route(
            "/v1/schema/projections",
            post(register_projection_set).get(schema_read::list_projection_sets),
        )
        .route(
            "/v1/schema/projections/{projection_set_id}/build",
            post(build_projection_set),
        )
        .route(
            "/v1/schema/projections/{projection_set_id}/activate",
            post(activate_projection_set),
        )
        .route(
            "/v1/semantic/documents/{id}/export",
            get(schema_read::export_document),
        )
        .route("/v1/semantic/documents/{id}/derived", get(results::derived))
        .route(
            "/v1/semantic/documents/{id}/derived/pages",
            get(results::derived_page),
        )
        .route(
            "/v1/projections/{projection_set_id}/rows",
            get(results::projection_rows),
        )
        .route(
            "/v1/projections/{projection_set_id}/rows/pages",
            get(results::projection_page),
        )
        .route("/v1/semantic/documents", post(upsert_semantic_document))
        .route(
            "/v1/semantic/documents/{id}",
            get(schema_read::read_document),
        )
}

async fn register_context(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    headers: HeaderMap,
    input: SemanticJson<ContextRegistrationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::CREATED,
            EncryptedSemanticWrite::RegisterContext,
        )
        .await
}

async fn register_shape_set(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    headers: HeaderMap,
    input: SemanticJson<ShapeSetRegistrationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::CREATED,
            EncryptedSemanticWrite::RegisterShapeSet,
        )
        .await
}

async fn activate_shape_set(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    Path(shape_set_id): Path<String>,
    headers: HeaderMap,
    input: SemanticJson<ShapeSetActivationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::OK,
            move |r| EncryptedSemanticWrite::ActivateShapeSet(shape_set_id, r),
        )
        .await
}

async fn register_ontology(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    headers: HeaderMap,
    input: SemanticJson<OntologyRegistrationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::CREATED,
            EncryptedSemanticWrite::RegisterOntology,
        )
        .await
}

async fn activate_ontology(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    Path(ontology_id): Path<String>,
    headers: HeaderMap,
    input: SemanticJson<OntologyActivationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::OK,
            move |r| EncryptedSemanticWrite::ActivateOntology(ontology_id, r),
        )
        .await
}

async fn register_projection_set(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    headers: HeaderMap,
    input: SemanticJson<ProjectionSetRegistrationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::CREATED,
            EncryptedSemanticWrite::RegisterProjectionSet,
        )
        .await
}

async fn build_projection_set(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    Path(projection_set_id): Path<String>,
    headers: HeaderMap,
    input: SemanticJson<ProjectionSetBuildRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::OK,
            move |r| EncryptedSemanticWrite::BuildProjectionSet(projection_set_id, r),
        )
        .await
}

async fn activate_projection_set(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaManage,
    Path(projection_set_id): Path<String>,
    headers: HeaderMap,
    input: SemanticJson<ProjectionSetActivationRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::OK,
            move |r| EncryptedSemanticWrite::ActivateProjectionSet(projection_set_id, r),
        )
        .await
}

async fn upsert_semantic_document(
    State(state): State<EncryptedDatabaseState>,
    auth: SemanticWrite,
    headers: HeaderMap,
    input: SemanticJson<SemanticDocumentWriteRequest>,
) -> Result<Response, ApiError> {
    input
        .run(
            state.db,
            auth.0.tenant(),
            idempotency_key(&headers)?,
            StatusCode::CREATED,
            EncryptedSemanticWrite::UpsertSemanticDocument,
        )
        .await
}
