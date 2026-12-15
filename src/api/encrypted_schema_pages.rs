use super::super::{EncryptedDatabaseState, SchemaRead};
use super::schema_read::run_read;
use crate::api::{ApiError, response_body::private_json, schema_page::request};
use crate::engine::SchemaKind;
use axum::{extract::State, http::Uri, response::Response};

pub(super) async fn encrypted_context_pages(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    page(state, auth, uri, SchemaKind::Context).await
}

pub(super) async fn encrypted_shape_set_pages(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    page(state, auth, uri, SchemaKind::ShapeSet).await
}

pub(super) async fn encrypted_ontology_pages(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    page(state, auth, uri, SchemaKind::Ontology).await
}

pub(super) async fn encrypted_projection_set_pages(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    uri: Uri,
) -> Result<Response, ApiError> {
    page(state, auth, uri, SchemaKind::ProjectionSet).await
}

async fn page(
    state: EncryptedDatabaseState,
    auth: SchemaRead,
    uri: Uri,
    kind: SchemaKind,
) -> Result<Response, ApiError> {
    let (request, deadline, input) =
        request(&uri, |bytes| state.db.reserve_schema_page_input(bytes))?;
    let scope = auth.0.schema_read_scope()?;
    run_read(
        state,
        auth.0.tenant(),
        0,
        deadline,
        "ENCRYPTED_SCHEMA_PAGE_WORKER_FAILED",
        move |db, tenant, deadline| {
            let _input = input;
            private_json(db.encode_schema_page(kind, tenant, &scope, &request, deadline)?)
        },
    )
    .await
}
