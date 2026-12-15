//! Authenticated array and continuation reads for derived semantics and projected rows.
use super::super::{EncryptedDatabaseState, SchemaRead, SemanticRead};
use super::schema_read::run_read;
use crate::api::{
    ApiError, ProjectionRowsQuery, ResourceQuery, response_body::private_json,
    semantic_page::request,
};
use crate::engine::SEMANTIC_READ_DEADLINE;
use crate::model::{ProjectionRowsPageRequest, SemanticDerivedPageRequest};
use axum::{
    extract::{Path, Query, State},
    http::Uri,
    response::Response,
};
use cognivium_common::Deadline;

pub(super) async fn derived(
    State(state): State<EncryptedDatabaseState>,
    auth: SemanticRead,
    Path(id): Path<String>,
    Query(query): Query<ResourceQuery>,
) -> Result<Response, ApiError> {
    run_read(
        state,
        auth.0.tenant(),
        id.capacity(),
        Deadline::after(SEMANTIC_READ_DEADLINE),
        "ENCRYPTED_DERIVED_READ_WORKER_FAILED",
        move |db, tenant, deadline| {
            private_json(db.encode_derived(tenant, &id, query.snapshot_seq, deadline)?)
        },
    )
    .await
}

pub(super) async fn projection_rows(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    Path(id): Path<String>,
    Query(query): Query<ProjectionRowsQuery>,
) -> Result<Response, ApiError> {
    run_read(
        state,
        auth.0.tenant(),
        id.capacity(),
        Deadline::after(SEMANTIC_READ_DEADLINE),
        "ENCRYPTED_PROJECTION_READ_WORKER_FAILED",
        move |db, tenant, deadline| {
            private_json(db.encode_projection_rows(tenant, &id, query.generation, deadline)?)
        },
    )
    .await
}

pub(super) async fn derived_page(
    State(state): State<EncryptedDatabaseState>,
    auth: SemanticRead,
    Path(id): Path<String>,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (page, deadline, input) =
        request::<SemanticDerivedPageRequest>(&uri, |n| state.db.reserve_semantic_page_input(n))?;
    let scope = auth.0.semantic_read_scope()?;
    run_read(
        state,
        auth.0.tenant(),
        id.capacity(),
        deadline,
        "ENCRYPTED_DERIVED_PAGE_WORKER_FAILED",
        move |db, tenant, deadline| {
            let _input = input;
            private_json(db.encode_derived_page(tenant, &id, &scope, &page, deadline)?)
        },
    )
    .await
}

pub(super) async fn projection_page(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
    Path(id): Path<String>,
    uri: Uri,
) -> Result<Response, ApiError> {
    let (page, deadline, input) =
        request::<ProjectionRowsPageRequest>(&uri, |n| state.db.reserve_semantic_page_input(n))?;
    let scope = auth.0.schema_read_scope()?;
    run_read(
        state,
        auth.0.tenant(),
        id.capacity(),
        deadline,
        "ENCRYPTED_PROJECTION_PAGE_WORKER_FAILED",
        move |db, tenant, deadline| {
            let _input = input;
            private_json(db.encode_projection_page(tenant, &id, &scope, &page, deadline)?)
        },
    )
    .await
}
