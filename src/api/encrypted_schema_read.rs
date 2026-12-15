//! Budgeted catalog and document reads on the complete encrypted router.
use super::super::{EncryptedDatabaseState, SchemaRead, SemanticRead};
use super::input::TASK_BYTES;
use crate::Error;
use crate::api::{ApiError, ResourceQuery, response_body};
use crate::engine::EncryptedDatabase;
use crate::engine::{SCHEMA_LIST_DEADLINE, SEMANTIC_READ_DEADLINE, SchemaKind};
use crate::model::SemanticExportRequest;
use axum::{
    extract::{Path, Query, State},
    response::Response,
};
use cognivium_common::Deadline;
use tokio::task::JoinSet;

pub(super) async fn list_contexts(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
) -> Result<Response, ApiError> {
    read(state, auth, SchemaKind::Context).await
}

pub(super) async fn list_shape_sets(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
) -> Result<Response, ApiError> {
    read(state, auth, SchemaKind::ShapeSet).await
}

pub(super) async fn list_ontologies(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
) -> Result<Response, ApiError> {
    read(state, auth, SchemaKind::Ontology).await
}

pub(super) async fn list_projection_sets(
    State(state): State<EncryptedDatabaseState>,
    auth: SchemaRead,
) -> Result<Response, ApiError> {
    read(state, auth, SchemaKind::ProjectionSet).await
}

async fn read(
    state: EncryptedDatabaseState,
    auth: SchemaRead,
    kind: SchemaKind,
) -> Result<Response, ApiError> {
    dispatch(state, auth.0.tenant(), Read::Schema(kind)).await
}

pub(super) async fn read_document(
    State(state): State<EncryptedDatabaseState>,
    auth: SemanticRead,
    Path(id): Path<String>,
    Query(query): Query<ResourceQuery>,
) -> Result<Response, ApiError> {
    dispatch(
        state,
        auth.0.tenant(),
        Read::Document {
            id,
            snapshot: query.snapshot_seq,
        },
    )
    .await
}

pub(super) async fn export_document(
    State(state): State<EncryptedDatabaseState>,
    auth: SemanticRead,
    Path(id): Path<String>,
    Query(request): Query<SemanticExportRequest>,
) -> Result<Response, ApiError> {
    dispatch(state, auth.0.tenant(), Read::Export { id, request }).await
}

enum Read {
    Schema(SchemaKind),
    Export {
        id: String,
        request: SemanticExportRequest,
    },
    Document {
        id: String,
        snapshot: Option<u64>,
    },
}

async fn dispatch(
    state: EncryptedDatabaseState,
    tenant: &str,
    read: Read,
) -> Result<Response, ApiError> {
    let (duration, path_bytes, failure_code) = match &read {
        Read::Export { id, request } => (
            crate::engine::validate_semantic_export(tenant, request)?,
            id.capacity(),
            "ENCRYPTED_DOCUMENT_EXPORT_WORKER_FAILED",
        ),
        Read::Schema(_) => (
            SCHEMA_LIST_DEADLINE,
            0,
            "ENCRYPTED_SCHEMA_READ_WORKER_FAILED",
        ),
        Read::Document { id, .. } => (
            SEMANTIC_READ_DEADLINE,
            id.capacity(),
            "ENCRYPTED_DOCUMENT_READ_WORKER_FAILED",
        ),
    };
    run_read(
        state,
        tenant,
        path_bytes,
        Deadline::after(duration),
        failure_code,
        move |db, tenant, deadline| {
            let bytes = match read {
                Read::Export { id, request } => {
                    return crate::api::semantic_export_response(
                        db.export_semantic_document(tenant, &id, &request, deadline)?,
                    );
                }
                Read::Schema(kind) => db.encode_schema_list(kind, tenant, deadline),
                Read::Document { id, snapshot } => {
                    db.encode_semantic_document(tenant, &id, snapshot, deadline)
                }
            }?;
            response_body::private_json(bytes)
        },
    )
    .await
}

pub(super) async fn run_read(
    state: EncryptedDatabaseState,
    tenant: &str,
    path_bytes: usize,
    deadline: Deadline,
    failure_code: &'static str,
    operation: impl FnOnce(&EncryptedDatabase, &str, Deadline) -> Result<Response, ApiError>
    + Send
    + 'static,
) -> Result<Response, ApiError> {
    let db = state.db;
    let dispatch = db.reserve_semantic_http(
        TASK_BYTES
            .saturating_add(tenant.len())
            .saturating_add(path_bytes),
    )?;
    let tenant = tenant.to_owned();
    let mut workers = JoinSet::new();
    workers.spawn_blocking(move || {
        let _dispatch = dispatch;
        operation(&db, &tenant, deadline)
    });
    let result = tokio::time::timeout(deadline.remaining(), workers.join_next())
        .await
        .map_err(|_| Error::DeadlineExceeded)?;
    result
        .expect("one semantic read worker")
        .map_err(|_| Error::RecoveryRequired {
            code: failure_code.into(),
            message: "encrypted semantic read worker failed".into(),
        })?
}
