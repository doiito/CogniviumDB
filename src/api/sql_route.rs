//! Optional read-only SQL on the same authorization boundary as native queries.
use super::*;
use crate::engine::AuthorizedPointWire;
use cognivium_common::Deadline;
use std::time::Duration;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/query/sql", post(query_sql))
        .route(grpc_query::SQL_PATH, post(grpc_query::execute_sql_rpc))
}

async fn query_sql(
    State(state): State<AppState>,
    auth: QueryExecute,
    parts: axum::http::request::Parts,
    Json(request): Json<crate::SqlRequest>,
) -> Result<Response, ApiError> {
    let (authorization, deadline, origin) = auth.into_authorization();
    let (wire, _) = prepare(&state, authorization, deadline, origin, parts, request).await?;
    authorized_point_body::response(state.db, wire, state.readiness)
}

pub(super) async fn prepare(
    state: &AppState,
    authorization: authorization::PointAuthorization,
    deadline: Deadline,
    origin: std::time::Instant,
    mut parts: axum::http::request::Parts,
    mut request: crate::SqlRequest,
) -> Result<(crate::engine::SqlWire, Deadline), ApiError> {
    query_body::check_readiness(state.readiness.as_ref())?;
    if !(1..=30_000).contains(&request.deadline_ms) || !(1..=10_000).contains(&request.max_rows) {
        return Err(Error::InvalidInput("invalid SQL deadline or row limit".into()).into());
    }
    let requested = origin
        .checked_add(Duration::from_millis(request.deadline_ms))
        .ok_or(Error::DeadlineExceeded)?;
    let deadline = deadline.min(Deadline::at(requested));
    request.deadline_ms = request
        .deadline_ms
        .min(deadline.remaining().as_millis() as u64);
    if request.deadline_ms == 0 {
        return Err(Error::DeadlineExceeded.into());
    }
    let governed = state.object_security.is_some();
    let wire = match authorization {
        authorization::PointAuthorization::Legacy(principal) if !governed => {
            for action in [
                request
                    .retrieval
                    .is_some()
                    .then_some(authorization::Action::RetrievalExecute),
                request
                    .graph
                    .is_some()
                    .then_some(authorization::Action::SemanticRead),
            ]
            .into_iter()
            .flatten()
            {
                // Re-evaluate each additional resource domain, including
                // purpose, workspace and TLS binding. A capability bit alone
                // cannot authorize access to two different resource domains.
                let second = authorization::extract_authorized_request(
                    &mut parts,
                    &state.authorizer,
                    state.transport.as_ref(),
                    action,
                    "authorization",
                )?;
                if second.tenant() != principal.tenant()
                    || second.subject() != principal.subject()
                    || second.policy_generation() != principal.policy_generation()
                {
                    return Err(Error::Forbidden.into());
                }
            }
            let result = state.db.query_sql(principal.tenant(), &request).await?;
            state.db.encode_sql(result, deadline, None)?
        }
        authorization::PointAuthorization::Legacy(_) => return Err(Error::Forbidden.into()),
        authorization::PointAuthorization::Secured(principal) => {
            if request.retrieval.is_some() || request.graph.is_some() {
                return Err(Error::Forbidden.into());
            }
            let control = state.object_security.clone().ok_or(Error::Forbidden)?;
            let mut options =
                crate::SecurityQueryOptions::bounded_query(deadline, request.max_rows);
            options.snapshot_seq = request.snapshot_seq;
            let context = state
                .db
                .security_query_context_with_control(principal, control, options)?;
            state
                .db
                .governed_sql_wire(context, request, deadline)
                .await?
        }
    };
    tracing::info!(
        governed,
        encoded_bytes = wire.encoded().len(),
        "read-only SQL response prepared"
    );
    Ok((wire, deadline))
}

#[cfg(test)]
mod grpc_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use tower::ServiceExt;

    #[tokio::test]
    async fn sql_http_enforces_identity_rejects_files_and_reclaims_wire() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(crate::DatabaseConfig::new(root.path())).unwrap());
        let keys = ApiKeys::parse("query-key=tenant-a|roles=reader|allow=query.execute").unwrap();
        let app = router(db.clone(), keys, 1024 * 1024);
        let make = |body: Value| {
            Request::builder()
                .method("POST")
                .uri("/v1/query/sql")
                .header("authorization", "Bearer query-key")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap()
        };
        for body in [
            json!({"sql":"COPY resources TO 'blocked.csv'"}),
            json!({"sql":"SELECT * FROM read_csv('blocked.csv')"}),
            json!({"sql":"SELECT * FROM resources","tenant":"tenant-b"}),
            json!({"sql":"DROP TABLE resources"}),
            json!({"sql":"SELECT 1","max_scan_rows":0}),
        ] {
            let response = app.clone().oneshot(make(body)).await.unwrap();
            assert!(
                response.status().is_client_error(),
                "{:?}",
                response.status()
            );
        }
        let before = db.metrics().unwrap().query_wire_memory.used;
        let response = app
            .oneshot(make(
                json!({"sql":"SELECT count(*) AS n,avg(confidence) AS mean FROM claims",
            "valid_time":1,"deadline_ms":30_000}),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        assert!(db.metrics().unwrap().query_wire_memory.used > before);
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["valid_time"], 1);
        assert_eq!(value["columns"], json!(["n", "mean"]));
        assert_eq!(value["rows"], json!([[0, null]]));
        drop(bytes);
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, before);
    }

    #[tokio::test]
    async fn sql_retrieval_requires_both_resource_domains() {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(crate::DatabaseConfig::new(root.path())).unwrap());
        for (allow, resources, status) in [
            ("query.execute", "query", StatusCode::FORBIDDEN),
            (
                "query.execute+retrieval.execute",
                "query",
                StatusCode::FORBIDDEN,
            ),
            (
                "query.execute+retrieval.execute",
                "query+retrieval",
                StatusCode::OK,
            ),
        ] {
            let keys = ApiKeys::parse(&format!(
                "query-key=tenant-a|roles=reader|allow={allow}|resources={resources}"
            ))
            .unwrap();
            let app = router(db.clone(), keys, 1024 * 1024);
            let body = json!({"sql":"SELECT count(*) FROM retrieval_hits","deadline_ms":30_000,
                "retrieval":{"query":"knowledge graph","deadline_ms":30_000}});
            let response = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/query/sql")
                        .header("authorization", "Bearer query-key")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let payload: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(payload["rows"], json!([[0]]));
                assert_eq!(payload["retrieval"]["hits"], 0);
            }
        }
    }
    #[tokio::test]
    async fn sql_graph_needs_both_resource_domains_on_same_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(crate::DatabaseConfig::new(dir.path())).unwrap());
        let context = db
            .register_context(
                "tenant-a",
                "graph-auth",
                &ContextRegistrationRequest {
                    context_id: "edge-context".into(),
                    document: json!({"@context":{"label":{"@id":"urn:label","@language":"en"}}}),
                    actor: "schema-admin".into(),
                    deadline_ms: 10000,
                },
            )
            .unwrap();
        db.upsert_semantic_document(
            "tenant-a",
            "graph",
            &SemanticDocumentWriteRequest {
                id: Some("one-doc".into()),
                context_hash: context.resource_id,
                document: json!({"@id":"urn:g","@graph":[{"@id":"urn:s","label":"value"}]}),
                ontology_id: None,
                projection_set_id: None,
                expected_version: None,
                deadline_ms: 10000,
            },
        )
        .unwrap();
        for (allow, resources, status) in [
            ("query.execute", "query+semantic", StatusCode::FORBIDDEN),
            (
                "query.execute+semantic.read",
                "query",
                StatusCode::FORBIDDEN,
            ),
            (
                "query.execute+semantic.read",
                "query+semantic",
                StatusCode::OK,
            ),
        ] {
            let keys = ApiKeys::parse(&format!(
                "query-key=tenant-a|roles=reader|allow={allow}|resources={resources}"
            ))
            .unwrap();
            let app = router(db.clone(), keys, 1024 * 1024);
            let body = json!({"sql":"SELECT count(*) FROM graph_edges","graph":{"documents":["one-doc"],"graph":"urn:g"},"deadline_ms":30000});
            let response = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/query/sql")
                        .header("authorization", "Bearer query-key")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                    .await
                    .unwrap();
                let payload: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(payload["rows"], json!([[1]]));
            }
        }
    }
}
