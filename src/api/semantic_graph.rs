use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GraphParameters {
    graph: Option<String>,
    subject: Option<String>,
    predicate: Option<String>,
    snapshot_seq: Option<u64>,
    deadline_ms: Option<u64>,
    maximum_bytes: Option<usize>,
}

pub(super) async fn query_semantic_graph(
    State(state): State<AppState>,
    Path(id): Path<String>,
    auth: SemanticRead,
    Query(parameters): Query<GraphParameters>,
) -> Result<Response, ApiError> {
    let defaults = SemanticExportRequest::default();
    let request = SemanticExportRequest {
        format: SemanticExportFormat::NQuads,
        snapshot_seq: parameters.snapshot_seq,
        deadline_ms: parameters.deadline_ms.unwrap_or(defaults.deadline_ms),
        maximum_bytes: parameters.maximum_bytes.unwrap_or(defaults.maximum_bytes),
    };
    let selection = crate::GraphPattern {
        graph: parameters.graph.as_deref(),
        subject: parameters.subject.as_deref(),
        predicate: parameters.predicate.as_deref(),
    };
    let result = state
        .db
        .query_semantic_graph(auth.tenant(), &id, &request, selection)?;
    semantic_export_response(result)
}

pub(super) async fn export_semantic_document(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DatabaseConfig;
    use axum::body::to_bytes;
    use tower::ServiceExt;

    #[tokio::test]
    async fn document_graph_query_is_tenant_and_snapshot_scoped_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let registered = db.register_context(
            "tenant-a", "graph-context",
            &ContextRegistrationRequest {
                context_id: "graph-context".into(),
                document: serde_json::json!({"@context":{"label":{"@id":"urn:label","@language":"en"}}}),
                actor: "schema-admin".into(), deadline_ms: 1000,
            },
        ).unwrap();
        let write = |value: &str, version| {
            db.upsert_semantic_document(
                "tenant-a",
                value,
                &SemanticDocumentWriteRequest {
                    id: Some("graph-document".into()),
                    context_hash: registered.resource_id.clone(),
                    document: serde_json::json!({
                        "@id":"urn:g","label":"description","@graph":[
                            {"@id":"urn:x","label":value},{"@id":"urn:y","label":"other"}
                        ]
                    }),
                    ontology_id: None,
                    projection_set_id: None,
                    expected_version: version,
                    deadline_ms: 1000,
                },
            )
            .unwrap()
        };
        let first = write("before", None);
        write("after", Some(1));
        drop(db);
        let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
        let history = db
            .query_semantic_graph(
                "tenant-a",
                "graph-document",
                &SemanticExportRequest {
                    format: SemanticExportFormat::NQuads,
                    snapshot_seq: Some(first.commit_seq),
                    ..Default::default()
                },
                crate::GraphPattern {
                    graph: Some("urn:g"),
                    subject: Some("urn:x"),
                    predicate: None,
                },
            )
            .unwrap();
        assert_eq!(history.semantic_document_version, 1);
        assert_eq!(
            history.content,
            "<urn:x> <urn:label> \"before\"@en <urn:g> .\n"
        );
        let app = router(
            db,
            ApiKeys::parse("reader-key=tenant-a|roles=reader,other-key=tenant-b|roles=reader")
                .unwrap(),
            1024 * 1024,
        );
        for (params, token, status, body) in [
            (
                "graph=urn%3Ag&subject=urn%3Ax&predicate=urn%3Alabel",
                "reader-key",
                StatusCode::OK,
                "<urn:x> <urn:label> \"after\"@en <urn:g> .\n",
            ),
            (
                "",
                "reader-key",
                StatusCode::OK,
                "<urn:g> <urn:label> \"description\"@en .\n",
            ),
            ("graph=urn%3Aother", "reader-key", StatusCode::OK, ""),
            ("graph=urn%3Ag", "other-key", StatusCode::NOT_FOUND, ""),
            ("graph=relative", "reader-key", StatusCode::BAD_REQUEST, ""),
            (
                "graph=urn%3Ag&maximum_bytes=1",
                "reader-key",
                StatusCode::SERVICE_UNAVAILABLE,
                "",
            ),
        ] {
            let request = axum::http::Request::builder()
                .uri(format!(
                    "/v1/semantic/documents/graph-document/graph?{params}"
                ))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), status, "params={params}");
            if status == StatusCode::OK {
                assert_eq!(
                    response.headers()[CONTENT_TYPE],
                    "application/n-quads; charset=utf-8"
                );
                let bytes = to_bytes(response.into_body(), 4096).await.unwrap();
                assert_eq!(&bytes[..], body.as_bytes());
            }
        }
    }
}
