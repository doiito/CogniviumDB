use super::*;

fn fixture(query_wire_limit: Option<usize>) -> (tempfile::TempDir, Arc<Database>) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    if let Some(limit) = query_wire_limit {
        config.resources.query_wire_memory_hard_bytes = limit;
    }
    let database = Arc::new(Database::open(config).unwrap());
    database
        .register_ontology(
            "tenant-a",
            "semantic-derived-http-ontology",
            &OntologyRegistrationRequest {
                ontology_id: "people".into(),
                document: serde_json::json!({"axioms": [{
                    "kind": "subclass",
                    "subject": "urn:type:Employee",
                    "object": "urn:type:Person"
                }]}),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .activate_ontology(
            "tenant-a",
            "people",
            "semantic-derived-http-ontology-activation",
            &OntologyActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .register_projection_set(
            "tenant-a",
            "semantic-read-http-projection",
            &ProjectionSetRegistrationRequest {
                projection_set_id: "people-view".into(),
                document: serde_json::json!({"rules": [{
                    "rule_id": "person-v1",
                    "target_type": "urn:type:Person",
                    "target_kind": "entity",
                    "fields": [{
                        "source": "@id",
                        "target": "id",
                        "datatype": "iri",
                        "cardinality": "one",
                        "required": true
                    }]
                }]}),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .build_projection_set(
            "tenant-a",
            "people-view",
            "semantic-read-http-projection-build",
            &ProjectionSetBuildRequest {
                generation: 1,
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "semantic-read-http-projection-activation",
            &ProjectionSetActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let context_hash = database
        .register_context(
            "tenant-a",
            "semantic-derived-http-context",
            &ContextRegistrationRequest {
                context_id: "people-context".into(),
                document: serde_json::json!({"@context": {
                    "@vocab": "urn:type:"
                }}),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap()
        .resource_id;
    database
        .upsert_semantic_document(
            "tenant-a",
            "semantic-derived-http-document",
            &SemanticDocumentWriteRequest {
                id: Some("employee-1".into()),
                context_hash,
                document: serde_json::json!({
                    "@id": "urn:employee:1",
                    "@type": "Employee"
                }),
                ontology_id: Some("people".into()),
                projection_set_id: Some("people-view".into()),
                expected_version: None,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    (directory, database)
}

fn app(database: Arc<Database>) -> Router {
    router(
        database,
        ApiKeys::parse(
            "reader-key=tenant-a|roles=reader,peer-key=tenant-a|roles=reader,other-key=tenant-b|roles=reader",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn request(authorization: Option<&str>) -> Request<Body> {
    let mut request = Request::builder().uri("/v1/semantic/documents/employee-1/derived");
    if let Some(authorization) = authorization {
        request = request.header("authorization", authorization);
    }
    request.body(Body::empty()).unwrap()
}

fn projection_request(authorization: Option<&str>, generation: Option<u64>) -> Request<Body> {
    let suffix = generation.map_or_else(String::new, |value| format!("?generation={value}"));
    let mut request = Request::builder().uri(format!("/v1/projections/people-view/rows{suffix}"));
    if let Some(authorization) = authorization {
        request = request.header("authorization", authorization);
    }
    request.body(Body::empty()).unwrap()
}

fn page_request(uri: &str, authorization: Option<&str>) -> Request<Body> {
    let mut request = Request::builder().uri(uri);
    if let Some(authorization) = authorization {
        request = request.header("authorization", authorization);
    }
    request.body(Body::empty()).unwrap()
}

fn write_employee(
    database: &Database,
    idempotency_key: &str,
    id: &str,
    context_hash: &str,
    expected_version: Option<u64>,
) {
    database
        .upsert_semantic_document(
            "tenant-a",
            idempotency_key,
            &SemanticDocumentWriteRequest {
                id: Some(id.into()),
                context_hash: context_hash.into(),
                document: serde_json::json!({
                    "@id": format!("urn:{id}"),
                    "@type": "Employee",
                    "version": expected_version.unwrap_or(0) + 1
                }),
                ontology_id: Some("people".into()),
                projection_set_id: Some("people-view".into()),
                expected_version,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
}

#[tokio::test]
async fn semantic_derived_preserves_owned_array_wire_and_tenant_isolation() {
    let (_directory, database) = fixture(None);
    let expected = serde_json::to_vec(
        &database
            .semantic_derived("tenant-a", "employee-1", None)
            .unwrap(),
    )
    .unwrap();
    let expected_records: Vec<DerivedSemanticRecord> = serde_json::from_slice(&expected).unwrap();
    assert!(
        expected_records
            .iter()
            .any(|record| record.statement.object == "urn:type:Person")
    );
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let app = app(database.clone());

    let response = app
        .clone()
        .oneshot(request(Some("Bearer reader-key")))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    assert_eq!(
        response.headers()[CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        expected.len()
    );
    let active = database.metrics().unwrap().query_wire_memory.used;
    assert!(active > 0);
    assert_eq!(
        database
            .metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used,
        retained_before + active
    );
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(body.as_ref(), expected);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, active);
    let clone = body.clone();
    drop(body);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, active);
    drop(clone);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    assert_eq!(
        database
            .metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used,
        retained_before
    );

    assert_eq!(
        app.clone()
            .oneshot(request(Some("Bearer other-key")))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.oneshot(request(None)).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn semantic_derived_wire_one_byte_short_fails_without_owned_residue() {
    let (_calibration_directory, calibration) = fixture(None);
    let calibrated = app(calibration.clone())
        .oneshot(request(Some("Bearer reader-key")))
        .await
        .unwrap();
    assert_eq!(calibrated.status(), StatusCode::OK);
    let exact_admission = calibration.metrics().unwrap().query_wire_memory.peak;
    assert!(exact_admission > 1);
    drop(calibrated);
    assert_eq!(calibration.metrics().unwrap().query_wire_memory.used, 0);

    let (_directory, database) = fixture(Some(exact_admission - 1));
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let rejected = app(database.clone())
        .oneshot(request(Some("Bearer reader-key")))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap();
    let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
    assert_eq!(error["retryable"], true);
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_wire_memory_rejections, 1);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
    assert_eq!(
        metrics.resource_governor.retained_memory.used,
        retained_before
    );
}

#[tokio::test]
async fn projection_rows_preserve_owned_private_array_wire_and_generation_scope() {
    let (_directory, database) = fixture(None);
    let expected = serde_json::to_vec(
        &database
            .projection_rows("tenant-a", "people-view", None)
            .unwrap(),
    )
    .unwrap();
    let expected_rows: Vec<TypedProjectionRecord> = serde_json::from_slice(&expected).unwrap();
    assert_eq!(expected_rows.len(), 1);
    assert_eq!(expected_rows[0].row.canonical_node_id, "urn:employee:1");
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let app = app(database.clone());

    let response = app
        .clone()
        .oneshot(projection_request(Some("Bearer reader-key"), None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    assert_eq!(
        response.headers()[CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap(),
        expected.len()
    );
    let active = database.metrics().unwrap().query_wire_memory.used;
    assert!(active > 0);
    assert_eq!(
        database
            .metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used,
        retained_before + active
    );
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(body.as_ref(), expected);
    let clone = body.clone();
    drop(body);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, active);
    drop(clone);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    assert_eq!(
        database
            .metrics()
            .unwrap()
            .resource_governor
            .retained_memory
            .used,
        retained_before
    );

    let explicit = app
        .clone()
        .oneshot(projection_request(Some("Bearer reader-key"), Some(1)))
        .await
        .unwrap();
    assert_eq!(explicit.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(explicit.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .as_ref(),
        expected
    );
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
    assert_eq!(
        app.clone()
            .oneshot(projection_request(Some("Bearer other-key"), None))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        app.oneshot(projection_request(None, None))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn projection_rows_wire_one_byte_short_fails_without_owned_residue() {
    let (_calibration_directory, calibration) = fixture(None);
    let calibrated = app(calibration.clone())
        .oneshot(projection_request(Some("Bearer reader-key"), None))
        .await
        .unwrap();
    assert_eq!(calibrated.status(), StatusCode::OK);
    let exact_admission = calibration.metrics().unwrap().query_wire_memory.peak;
    assert!(exact_admission > 1);
    drop(calibrated);
    assert_eq!(calibration.metrics().unwrap().query_wire_memory.used, 0);

    let (_directory, database) = fixture(Some(exact_admission - 1));
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let rejected = app(database.clone())
        .oneshot(projection_request(Some("Bearer reader-key"), None))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap();
    let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["code"], "QUERY_WIRE_MEMORY");
    assert_eq!(error["retryable"], true);
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_wire_memory_rejections, 1);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
    assert_eq!(
        metrics.resource_governor.retained_memory.used,
        retained_before
    );
}

#[tokio::test]
async fn semantic_data_pages_publish_frozen_private_owned_envelopes() {
    let (_directory, database) = fixture(None);
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let app = app(database.clone());
    for (uri, projection) in [
        (
            "/v1/semantic/documents/employee-1/derived/pages?limit=1&maximum_examined=64&maximum_output_bytes=4096&deadline_ms=30000",
            false,
        ),
        (
            "/v1/projections/people-view/rows/pages?limit=1&maximum_examined=64&maximum_output_bytes=4096&deadline_ms=30000",
            true,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(page_request(uri, Some("Bearer reader-key")))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
        let declared = response.headers()[CONTENT_LENGTH]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let active = database.metrics().unwrap().query_wire_memory.used;
        assert!(active > 0);
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(body.len(), declared);
        let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(value["rows"].as_array().unwrap().len(), 1);
        assert!(value["snapshot_seq"].as_u64().unwrap() > 0);
        assert!(value["examined"].as_u64().unwrap() > 0);
        assert!(value["continuation"].is_null());
        if projection {
            assert_eq!(value["generation"], 1);
            assert_eq!(
                value["rows"][0]["row"]["canonical_node_id"],
                "urn:employee:1"
            );
        } else {
            assert!(value.get("generation").is_none());
            assert_eq!(value["rows"][0]["statement"]["object"], "urn:type:Person");
        }
        drop(body);
        assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
        assert_eq!(
            database
                .metrics()
                .unwrap()
                .resource_governor
                .retained_memory
                .used,
            retained_before
        );
    }
}

#[tokio::test]
async fn semantic_page_auth_precedes_strict_query_parsing() {
    let (_directory, database) = fixture(None);
    let app = app(database);
    let invalid = "/v1/semantic/documents/employee-1/derived/pages?unknown=1";
    assert_eq!(
        app.clone()
            .oneshot(page_request(invalid, None))
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        app.clone()
            .oneshot(page_request(invalid, Some("Bearer reader-key")))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        app.clone()
            .oneshot(page_request(
                "/v1/projections/people-view/rows/pages?limit=1&limit=2",
                Some("Bearer reader-key"),
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let oversized = format!(
        "/v1/semantic/documents/employee-1/derived/pages?continuation={}",
        "x".repeat(MAX_SEMANTIC_PAGE_QUERY_BYTES)
    );
    assert_eq!(
        app.oneshot(page_request(&oversized, Some("Bearer reader-key")))
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
}

#[tokio::test]
async fn derived_page_cursor_freezes_snapshot_upper_and_authorized_identity() {
    let (_directory, database) = fixture(None);
    let current = database
        .semantic_document("tenant-a", "employee-1", None)
        .unwrap();
    database
        .upsert_semantic_document(
            "tenant-a",
            "semantic-page-second-document",
            &SemanticDocumentWriteRequest {
                id: Some("employee-2".into()),
                context_hash: current.context_hash.clone(),
                document: serde_json::json!({
                    "@id": "urn:employee:2",
                    "@type": "Employee"
                }),
                ontology_id: Some("people".into()),
                projection_set_id: Some("people-view".into()),
                expected_version: None,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let app = app(database.clone());
    let first = app
        .clone()
        .oneshot(page_request(
            "/v1/semantic/documents/employee-1/derived/pages?limit=1&maximum_examined=1&maximum_output_bytes=4096&deadline_ms=30000",
            Some("Bearer reader-key"),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first = to_bytes(first.into_body(), 1024 * 1024).await.unwrap();
    let first: serde_json::Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);
    assert_eq!(first["examined"], 1);
    let snapshot = first["snapshot_seq"].as_u64().unwrap();
    let continuation = first["continuation"].as_str().unwrap();

    for (path, authorization) in [
        (
            format!(
                "/v1/semantic/documents/employee-2/derived/pages?limit=1&maximum_examined=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
            ),
            "Bearer reader-key",
        ),
        (
            format!(
                "/v1/semantic/documents/employee-1/derived/pages?limit=1&maximum_examined=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
            ),
            "Bearer peer-key",
        ),
        (
            format!(
                "/v1/projections/people-view/rows/pages?limit=1&maximum_examined=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
            ),
            "Bearer reader-key",
        ),
    ] {
        let rejected = app
            .clone()
            .oneshot(page_request(&path, Some(authorization)))
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        let body = to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
            "SEMANTIC_PAGE_CURSOR"
        );
    }

    database
        .upsert_semantic_document(
            "tenant-a",
            "semantic-page-update-document",
            &SemanticDocumentWriteRequest {
                id: Some("employee-1".into()),
                context_hash: current.context_hash,
                document: serde_json::json!({
                    "@id": "urn:employee:1",
                    "@type": "Employee",
                    "name": "updated"
                }),
                ontology_id: Some("people".into()),
                projection_set_id: Some("people-view".into()),
                expected_version: Some(1),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let resumed = app
        .oneshot(page_request(
            &format!(
                "/v1/semantic/documents/employee-1/derived/pages?limit=1&maximum_examined=1&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
            ),
            Some("Bearer reader-key"),
        ))
        .await
        .unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed = to_bytes(resumed.into_body(), 1024 * 1024).await.unwrap();
    let resumed: serde_json::Value = serde_json::from_slice(&resumed).unwrap();
    assert_eq!(resumed["snapshot_seq"], snapshot);
    assert!(resumed["rows"].as_array().unwrap().is_empty());
    assert!(resumed["continuation"].is_null());
}

#[tokio::test]
async fn projection_page_keeps_later_closed_row_visible_and_excludes_later_append() {
    let (_directory, database) = fixture(None);
    let context_hash = database
        .semantic_document("tenant-a", "employee-1", None)
        .unwrap()
        .context_hash;
    write_employee(
        &database,
        "semantic-projection-page-second",
        "employee-2",
        &context_hash,
        None,
    );
    let app = app(database.clone());
    let first = app
        .clone()
        .oneshot(page_request(
            "/v1/projections/people-view/rows/pages?limit=1&maximum_examined=64&maximum_output_bytes=4096&deadline_ms=30000",
            Some("Bearer reader-key"),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first = to_bytes(first.into_body(), 1024 * 1024).await.unwrap();
    let first: serde_json::Value = serde_json::from_slice(&first).unwrap();
    assert_eq!(first["rows"][0]["semantic_document_id"], "employee-1");
    let snapshot = first["snapshot_seq"].as_u64().unwrap();
    let continuation = first["continuation"].as_str().unwrap();

    write_employee(
        &database,
        "semantic-projection-page-update",
        "employee-2",
        &context_hash,
        Some(1),
    );
    database
        .register_projection_set(
            "tenant-a",
            "semantic-projection-page-generation-two",
            &ProjectionSetRegistrationRequest {
                projection_set_id: "people-view".into(),
                document: serde_json::json!({"rules": [{
                    "rule_id": "person-v2",
                    "target_type": "urn:type:Person",
                    "target_kind": "entity",
                    "fields": [{
                        "source": "@id",
                        "target": "id",
                        "datatype": "iri",
                        "cardinality": "one",
                        "required": true
                    }]
                }]}),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .build_projection_set(
            "tenant-a",
            "people-view",
            "semantic-projection-page-build-generation-two",
            &ProjectionSetBuildRequest {
                generation: 2,
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    database
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "semantic-projection-page-activate-generation-two",
            &ProjectionSetActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let resumed = app
        .oneshot(page_request(
            &format!(
                "/v1/projections/people-view/rows/pages?limit=1&maximum_examined=64&maximum_output_bytes=4096&deadline_ms=30000&continuation={continuation}"
            ),
            Some("Bearer reader-key"),
        ))
        .await
        .unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let resumed = to_bytes(resumed.into_body(), 1024 * 1024).await.unwrap();
    let resumed: serde_json::Value = serde_json::from_slice(&resumed).unwrap();
    assert_eq!(resumed["snapshot_seq"], snapshot);
    assert_eq!(resumed["generation"], 1);
    assert_eq!(resumed["rows"].as_array().unwrap().len(), 1);
    assert_eq!(resumed["rows"][0]["semantic_document_id"], "employee-2");
    assert_eq!(resumed["rows"][0]["semantic_document_version"], 1);
    assert!(resumed["continuation"].is_null());
}

#[tokio::test]
async fn semantic_page_wire_one_byte_short_releases_engine_and_wire_owners() {
    let uri = "/v1/semantic/documents/employee-1/derived/pages?limit=1&maximum_examined=64&maximum_output_bytes=4096&deadline_ms=30000";
    let (_calibration_directory, calibration) = fixture(None);
    let calibrated = app(calibration.clone())
        .oneshot(page_request(uri, Some("Bearer reader-key")))
        .await
        .unwrap();
    assert_eq!(calibrated.status(), StatusCode::OK);
    let exact_admission = calibration.metrics().unwrap().query_wire_memory.peak;
    assert!(exact_admission > 1);
    drop(calibrated);
    assert_eq!(calibration.metrics().unwrap().query_wire_memory.used, 0);

    let (_directory, database) = fixture(Some(exact_admission - 1));
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let rejected = app(database.clone())
        .oneshot(page_request(uri, Some("Bearer reader-key")))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(rejected.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["code"],
        "QUERY_WIRE_MEMORY"
    );
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_wire_memory_rejections, 1);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
    assert_eq!(
        metrics.resource_governor.retained_memory.used,
        retained_before
    );
}
