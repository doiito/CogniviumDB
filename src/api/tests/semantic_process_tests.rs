use super::*;

fn fixture(
    query_wire_limit: Option<usize>,
) -> (tempfile::TempDir, Arc<Database>, SemanticProcessRequest) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    if let Some(limit) = query_wire_limit {
        config.resources.query_wire_memory_hard_bytes = limit;
    }
    let database = Arc::new(Database::open(config).unwrap());
    let context_hash = database
        .register_context(
            "tenant-a",
            "semantic-process-http-context",
            &ContextRegistrationRequest {
                context_id: "urn:cognivium:semantic-process:http:v1".into(),
                document: serde_json::json!({
                    "@context": {"name": "https://schema.example/name"}
                }),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap()
        .resource_id;
    let request = SemanticProcessRequest {
        context_hash,
        document: serde_json::json!({
            "@id": "urn:document:http-owned-response",
            "name": "Alice"
        }),
        deadline_ms: 30_000,
    };
    (directory, database, request)
}

fn app(database: Arc<Database>) -> Router {
    router(
        database,
        ApiKeys::parse("semantic-key=tenant-a|roles=writer").unwrap(),
        1024 * 1024,
    )
}

fn http_request(request: &SemanticProcessRequest) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/semantic/process")
        .header("content-type", "application/json")
        .header("authorization", "Bearer semantic-key")
        .body(Body::from(serde_json::to_vec(request).unwrap()))
        .unwrap()
}

#[tokio::test]
async fn semantic_process_preserves_exact_owned_private_json_wire() {
    let (_directory, database, request) = fixture(None);
    let expected = serde_json::to_vec(
        &database
            .process_semantic_document("tenant-a", &request)
            .unwrap(),
    )
    .unwrap();
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;

    let response = app(database.clone())
        .oneshot(http_request(&request))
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
}

#[tokio::test]
async fn semantic_process_wire_one_byte_short_fails_without_owned_residue() {
    let (_calibration_directory, calibration, request) = fixture(None);
    let calibrated = app(calibration.clone())
        .oneshot(http_request(&request))
        .await
        .unwrap();
    assert_eq!(calibrated.status(), StatusCode::OK);
    let exact_admission = calibration.metrics().unwrap().query_wire_memory.peak;
    assert!(exact_admission > 1);
    drop(calibrated);
    assert_eq!(calibration.metrics().unwrap().query_wire_memory.used, 0);

    let (_directory, database, request) = fixture(Some(exact_admission - 1));
    let retained_before = database
        .metrics()
        .unwrap()
        .resource_governor
        .retained_memory
        .used;
    let rejected = app(database.clone())
        .oneshot(http_request(&request))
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
