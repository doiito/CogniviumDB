use super::*;

fn schema_app(database: Arc<Database>) -> Router {
    router(
        database,
        ApiKeys::parse("schema-key=tenant-a|roles=reader").unwrap(),
        1024 * 1024,
    )
}

fn contexts_request() -> Request<Body> {
    Request::builder()
        .uri("/v1/schema/contexts")
        .header("authorization", "Bearer schema-key")
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn schema_list_body_is_exact_and_owns_wire_memory_until_last_bytes_drop() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    database
        .register_context(
            "tenant-a",
            "schema-list-wire-context",
            &ContextRegistrationRequest {
                context_id: "schema-list-wire".into(),
                document: serde_json::json!({"@context": {
                    "label": {"@id": "urn:schema-list-wire:label"}
                }}),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    let expected = serde_json::to_vec(&database.contexts("tenant-a").unwrap()).unwrap();
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);

    let response = schema_app(database.clone())
        .oneshot(contexts_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let declared: usize = response.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let active = database.metrics().unwrap().query_wire_memory.used;
    assert!(active > 0);

    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(body.len(), declared);
    assert_eq!(body.as_ref(), expected);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, active);
    drop(body);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);
}

#[tokio::test]
async fn schema_list_wire_rejection_does_not_publish_a_success_response() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.resources.query_wire_memory_hard_bytes = 1;
    let database = Arc::new(Database::open(config).unwrap());
    let response = schema_app(database.clone())
        .oneshot(contexts_request())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let envelope: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(envelope["code"], "QUERY_WIRE_MEMORY");
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_wire_memory_rejections, 1);
    assert_eq!(metrics.query_wire_encoded_responses_total, 0);
}
