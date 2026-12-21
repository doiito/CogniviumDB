use super::*;

#[tokio::test]
async fn request_context_constraints_and_authorization_metrics_are_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let app = router(
        db,
        ApiKeys::parse(
            "query-key=tenant-a|subject=query-agent|roles=reader+operator|allow=query.execute+knowledge.read+metrics.read|purposes=rag|workspaces=prod|resources=query+knowledge+metrics",
        )
        .unwrap(),
        1_024 * 1_024,
    );

    let denied = Request::builder()
        .uri("/v1/knowledge/claims/current")
        .header("authorization", "Bearer query-key")
        .header(PURPOSE_HEADER, "rag")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(denied).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );

    let allowed = Request::builder()
        .uri("/v1/knowledge/claims/current")
        .header("authorization", "Bearer query-key")
        .header(PURPOSE_HEADER, "rag")
        .header(WORKSPACE_HEADER, "prod")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        app.clone().oneshot(allowed).await.unwrap().status(),
        StatusCode::OK
    );

    let metrics = Request::builder()
        .uri("/metrics")
        .header("authorization", "Bearer query-key")
        .header(PURPOSE_HEADER, "rag")
        .header(WORKSPACE_HEADER, "prod")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(metrics).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["authorization"]["attempts"], 3);
    assert_eq!(value["authorization"]["authorized"], 2);
    assert_eq!(value["authorization"]["forbidden"], 1);
    assert_eq!(value["authorization"]["constraintDenied"], 1);
    assert_eq!(value["authorization"]["configurationGeneration"], 1);
    assert_eq!(value["query_egress_handoffs_total"], 0);
    assert_eq!(value["query_egress_handoff_bytes_total"], 0);
    assert_eq!(value["query_egress_continuations_total"], 0);
    assert_eq!(value["query_operations"]["slow_query_millis"], 1_000);
    let cleanup = &value["index_artifact_staging_cleanup"];
    assert_eq!(cleanup["reclamation"]["attempts"], 0);
    assert_eq!(cleanup["drop_guard"]["failures"], 0);
    let capacity = &value["resource_governor"]["device_io"]["capacity"];
    assert!(capacity["last_pressure"].is_string());
    assert!(capacity.get("last_headroom_bytes").is_some());
    assert_eq!(capacity["low_headroom_admissions"], 0);
    assert_eq!(value["query_operations"]["query"]["active"], 0);
    assert_eq!(value["query_operations"]["hybrid"]["started_total"], 0);
    assert_eq!(
        value["query_operations"].get("sql").is_some(),
        cfg!(feature = "sql")
    );
    assert!(value["learned_sparse_inference"].is_null());
}
