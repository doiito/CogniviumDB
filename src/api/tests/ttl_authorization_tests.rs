use super::*;

#[tokio::test]
async fn observation_ttl_requires_knowledge_manage_before_body_parsing() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = DatabaseConfig::new(dir.path());
    config.observation_quarantine.review_ttl = Some(std::time::Duration::from_secs(1));
    let db = Arc::new(Database::open(config).unwrap());
    let observation: ObservationInput = serde_json::from_str(
        r#"{"subject":"e:a","predicate":"p","object":{"type":"string","value":"v"},"confidence":0.7,"evidence":{"artifact_uri":"urn:a","content_hash":"sha256:a","locator":"line:1","trust":0.9}}"#,
    )
    .unwrap();
    let staged = db.ingest("tenant-a", "ttl-http", observation).unwrap();
    assert_eq!(staged.status, ObservationStatus::ReviewRequired);
    // Parallel fault/process-exit suites can delay the durable ingest by more
    // than the TTL. Start the margin after ingest returns so the cutoff never
    // predates the record.
    let wait_target = now_millis() + 1_100;
    while now_millis() < wait_target {
        tokio::task::yield_now().await;
    }
    let cutoff = now_millis();
    let app = router(
        db.clone(),
        ApiKeys::parse(
            "manager-key=tenant-a|allow=knowledge.manage,writer-key=tenant-a|allow=knowledge.write",
        )
        .unwrap(),
        4_096,
    );
    let denied = Request::builder()
        .method("POST")
        .uri("/v1/knowledge/observations/maintenance/reap-expired")
        .header("content-type", "application/json")
        .header("authorization", "Bearer writer-key")
        .body(Body::from("invalid body that must not be parsed"))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(denied).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let budget_refusal = Request::builder()
        .method("POST")
        .uri("/v1/knowledge/observations/maintenance/reap-expired")
        .header("content-type", "application/json")
        .header("authorization", "Bearer manager-key")
        .body(Body::from(format!(
            "{{\"cutoff\":{cutoff},\"max_items\":1,\"max_schedule_materialized_bytes\":1}}"
        )))
        .unwrap();
    let refused = app.clone().oneshot(budget_refusal).await.unwrap();
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(refused.into_body(), 16_384).await.unwrap()).unwrap();
    assert_eq!(error["code"], "OBSERVATION_EXPIRY_LIMIT");
    assert_eq!(error["retryable"], true);
    assert_eq!(db.metrics().unwrap().commit_seq, staged.commit_seq);
    let allowed = Request::builder()
        .method("POST")
        .uri("/v1/knowledge/observations/maintenance/reap-expired")
        .header("content-type", "application/json")
        .header("authorization", "Bearer manager-key")
        .body(Body::from(format!(
            "{{\"cutoff\":{cutoff},\"max_items\":1}}"
        )))
        .unwrap();
    let response = app.oneshot(allowed).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 16_384).await.unwrap();
    let response: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(response["scanned"], 1);
    assert_eq!(response["reaped"], 1);
    assert_eq!(db.metrics().unwrap().observation_ttl_reaper_reaped_total, 1);
}
