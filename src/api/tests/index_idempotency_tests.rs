use super::*;

fn index_request(
    uri: &'static str,
    idempotency_key: &'static str,
    body: &'static str,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header("authorization", "Bearer admin-key")
        .header("idempotency-key", idempotency_key)
        .body(Body::from(body))
        .unwrap()
}

#[tokio::test]
async fn index_admin_idempotency_rejects_request_drift_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(dir.path())).unwrap());
    let app = router(
        db.clone(),
        ApiKeys::parse("admin-key=system|roles=operator|allow=index.manage").unwrap(),
        1024 * 1024,
    );
    let build_uri = "/v1/indexes/generations";
    let build_key = "http-build-exact-request";
    let build_body =
        r#"{"index_id":"resource-current","provider":"builtin.scalar","config":{"mode":"soak"}}"#;
    assert_eq!(
        app.clone()
            .oneshot(index_request(build_uri, build_key, build_body))
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    let replay = app
        .clone()
        .oneshot(index_request(build_uri, build_key, build_body))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    let replay_body = to_bytes(replay.into_body(), 1024 * 1024).await.unwrap();
    let replay_value: serde_json::Value = serde_json::from_slice(&replay_body).unwrap();
    assert_eq!(replay_value["idempotent_replay"], true);
    let head_after_build = db.metrics().unwrap().commit_seq;

    let drift = app
        .clone()
        .oneshot(index_request(
            build_uri,
            build_key,
            r#"{"index_id":"resource-current","provider":"builtin.scalar","config":{"mode":"drift"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(drift.status(), StatusCode::CONFLICT);
    let drift_body = to_bytes(drift.into_body(), 1024 * 1024).await.unwrap();
    let drift_value: serde_json::Value = serde_json::from_slice(&drift_body).unwrap();
    assert_eq!(drift_value["code"], "CONFLICT");
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_build);

    let activate_uri = "/v1/indexes/resource-current/activate";
    let activate_key = "http-activate-exact-request";
    let activation = r#"{"generation":2,"expected_active_generation":1}"#;
    assert_eq!(
        app.clone()
            .oneshot(index_request(activate_uri, activate_key, activation))
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let replay = app
        .clone()
        .oneshot(index_request(activate_uri, activate_key, activation))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let replay_body = to_bytes(replay.into_body(), 1024 * 1024).await.unwrap();
    let replay_value: serde_json::Value = serde_json::from_slice(&replay_body).unwrap();
    assert_eq!(replay_value["idempotent_replay"], true);
    let head_after_activation = db.metrics().unwrap().commit_seq;

    let drift = app
        .oneshot(index_request(
            activate_uri,
            activate_key,
            r#"{"generation":2}"#,
        ))
        .await
        .unwrap();
    assert_eq!(drift.status(), StatusCode::CONFLICT);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_activation);
}
