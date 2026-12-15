use super::*;

fn keys() -> ApiKeys {
    ApiKeys::parse(
        "writer-a=tenant-a|subject=agent-a|allow=resource.write|purposes=alpha+beta|policy_generation=7,writer-b=tenant-a|subject=agent-b|allow=resource.write|purposes=alpha+beta|policy_generation=7",
    )
    .unwrap()
}

fn body(iri: &str) -> serde_json::Value {
    serde_json::json!({
        "id": "resource-one",
        "payload": {"kind": "resource", "iri": iri, "types": ["test"], "scope": "test"},
        "attributes": {"owner": "spoofed-owner"}
    })
}

fn write_request(credential: &str, purpose: &str, value: serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {credential}"))
        .header("x-cognivium-purpose", purpose)
        .header("idempotency-key", "resource-write-identity")
        .body(Body::from(serde_json::to_vec(&value).unwrap()))
        .unwrap()
}

fn delete_request(credential: &str, purpose: &str) -> Request<Body> {
    Request::builder()
        .method("DELETE")
        .uri("/v1/resources/resource-one")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {credential}"))
        .header("x-cognivium-purpose", purpose)
        .header("idempotency-key", "resource-delete-identity")
        .body(Body::from(r#"{"expected_version":1,"reason":"cleanup"}"#))
        .unwrap()
}

async fn write(
    app: &Router,
    credential: &str,
    purpose: &str,
    value: serde_json::Value,
) -> (StatusCode, Option<ManagedWriteResponse>) {
    let response = app
        .clone()
        .oneshot(write_request(credential, purpose, value))
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 16 * 1024).await.unwrap();
    let receipt = (status == StatusCode::CREATED)
        .then(|| serde_json::from_slice::<ManagedWriteResponse>(&body).unwrap());
    (status, receipt)
}

#[tokio::test]
async fn authenticated_resource_writer_is_audited_and_exact_replay_survives_restart() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(db.clone(), keys(), 16 * 1024);
    let original = body("urn:resource:one");

    let (status, receipt) = write(&app, "writer-a", "alpha", original.clone()).await;
    assert_eq!(status, StatusCode::CREATED);
    let receipt = receipt.unwrap();
    assert!(!receipt.idempotent_replay);
    let head = db.metrics().unwrap().commit_seq;
    assert_eq!(head, receipt.commit_seq);
    let audits = db.audit("tenant-a", 0, 10).unwrap();
    assert_eq!(audits.len(), 1);
    assert_eq!(audits[0].subject, "agent-a");
    assert_ne!(audits[0].subject, "spoofed-owner");

    let (status, replay) = write(&app, "writer-a", "alpha", original.clone()).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(replay.unwrap().idempotent_replay);
    for (credential, purpose, value) in [
        ("writer-b", "alpha", original.clone()),
        ("writer-a", "beta", original.clone()),
        ("writer-a", "alpha", body("urn:resource:changed")),
    ] {
        let (status, _) = write(&app, credential, purpose, value).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(db.metrics().unwrap().commit_seq, head);
    }

    drop(app);
    drop(db);
    let reopened = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(reopened.clone(), keys(), 16 * 1024);
    let (status, replay) = write(&app, "writer-a", "alpha", original).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(replay.unwrap().idempotent_replay);
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    assert_eq!(
        reopened.audit("tenant-a", 0, 10).unwrap()[0].subject,
        "agent-a"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_failure_and_same_snapshot_recovery_before_wal_rejects_old_write() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let controller = Arc::new(ReloadableAuthorizer::new(keys().authorizer()).unwrap());
    let app = router_with_authorizer(db.clone(), controller.clone(), 16 * 1024);
    let original = body("urn:resource:one");
    let retained_before = db.metrics().unwrap().resource_governor.retained_memory.used;
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let pending_app = app.clone();
    let pending_body = original.clone();
    let pending = tokio::spawn(async move {
        pending_app
            .oneshot(write_request("writer-a", "alpha", pending_body))
            .await
            .unwrap()
    });
    tokio::task::spawn_blocking(move || {
        entered
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        db.metrics().unwrap().resource_governor.retained_memory.used >= retained_before + 64 * 1024
    );
    assert!(controller.mark_unavailable());
    assert!(controller.recover_same_snapshot());
    release.send(()).unwrap();
    let rejected = pending.await.unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, 0);
    assert!(db.audit("tenant-a", 0, 10).unwrap().is_empty());
    assert_eq!(
        db.metrics().unwrap().resource_governor.retained_memory.used,
        retained_before
    );

    let (status, receipt) = write(&app, "writer-a", "alpha", original).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(!receipt.unwrap().idempotent_replay);
    assert_eq!(db.metrics().unwrap().commit_seq, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_failure_before_wal_rejects_resource_delete_and_keeps_key_available() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let controller = Arc::new(ReloadableAuthorizer::new(keys().authorizer()).unwrap());
    let app = router_with_authorizer(db.clone(), controller.clone(), 16 * 1024);
    let (status, _) = write(&app, "writer-a", "alpha", body("urn:resource:one")).await;
    assert_eq!(status, StatusCode::CREATED);
    let head = db.metrics().unwrap().commit_seq;
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let pending_app = app.clone();
    let pending = tokio::spawn(async move {
        pending_app
            .oneshot(delete_request("writer-a", "alpha"))
            .await
            .unwrap()
    });
    tokio::task::spawn_blocking(move || {
        entered
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap()
    })
    .await
    .unwrap();
    assert!(controller.mark_unavailable());
    assert!(controller.recover_same_snapshot());
    release.send(()).unwrap();
    assert_eq!(pending.await.unwrap().status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert!(
        !db.resource("tenant-a", "resource-one", None)
            .unwrap()
            .deleted
    );

    let response = app
        .clone()
        .oneshot(delete_request("writer-a", "alpha"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(response.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(!receipt.idempotent_replay);
    assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
    assert_eq!(
        db.audit("tenant-a", head, 10).unwrap()[0].subject,
        "agent-a"
    );
    let replay = app
        .clone()
        .oneshot(delete_request("writer-a", "alpha"))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let receipt: ManagedWriteResponse =
        serde_json::from_slice(&to_bytes(replay.into_body(), 16 * 1024).await.unwrap()).unwrap();
    assert!(receipt.idempotent_replay);
    for (credential, purpose) in [("writer-b", "alpha"), ("writer-a", "beta")] {
        let response = app
            .clone()
            .oneshot(delete_request(credential, purpose))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(db.metrics().unwrap().commit_seq, head + 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nominal_credential_expiry_during_prepare_rejects_resource_write() {
    let directory = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let expires = authorization::current_time_millis() + 3_000;
    let keys = ApiKeys::parse(&format!(
        "expiry-key=tenant-a|subject=short-lived|allow=resource.write|policy_generation=7|expires_at_ms={expires}"
    ))
    .unwrap();
    let app = router(db.clone(), keys, 16 * 1024);
    let (entered, release) = db.arm_integration_storage_prepared_pause();
    let pending = tokio::spawn(async move {
        app.oneshot(write_request(
            "expiry-key",
            "alpha",
            body("urn:resource:exp"),
        ))
        .await
        .unwrap()
    });
    tokio::task::spawn_blocking(move || {
        entered
            .recv_timeout(std::time::Duration::from_secs(30))
            .unwrap()
    })
    .await
    .unwrap();
    let wait_ms = expires
        .saturating_sub(authorization::current_time_millis())
        .saturating_add(50);
    tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
    release.send(()).unwrap();
    assert_eq!(pending.await.unwrap().status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(db.metrics().unwrap().commit_seq, 0);
}
