use super::*;

async fn post(
    client: &Client,
    base: &str,
    path: &str,
    key: &str,
    body: &'static str,
) -> serde_json::Value {
    let response = client
        .post(format!("{base}{path}"))
        .bearer_auth("process-builder")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()[crate::api::PROTOCOL_VERSION_HEADER], "1");
    let length = response.content_length().unwrap();
    assert!(length <= 2048);
    let bytes = response.bytes().await.unwrap();
    assert_eq!(bytes.len() as u64, length);
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_BUILD_DAEMON"]
async fn actual_daemon_builds_ready_audits_and_replays_original_receipt_after_failure_and_term_restart()
 {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_BUILD_DAEMON").expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let (root, db) = fixture(0);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys =
        format!("{KEYS},process-builder=system|subject=http-build-subject|allow=retention.manage");
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 41, &keys);
    daemon.ready(&client, &base).await;
    let registered = post(
        &client,
        &base,
        "/v1/retention/generations",
        "register",
        r#"{"provider":"retention.paged","options":{"version":1}}"#,
    )
    .await;
    assert_eq!(registered["commit_seq"], 2);
    let ready = post(
        &client,
        &base,
        "/v1/retention/generations/1/build",
        "ready",
        "{}",
    )
    .await;
    assert_eq!(ready["state"], "ready");
    assert_eq!(ready["commit_seq"], 3);
    let metadata = read(&client, &base, "/v1/retention/generations/1").await;
    assert_eq!(metadata["base_seq"], 1);
    assert_eq!(metadata["delta_seq"], 1);
    assert!(metadata["artifact_bytes"].as_u64().unwrap() > 0);
    assert_eq!(
        read(&client, &base, "/v1/retention/health").await["ready"],
        1
    );
    post(
        &client,
        &base,
        "/v1/retention/generations/1/fail",
        "fail",
        r#"{"failure_code":"BUILD_FAILED"}"#,
    )
    .await;
    let response = client
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = response.json().await.unwrap();
    let entry = audit.iter().find(|a| a.commit_seq == 3).unwrap();
    assert_eq!(entry.subject, "http-build-subject");
    assert_eq!(entry.action, "retention.generation.ready");
    let mut expected = ready;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        post(
            &client,
            &base,
            "/v1/retention/generations/1/build",
            "ready",
            "{}"
        )
        .await,
        expected
    );
    daemon.stop().await;
    drop(daemon);
    let mut reopened = Daemon::start_with_keys(&program, root.path(), address, 42, &keys);
    reopened.ready(&client, &base).await;
    assert_eq!(
        post(
            &client,
            &base,
            "/v1/retention/generations/1/build",
            "ready",
            "{}"
        )
        .await,
        expected
    );
    assert_eq!(
        read(&client, &base, "/v1/retention/health").await["failed"],
        1
    );
    reopened.stop().await;
    drop(reopened);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
    db.verify().unwrap();
}
