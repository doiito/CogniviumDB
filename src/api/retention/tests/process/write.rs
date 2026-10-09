//! Real daemon writes and restart; no private generation insertion.
use super::*;

async fn post(client: &Client, base: &str, path: &str, key: &str, body: &str) -> serde_json::Value {
    let response = client
        .post(format!("{base}{path}"))
        .bearer_auth("process-admin")
        .header("idempotency-key", key)
        .header("content-type", "application/json")
        .body(body.to_owned())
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
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_WRITE_DAEMON"]
async fn actual_daemon_register_fail_authorization_audit_and_restart_replay() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_WRITE_DAEMON").expect("explicit source-bound daemon"),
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
    let keys = format!("{KEYS},process-admin=system|subject=process-admin-subject|roles=owner");
    let mut first = Daemon::start_with_keys(&program, root.path(), address, 31, &keys);
    first.ready(&client, &base).await;
    for credential in [
        "reader-key",
        "writer-key",
        "index-key",
        "operator-key",
        "replica-key",
        "tenant-owner",
        "read-key",
    ] {
        let response = client
            .post(format!("{base}/v1/retention/generations/not-u64/fail"))
            .bearer_auth(credential)
            .body("invalid")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FORBIDDEN);
    }
    let registered = post(
        &client,
        &base,
        "/v1/retention/generations",
        "process-register",
        r#"{"provider":"retention.paged","options":{"version":1}}"#,
    )
    .await;
    assert_eq!(registered["generation"], 1);
    assert_eq!(registered["state"], "building");
    assert_eq!(registered["commit_seq"], 2);
    let metadata = read(&client, &base, "/v1/retention/generations/1").await;
    assert_eq!(metadata["target_seq"], 1);
    assert_eq!(metadata["artifact_bytes"], serde_json::Value::Null);
    let failed = post(
        &client,
        &base,
        "/v1/retention/generations/1/fail",
        "process-fail",
        r#"{"failure_code":"BUILD_FAILED"}"#,
    )
    .await;
    assert_eq!(failed["state"], "failed");
    assert_eq!(failed["commit_seq"], 3);
    let audit = client
        .get(format!("{base}/v1/audit"))
        .bearer_auth("process-admin")
        .send()
        .await
        .unwrap();
    assert_eq!(audit.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = audit.json().await.unwrap();
    for (seq, action) in [
        (2, "retention.generation.register"),
        (3, "retention.generation.fail"),
    ] {
        let entry = audit.iter().find(|entry| entry.commit_seq == seq).unwrap();
        assert_eq!(entry.subject, "process-admin-subject");
        assert_eq!(entry.action, action);
    }
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&program, root.path(), address, 32, &keys);
    second.ready(&client, &base).await;
    let mut expected = registered;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        post(
            &client,
            &base,
            "/v1/retention/generations",
            "process-register",
            r#"{"options":{"tree":{},"version":1,"data":{}},"provider":"retention.paged"}"#
        )
        .await,
        expected
    );
    let mut expected = failed;
    expected["idempotent_replay"] = true.into();
    assert_eq!(
        post(
            &client,
            &base,
            "/v1/retention/generations/1/fail",
            "process-fail",
            r#"{"failure_code":"BUILD_FAILED"}"#
        )
        .await,
        expected
    );
    assert_eq!(
        read(&client, &base, "/v1/retention/health").await["failed"],
        1
    );
    second.stop().await;
    drop(second);
    let db = crate::Database::open(crate::DatabaseConfig::new(root.path())).unwrap();
    // Public verification after both TERM/restart cycles proves no duplicate commit.
    assert_eq!(db.metrics().unwrap().commit_seq, 3);
    db.verify().unwrap();
}
