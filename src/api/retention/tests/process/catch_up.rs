use super::*;

const PREFIX: &str = "/v1/retention/catch-up";

async fn send(
    client: &Client,
    base: &str,
    path: &str,
    key: Option<&str>,
    body: serde_json::Value,
) -> serde_json::Value {
    let mut request = client
        .post(format!("{base}{path}"))
        .bearer_auth("process-catch-up")
        .json(&body);
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let operation = if path.starts_with(PREFIX) {
        "catch-up"
    } else {
        diagnostics::operation(path)
    };
    diagnostics::json(request.send().await, operation, 4096).await
}

async fn action(
    client: &Client,
    base: &str,
    suffix: &str,
    session: &serde_json::Value,
) -> serde_json::Value {
    send(
        client,
        base,
        &format!("{PREFIX}{suffix}"),
        None,
        serde_json::json!({"session":session["session"]}),
    )
    .await
}

#[tokio::test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_CATCH_UP_DAEMON"]
async fn actual_daemon_complete_sessions_prepared_switches_audit_cancel_and_term_receipt_recovery()
{
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_CATCH_UP_DAEMON")
            .expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let (root, db) = fixture(0);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let client = Client::builder()
        // This is a functional process contract, not a latency gate. Keep the
        // transport deadline beyond the longest 30-second service request so
        // the stable server response remains observable.
        .timeout(Duration::from_secs(35))
        .build()
        .unwrap();
    let keys = format!(
        "{KEYS},process-catch-up=system|subject=http-catch-up-subject|allow=retention.manage,other-catch-up=system|subject=other-catch-up|allow=retention.manage"
    );
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 111, &keys);
    daemon.ready(&client, &base).await;
    for suffix in [
        "",
        "/status",
        "/advance",
        "/activate",
        "/rollback",
        "/refresh",
        "/cancel",
    ] {
        diagnostics::expected_error(
            client
                .post(format!("{base}{PREFIX}{suffix}?unknown=true"))
                .bearer_auth("tenant-owner")
                .body("invalid")
                .send()
                .await,
            reqwest::StatusCode::FORBIDDEN,
        )
        .await;
    }
    let mut receipts = Vec::new();
    {
        let register = send(
            &client,
            &base,
            "/v1/retention/generations",
            Some("catch-register-1"),
            serde_json::json!({
                "provider":"retention.paged",
                "options":{"version":1},
                "deadline_ms":30_000
            }),
        )
        .await;
        assert_eq!(register["generation"], 1);
        send(
            &client,
            &base,
            "/v1/retention/generations/1/build",
            Some("catch-build-1"),
            serde_json::json!({}),
        )
        .await;
        let prepared = send(
            &client,
            &base,
            PREFIX,
            None,
            serde_json::json!({"generation":1}),
        )
        .await;
        assert_eq!(prepared["observation"]["state"], "ready");
        assert_eq!(prepared["observation"]["full_artifact"], true);
        assert_eq!(action(&client, &base, "/status", &prepared).await, prepared);
        assert_eq!(
            action(&client, &base, "/advance", &prepared).await,
            prepared
        );
        diagnostics::expected_error(
            client
                .post(format!("{base}{PREFIX}/cancel"))
                .bearer_auth("other-catch-up")
                .json(&serde_json::json!({"session":prepared["session"]}))
                .send()
                .await,
            reqwest::StatusCode::NOT_FOUND,
        )
        .await;
        // A real durable Integration suffix, not only a same-head heartbeat.
        let scratch = send(
            &client,
            &base,
            "/v1/retention/generations",
            Some("catch-register-2"),
            serde_json::json!({
                "provider":"retention.paged",
                "options":{"version":1},
                "deadline_ms":30_000
            }),
        )
        .await;
        assert_eq!(scratch["generation"], 2);
        let advanced = action(&client, &base, "/advance", &prepared).await;
        assert_eq!(advanced["session"], prepared["session"]);
        assert_eq!(
            advanced["observation"]["observed_head"].as_u64().unwrap(),
            prepared["observation"]["observed_head"].as_u64().unwrap() + 1
        );
        let receipt = send(
            &client,
            &base,
            &format!("{PREFIX}/activate"),
            Some("catch-activate-1"),
            serde_json::json!({"session":prepared["session"],"expected_active":null}),
        )
        .await;
        assert_eq!(receipt["generation"], 1);
        assert_eq!(receipt["state"], "active");
        receipts.push(receipt);
    }
    // Generation 2 was registered while the first real candidate stayed pinned.
    send(
        &client,
        &base,
        "/v1/retention/generations/2/build",
        Some("catch-build-2"),
        serde_json::json!({}),
    )
    .await;
    let prepared = send(
        &client,
        &base,
        PREFIX,
        None,
        serde_json::json!({"generation":2}),
    )
    .await;
    receipts.push(
        send(
            &client,
            &base,
            &format!("{PREFIX}/activate"),
            Some("catch-activate-2"),
            serde_json::json!({"session":prepared["session"],"expected_active":1}),
        )
        .await,
    );
    let retired = send(
        &client,
        &base,
        PREFIX,
        None,
        serde_json::json!({"generation":1}),
    )
    .await;
    assert_eq!(retired["observation"]["state"], "retired");
    for body in [
        format!(
            r#"{{"session":{},"session":{}}}"#,
            retired["session"], retired["session"]
        ),
        format!(r#"{{"session":{},"limits":{{}}}}"#, retired["session"]),
    ] {
        diagnostics::expected_error(
            client
                .post(format!("{base}{PREFIX}/advance"))
                .bearer_auth("process-catch-up")
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await,
            reqwest::StatusCode::BAD_REQUEST,
        )
        .await;
    }
    receipts.push(
        send(
            &client,
            &base,
            &format!("{PREFIX}/rollback"),
            Some("catch-rollback"),
            serde_json::json!({"session":retired["session"],"expected_active":2}),
        )
        .await,
    );
    let health = read(&client, &base, "/v1/retention/health").await;
    let active = send(
        &client,
        &base,
        PREFIX,
        None,
        serde_json::json!({"generation":1}),
    )
    .await;
    assert_eq!(
        action(&client, &base, "/refresh", &active).await["observed_head"],
        receipts[2]["commit_seq"]
    );
    assert_eq!(read(&client, &base, "/v1/retention/health").await, health);
    let pending = send(
        &client,
        &base,
        PREFIX,
        None,
        serde_json::json!({"generation":2}),
    )
    .await;
    assert_eq!(
        action(&client, &base, "/cancel", &pending).await["released"],
        true
    );
    let audits: Vec<crate::model::AuditEvent> = serde_json::from_value(
        diagnostics::ordinary_json(
            client
                .get(format!("{base}/v1/audit"))
                .bearer_auth("owner-key")
                .send()
                .await,
            "audit",
            131072,
        )
        .await,
    )
    .unwrap();
    let switch_audits: Vec<_> = audits
        .iter()
        .filter(|audit| {
            matches!(
                audit.action.as_str(),
                "retention.generation.activate" | "retention.generation.rollback"
            )
        })
        .collect();
    assert_eq!(switch_audits.len(), 3);
    for receipt in &receipts {
        let audit = switch_audits
            .iter()
            .find(|audit| audit.commit_seq == receipt["commit_seq"].as_u64().unwrap())
            .unwrap();
        assert_eq!(audit.subject, "http-catch-up-subject");
        assert_eq!(audit.commit_seq, receipt["commit_seq"].as_u64().unwrap());
    }
    // Leave a real session live at TERM. Its original finite TTL is never renewed.
    let old = send(
        &client,
        &base,
        PREFIX,
        None,
        serde_json::json!({"generation":2}),
    )
    .await;
    daemon.stop().await;
    drop(daemon);
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 112, &keys);
    daemon.ready(&client, &base).await;
    diagnostics::expected_error(
        client
            .post(format!("{base}{PREFIX}/status"))
            .bearer_auth("process-catch-up")
            .json(&serde_json::json!({"session":old["session"]}))
            .send()
            .await,
        reqwest::StatusCode::NOT_FOUND,
    )
    .await;
    for (index, generation, action_name, key, expected_active) in [
        (0, 1, "activate", "catch-activate-1", None),
        (1, 2, "activate", "catch-activate-2", Some(1)),
        (2, 1, "rollback", "catch-rollback", Some(2)),
    ] {
        let mut expected = receipts[index].clone();
        expected["idempotent_replay"] = true.into();
        assert_eq!(
            send(
                &client,
                &base,
                &format!("/v1/retention/generations/{generation}/{action_name}"),
                Some(key),
                serde_json::json!({"expected_active":expected_active})
            )
            .await,
            expected
        );
    }
    assert_eq!(
        read(&client, &base, "/v1/retention/health").await["catalog_active_generation"],
        1
    );
    daemon.stop().await;
    drop(daemon);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(
        db.metrics().unwrap().commit_seq,
        receipts[2]["commit_seq"].as_u64().unwrap()
    );
    db.verify().unwrap();
}
