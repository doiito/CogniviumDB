use super::*;

async fn post(client: &Client, base: &str, path: &str, key: &str, body: &str) -> serde_json::Value {
    let response = client
        .post(format!("{base}{path}"))
        .bearer_auth("process-switch")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(body.to_owned())
        .send()
        .await;
    diagnostics::json(response, diagnostics::operation(path), 2048).await
}

#[tokio::test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_SWITCH_DAEMON"]
async fn actual_daemon_two_generation_activate_rollback_audit_and_original_replays_after_term_restart()
 {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_SWITCH_DAEMON")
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
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys =
        format!("{KEYS},process-switch=system|subject=http-switch-subject|allow=retention.manage");
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 81, &keys);
    daemon.ready(&client, &base).await;
    for action in ["activate", "rollback"] {
        for credential in [
            "legacy-key",
            "reader-key",
            "writer-key",
            "index-key",
            "operator-key",
            "replica-key",
            "read-key",
            "tenant-owner",
        ] {
            let response = client
                .post(format!(
                    "{base}/v1/retention/generations/not-u64/{action}?tenant=system"
                ))
                .bearer_auth(credential)
                .body("invalid")
                .send()
                .await;
            let error = diagnostics::expected_error(response, reqwest::StatusCode::FORBIDDEN).await;
            assert!(error.contains("FORBIDDEN"));
        }
    }
    let mut receipts = Vec::new();
    for generation in 1..=2 {
        let register = post(
            &client,
            &base,
            "/v1/retention/generations",
            &format!("register-{generation}"),
            r#"{"provider":"retention.paged","options":{"version":1}}"#,
        )
        .await;
        assert_eq!(register["generation"], generation);
        post(
            &client,
            &base,
            &format!("/v1/retention/generations/{generation}/build"),
            &format!("build-{generation}"),
            "{}",
        )
        .await;
        if generation == 2 {
            let response = client
                .post(format!("{base}/v1/retention/generations/2/activate"))
                .bearer_auth("process-switch")
                .header("content-type", "application/json")
                .header("idempotency-key", "activate-2")
                .body(r#"{"expected_active":null}"#)
                .send()
                .await;
            assert!(
                diagnostics::expected_error(response, reqwest::StatusCode::CONFLICT)
                    .await
                    .contains("RETENTION_SWITCH_CAS")
            );
        }
        let body = if generation == 1 {
            r#"{"expected_active":null}"#
        } else {
            r#"{"expected_active":1}"#
        };
        let receipt = post(
            &client,
            &base,
            &format!("/v1/retention/generations/{generation}/activate"),
            &format!("activate-{generation}"),
            body,
        )
        .await;
        assert_eq!(receipt["state"], "active");
        assert_eq!(receipt["commit_seq"], if generation == 1 { 4 } else { 7 });
        receipts.push(receipt);
    }
    let mut retired_original = receipts[0].clone();
    retired_original["idempotent_replay"] = true.into();
    assert_eq!(
        post(
            &client,
            &base,
            "/v1/retention/generations/1/activate",
            "activate-1",
            r#"{"expected_active":null}"#
        )
        .await,
        retired_original
    );
    let rollback = post(
        &client,
        &base,
        "/v1/retention/generations/1/rollback",
        "rollback",
        r#"{"expected_active":2}"#,
    )
    .await;
    assert_eq!(rollback["commit_seq"], 8);
    receipts.push(rollback);
    let health = read(&client, &base, "/v1/retention/health").await;
    assert_eq!(health["catalog_active_generation"], 1);
    assert_eq!(health["runtime_generation"], 1);
    assert_eq!(health["runtime_durable_head"], 8);
    let audit = client
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(audit.status(), reqwest::StatusCode::OK);
    assert!(audit.content_length().unwrap() <= 131072);
    let audits: Vec<crate::model::AuditEvent> = audit.json().await.unwrap();
    for (seq, action) in [(4, "activate"), (7, "activate"), (8, "rollback")] {
        let audit = audits.iter().find(|audit| audit.commit_seq == seq).unwrap();
        assert_eq!(audit.subject, "http-switch-subject");
        assert_eq!(audit.action, format!("retention.generation.{action}"));
    }
    daemon.stop().await;
    drop(daemon);
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 82, &keys);
    daemon.ready(&client, &base).await;
    for (index, path, key, body) in [
        (
            0,
            "/v1/retention/generations/1/activate",
            "activate-1",
            r#"{"expected_active":null}"#,
        ),
        (
            1,
            "/v1/retention/generations/2/activate",
            "activate-2",
            r#"{"expected_active":1}"#,
        ),
        (
            2,
            "/v1/retention/generations/1/rollback",
            "rollback",
            r#"{"expected_active":2}"#,
        ),
    ] {
        let mut expected = receipts[index].clone();
        expected["idempotent_replay"] = true.into();
        assert_eq!(post(&client, &base, path, key, body).await, expected);
    }
    let health = read(&client, &base, "/v1/retention/health").await;
    assert_eq!(health["runtime_generation"], 1);
    assert_eq!(health["runtime_durable_head"], 8);
    daemon.stop().await;
    drop(daemon);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 8);
    assert_eq!(
        db.retention_health("system", cognivium_common::Deadline::unbounded())
            .unwrap()
            .runtime_generation,
        Some(1)
    );
    db.verify().unwrap();
}
