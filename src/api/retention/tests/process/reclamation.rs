//! Ordinary service lifecycle and TERM replay, no injected service features.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;

const PLAN: &str = "/v1/retention/reclamation-plan";
const RECLAIM: &str = "/v1/retention/reclaim";
const DISCARD: &str = "/v1/retention/discard-failed";

async fn post(client: &Client, base: &str, path: &str, body: &str) -> serde_json::Value {
    let mut request = client
        .post(format!("{base}{path}"))
        .bearer_auth("process-terminal")
        .header("content-type", "application/json")
        .body(body.to_owned());
    if path != PLAN {
        request = request.header(
            "idempotency-key",
            if path == RECLAIM {
                "http-reclaim"
            } else {
                "http-discard"
            },
        );
    }
    diagnostics::json(request.send().await, "reclamation", 131072).await
}
async fn audit(client: &Client, base: &str) -> serde_json::Value {
    diagnostics::ordinary_json(
        client
            .get(format!("{base}/v1/audit"))
            .bearer_auth("owner-key")
            .send()
            .await,
        "audit",
        131072,
    )
    .await
}

#[tokio::test]
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_TERMINAL_DAEMON"]
async fn actual_daemon_plan_reclaim_discard_permissions_audit_and_original_term_replays() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_TERMINAL_DAEMON")
            .expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let (root, db) = physical::ready(3, true);
    physical::activate(&db, 1, None);
    physical::activate(&db, 2, Some(1));
    let fail = |generation| {
        db.fail_retention_generation(
            "system",
            generation,
            &format!("http-prepare-fail-{generation}"),
            &crate::RetentionFailRequest {
                failure_code: "TERMINAL_HTTP_TEST".into(),
                deadline_ms: 30_000,
            },
            &physical::manage(),
            cognivium_common::Deadline::unbounded(),
        )
        .unwrap();
    };
    fail(3);
    physical::register(&db, 4);
    fail(4);
    let head = db.metrics().unwrap().commit_seq;
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{KEYS},process-terminal=system|subject=http-terminal-subject|allow=retention.manage,terminal-denied=system|roles=owner|deny=retention.manage,terminal-other=tenant-a|allow=retention.manage"
    );
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 101, &keys);
    daemon.ready(&client, &base).await;
    for route in [PLAN, RECLAIM, DISCARD] {
        for credential in [
            "read-key",
            "writer-key",
            "terminal-denied",
            "terminal-other",
        ] {
            diagnostics::expected_error(
                client
                    .post(format!("{base}{route}?path=x"))
                    .bearer_auth(credential)
                    .body("not-json")
                    .send()
                    .await,
                reqwest::StatusCode::FORBIDDEN,
            )
            .await;
        }
        diagnostics::expected_error(
            client
                .post(format!("{base}{route}"))
                .bearer_auth("process-terminal")
                .header("content-type", "application/json")
                .header("idempotency-key", "invalid")
                .body("{}")
                .send()
                .await,
            reqwest::StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let initial_audit = audit(&client, &base).await;
    let health = read(&client, &base, "/v1/retention/health").await;
    let plan_body = r#"{"operation":"reclaim_retired","limit":1}"#;
    let first = post(&client, &base, PLAN, plan_body).await;
    assert_eq!(first["rows"][0]["generation"], 1);
    assert_eq!(first["rows"][0]["disposition"], "eligible");
    assert_eq!(first["observed_head"], head);
    assert_eq!(post(&client, &base, PLAN, plan_body).await, first);
    assert_eq!(read(&client, &base, "/v1/retention/health").await, health);
    assert_eq!(audit(&client, &base).await, initial_audit);
    let reclaim_body =
        serde_json::json!({"generations":[1],"expected_catalog_revision":first["revision"]})
            .to_string();
    let reclaimed = post(&client, &base, RECLAIM, &reclaim_body).await;
    assert_eq!(reclaimed["receipt"]["commit_seq"], head + 1);
    assert_eq!(reclaimed["physical_progress"]["quarantined"], 1);
    let failed = post(&client, &base, PLAN, r#"{"operation":"discard_failed"}"#).await;
    let failed_rows: Vec<_> = failed["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["generation"] == 3 || row["generation"] == 4)
        .collect();
    assert_eq!(failed_rows.len(), 2);
    for row in failed_rows {
        assert_eq!(row["disposition"], "eligible");
    }
    let discard_body =
        serde_json::json!({"generations":[3,4],"expected_catalog_revision":failed["revision"]})
            .to_string();
    let discarded = post(&client, &base, DISCARD, &discard_body).await;
    assert_eq!(discarded["receipt"]["commit_seq"], head + 2);
    assert_eq!(discarded["physical_progress"]["quarantined"], 1);
    assert_eq!(discarded["physical_progress"]["physical_pending"], 0);
    let after_audit = audit(&client, &base).await;
    for (seq, action) in [(head + 1, "reclaim"), (head + 2, "discard_failed")] {
        let entries: Vec<_> = after_audit
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["commit_seq"] == seq)
            .collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["subject"], "http-terminal-subject");
        assert_eq!(
            entries[0]["action"],
            format!("retention.generation.{action}")
        );
    }
    let restart_page = post(&client, &base, PLAN, plan_body).await;
    let continuation = serde_json::json!({"operation":"reclaim_retired","continuation":serde_json::to_string(&restart_page["continuation"]).unwrap()}).to_string();
    daemon.stop().await;
    drop(daemon);
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 102, &keys);
    daemon.ready(&client, &base).await;
    diagnostics::expected_error(
        client
            .post(format!("{base}{PLAN}"))
            .bearer_auth("process-terminal")
            .header("content-type", "application/json")
            .body(continuation)
            .send()
            .await,
        reqwest::StatusCode::CONFLICT,
    )
    .await;
    for (route, body, original) in [
        (RECLAIM, reclaim_body, reclaimed),
        (DISCARD, discard_body, discarded),
    ] {
        let replay = post(&client, &base, route, &body).await;
        let mut expected = original["receipt"].clone();
        expected["idempotent_replay"] = true.into();
        assert_eq!(replay["receipt"], expected);
        assert!(replay["physical_progress"].is_null());
    }
    assert_eq!(audit(&client, &base).await, after_audit);
    let health = read(&client, &base, "/v1/retention/health").await;
    assert_eq!(health["runtime_generation"], 2);
    assert_eq!(health["catalog_active_generation"], 2);
    assert_eq!(health["runtime_durable_head"], head + 2);
    daemon.stop().await;
    drop(daemon);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head + 2);
    db.verify().unwrap();
}
