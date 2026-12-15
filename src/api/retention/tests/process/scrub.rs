use super::*;
use crate::engine::retention_control::tests::fixture as physical;

const SCRUB: &str = "/v1/retention/generations/1/scrub";

async fn scrub(client: &Client, base: &str) -> serde_json::Value {
    diagnostics::json(
        client
            .post(format!("{base}{SCRUB}"))
            .bearer_auth("process-scrubber")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await,
        "scrub",
        2048,
    )
    .await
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
#[ignore = "requires a Cargo-source-bound daemon in COGNIVIUM_RETENTION_SCRUB_DAEMON"]
async fn actual_daemon_fresh_scrub_permissions_tamper_readonly_effects_and_term_restart() {
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_SCRUB_DAEMON").expect("explicit source-bound daemon"),
    );
    assert!(program.is_absolute() && program.is_file());
    let (root, db) = physical::ready(1, true);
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
        "{KEYS},process-scrubber=system|subject=http-scrub-subject|allow=retention.manage,other-scrubber=tenant-a|allow=retention.manage"
    );
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 91, &keys);
    daemon.ready(&client, &base).await;
    let original_audit = audit(&client, &base).await;
    let health = read(&client, &base, "/v1/retention/health").await;
    for _ in 0..2 {
        let value = scrub(&client, &base).await;
        assert_eq!(value["scope"], "base_artifact");
        assert_eq!(value["full_artifact"], true);
        assert!(value["device_read_bytes"].as_u64().unwrap() > 0);
        assert_eq!(value["device_write_bytes"], 0);
    }
    for credential in ["read-key", "writer-key", "other-scrubber"] {
        diagnostics::expected_error(
            client
                .post(format!(
                    "{base}/v1/retention/generations/not-u64/scrub?path=x"
                ))
                .bearer_auth(credential)
                .body("not-json")
                .send()
                .await,
            reqwest::StatusCode::FORBIDDEN,
        )
        .await;
    }
    for body in [
        r#"{"generation":1}"#,
        r#"{"limits":{},"limits":{}}"#,
        r#"{"limits":{"deadline_ms":0}}"#,
    ] {
        diagnostics::expected_error(
            client
                .post(format!("{base}{SCRUB}"))
                .bearer_auth("process-scrubber")
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await,
            reqwest::StatusCode::BAD_REQUEST,
        )
        .await;
    }
    diagnostics::expected_error(
        client
            .post(format!("{base}{SCRUB}"))
            .bearer_auth("process-scrubber")
            .header("content-type", "application/json")
            .header("idempotency-key", "not-a-write")
            .body("{}")
            .send()
            .await,
        reqwest::StatusCode::BAD_REQUEST,
    )
    .await;
    let path = root
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            cognivium_common::Digest::blake3(b"retention").value,
            1
        ))
        .join("schedule.data");
    let original = std::fs::read(&path).unwrap();
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert_eq!(read(&client, &base, "/v1/retention/health").await, health);
    diagnostics::expected_error(
        client
            .post(format!("{base}{SCRUB}"))
            .bearer_auth("process-scrubber")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await,
        reqwest::StatusCode::INTERNAL_SERVER_ERROR,
    )
    .await;
    std::fs::write(&path, original).unwrap();
    assert_eq!(scrub(&client, &base).await["full_artifact"], true);
    assert_eq!(audit(&client, &base).await, original_audit);
    daemon.stop().await;
    drop(daemon);
    let mut daemon = Daemon::start_with_keys(&program, root.path(), address, 92, &keys);
    daemon.ready(&client, &base).await;
    assert_eq!(scrub(&client, &base).await["full_artifact"], true);
    assert_eq!(audit(&client, &base).await, original_audit);
    assert_eq!(read(&client, &base, "/v1/retention/health").await, health);
    daemon.stop().await;
    drop(daemon);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    db.verify().unwrap();
}
