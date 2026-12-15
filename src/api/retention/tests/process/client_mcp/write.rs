//! Actual opt-in management over both public clients, including WAL replay.
use super::*;
use cognivium_client::{RetentionBuildRequest, RetentionFailRequest, RetentionRegisterRequest};

const REGISTER: &str = "cognivium_retention_register";
const BUILD: &str = "cognivium_retention_build";
const FAIL: &str = "cognivium_retention_fail";
const TOOLS: &str =
    "cognivium_retention_register,cognivium_retention_build,cognivium_retention_fail";

fn registration() -> RetentionRegisterRequest {
    serde_json::from_value(json!({"provider":"retention.paged", "options":{"version":1}})).unwrap()
}
fn failure() -> RetentionFailRequest {
    serde_json::from_value(json!({"failure_code":"BUILD_FAILED"})).unwrap()
}
fn content(response: &[Value]) -> &Value {
    assert_eq!(response.len(), 1);
    assert!(response[0].get("error").is_none(), "{response:?}");
    &response[0]["result"]["structuredContent"]
}

#[tokio::test]
#[ignore = "requires source-bound daemon and MCP binaries in explicit COGNIVIUM_RETENTION_WRITE_* environment"]
async fn actual_sdk_mcp_management_permissions_progress_audit_and_original_receipts_after_term() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_WRITE_DAEMON").expect("source-bound daemon"),
    );
    let mcp_program =
        PathBuf::from(std::env::var_os("COGNIVIUM_RETENTION_WRITE_MCP").expect("source-bound MCP"));
    assert!(
        daemon.is_absolute()
            && daemon.is_file()
            && mcp_program.is_absolute()
            && mcp_program.is_file()
    );
    let (root, db) = fixture(0);
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let readiness = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},client-manager=system|subject=sdk-mcp-manager|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 51, &keys);
    first.ready(&readiness, &base).await;
    let sdk = client(&base, "client-manager");
    for token in ["read-key", "tenant-manager"] {
        let error = client(&base, token)
            .register_retention_generation("denied", &registration())
            .await
            .unwrap_err();
        assert_eq!(error.server().unwrap().status, 403);
        let response = mcp(
            &mcp_program,
            root.path(),
            &base,
            token,
            Some(TOOLS),
            &[call(
                1,
                REGISTER,
                json!({"idempotency_key":"denied", "request":{
                    "provider":"retention.paged", "options_json":"{\"version\":1}"
                }}),
            )],
            if token == "read-key" { 1 } else { 2 },
        )
        .await;
        assert_eq!(content(&response)["error"]["code"], "FORBIDDEN");
    }
    let disabled = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        None,
        &[call(
            1,
            BUILD,
            json!({"generation":"1", "idempotency_key":"off"}),
        )],
        3,
    )
    .await;
    assert_eq!(disabled[0]["error"]["code"], -32602);

    // SDK register -> MCP build -> SDK fail, then reverse client composition.
    let registered = sdk
        .register_retention_generation("register-one", &registration())
        .await
        .unwrap();
    assert_eq!((registered.generation, registered.commit_seq), (1, 2));
    let ready_one = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        Some(TOOLS),
        &[call(
            1,
            BUILD,
            json!({"generation":"1", "idempotency_key":"build-one"}),
        )],
        4,
    )
    .await;
    let ready_one = content(&ready_one).clone();
    assert_eq!(ready_one["state"], "ready");
    assert_eq!(ready_one["commit_seq"], "3");
    let failed = sdk
        .fail_retention_generation(1, "fail-one", &failure())
        .await
        .unwrap();
    assert_eq!(failed.commit_seq, 4);
    let registered_two = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        Some(TOOLS),
        &[call(
            1,
            REGISTER,
            json!({"idempotency_key":"register-two", "request":{
                "provider":"retention.paged", "options_json":"{\"version\":1}"
            }}),
        )],
        5,
    )
    .await;
    assert_eq!(content(&registered_two)["generation"], "2");
    assert_eq!(content(&registered_two)["commit_seq"], "5");

    let bounded = RetentionBuildRequest {
        maximum_metadata_operations: 1,
        ..Default::default()
    };
    let error = sdk
        .build_retention_generation(2, "bounded-sdk", &bounded)
        .await
        .unwrap_err();
    assert_eq!(error.server().unwrap().code, "IO_OPERATION_LIMIT");
    let progress = error
        .server()
        .unwrap()
        .retention_build_progress()
        .unwrap()
        .unwrap();
    assert_eq!(progress.io.unwrap().metadata_operations, 1);
    let bounded_mcp = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        Some(TOOLS),
        &[call(
            1,
            BUILD,
            json!({"generation":"2", "idempotency_key":"bounded-mcp", "request":{
                "maximum_metadata_operations":"1"
            }}),
        )],
        6,
    )
    .await;
    let progress = content(&bounded_mcp);
    assert_eq!(progress["error"]["code"], "IO_OPERATION_LIMIT");
    assert_eq!(progress["progress_status"], "observed");
    assert_eq!(
        progress["retention_build_progress"]["io"]["metadata_operations"],
        "1"
    );
    assert_eq!(
        super::super::read(&readiness, &base, "/v1/retention/health").await["building"],
        1
    );
    let ready_two = sdk
        .build_retention_generation(2, "build-two", &RetentionBuildRequest::default())
        .await
        .unwrap();
    assert_eq!(ready_two.commit_seq, 6);
    let failed_two = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        Some(TOOLS),
        &[call(
            1,
            FAIL,
            json!({"generation":"2", "idempotency_key":"fail-two", "request":{
                "failure_code":"BUILD_FAILED"
            }}),
        )],
        7,
    )
    .await;
    assert_eq!(content(&failed_two)["commit_seq"], "7");

    let original = sdk
        .build_retention_generation(1, "build-one", &RetentionBuildRequest::default())
        .await
        .unwrap();
    assert_eq!(original.commit_seq, 3);
    assert_eq!(original.state, RetentionLifecycleState::Ready);
    assert_eq!(original.trace_id, ready_one["trace_id"].as_str().unwrap());
    assert!(original.idempotent_replay);
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 52, &keys);
    second.ready(&readiness, &base).await;
    let replay = sdk
        .build_retention_generation(1, "build-one", &RetentionBuildRequest::default())
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&replay).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    let replay_two = mcp(
        &mcp_program,
        root.path(),
        &base,
        "client-manager",
        Some(TOOLS),
        &[call(
            1,
            BUILD,
            json!({"generation":"2", "idempotency_key":"build-two"}),
        )],
        8,
    )
    .await;
    let mut expected = serde_json::to_value(&ready_two).unwrap();
    expected["generation"] = json!("2");
    expected["commit_seq"] = json!("6");
    expected["idempotent_replay"] = json!(true);
    assert_eq!(content(&replay_two), &expected);
    assert_eq!(
        super::super::read(&readiness, &base, "/v1/retention/health").await["failed"],
        2
    );
    let response = readiness
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let audit: Vec<crate::model::AuditEvent> = response.json().await.unwrap();
    for (commit, action) in [
        (2, "register"),
        (3, "build"),
        (4, "fail"),
        (5, "register"),
        (6, "build"),
        (7, "fail"),
    ] {
        let entry = audit
            .iter()
            .find(|entry| entry.commit_seq == commit)
            .unwrap();
        assert_eq!(entry.subject, "sdk-mcp-manager");
        assert_eq!(entry.action, format!("retention.generation.{action}"));
    }
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 7);
    db.verify().unwrap();
}
