//! Actual cross-client CAS, raw-frame refusal and durable original receipts.
use super::*;
use cognivium_client::{
    RetentionBuildRequest, RetentionRegisterRequest, RetentionSwitchBody, RetentionSwitchLimits,
    RetentionWriteResponse,
};

const ACTIVATE: &str = "cognivium_retention_activate";
const ROLLBACK: &str = "cognivium_retention_rollback";
const TOOLS: &str =
    "cognivium_retention_register,cognivium_retention_activate,cognivium_retention_rollback";
const MANAGER: &str = "switch-client";

fn body(expected_active: Option<u64>) -> RetentionSwitchBody {
    RetentionSwitchBody {
        expected_active,
        limits: RetentionSwitchLimits::default(),
    }
}
fn args(generation: u64, key: &str, expected: Option<u64>) -> Value {
    json!({"generation":generation.to_string(),"idempotency_key":key,
        "request":{"expected_active":expected.map(|value| value.to_string())}})
}
fn content(values: &[Value]) -> &Value {
    assert_eq!(values.len(), 1);
    assert!(
        values[0].get("error").is_none(),
        "MCP envelope unexpectedly failed"
    );
    &values[0]["result"]["structuredContent"]
}
fn expected(receipt: &RetentionWriteResponse) -> Value {
    let mut value = serde_json::to_value(receipt).unwrap();
    value["generation"] = receipt.generation.to_string().into();
    value["commit_seq"] = receipt.commit_seq.to_string().into();
    value["idempotent_replay"] = true.into();
    value
}

#[tokio::test]
#[ignore = "requires source-bound daemon and MCP binaries in explicit COGNIVIUM_RETENTION_SWITCH_* environment"]
async fn actual_sdk_mcp_switch_cas_raw_duplicates_audit_and_term_replay() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_SWITCH_DAEMON").expect("source-bound daemon"),
    );
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_SWITCH_MCP").expect("source-bound MCP"),
    );
    assert!(daemon.is_absolute() && daemon.is_file() && program.is_absolute() && program.is_file());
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
        "{},switch-client=system|subject=switch-sdk-mcp-subject|allow=retention.manage,tenant-manager=tenant-a|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 91, &keys);
    first.ready(&readiness, &base).await;
    let sdk = client(&base, MANAGER);
    for (i, token) in ["read-key", "tenant-manager"].into_iter().enumerate() {
        for rollback in [false, true] {
            let denied = client(&base, token);
            let error = if rollback {
                denied
                    .rollback_retention_generation(1, "denied", &body(Some(2)))
                    .await
            } else {
                denied
                    .activate_retention_generation(1, "denied", &body(None))
                    .await
            }
            .unwrap_err();
            assert_eq!(error.server().unwrap().status, 403);
        }
        let responses = mcp(
            &program,
            root.path(),
            &base,
            token,
            Some(TOOLS),
            &[
                call(1, ACTIVATE, args(1, "denied", None)),
                call(2, ROLLBACK, args(1, "denied", Some(2))),
            ],
            20 + u8::try_from(i).unwrap(),
        )
        .await;
        for response in responses {
            assert_eq!(
                response["result"]["structuredContent"]["error"]["code"],
                "FORBIDDEN"
            );
        }
    }
    let disabled = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        None,
        &[
            call(1, ACTIVATE, args(1, "off", None)),
            call(2, ROLLBACK, args(1, "off", Some(2))),
        ],
        22,
    )
    .await;
    assert!(disabled.iter().all(|v| v["error"]["code"] == -32602));
    let register: RetentionRegisterRequest =
        serde_json::from_value(json!({"provider":"retention.paged","options":{"version":1}}))
            .unwrap();
    assert_eq!(
        sdk.register_retention_generation("switch-register-one", &register)
            .await
            .unwrap()
            .commit_seq,
        2
    );
    assert_eq!(
        sdk.build_retention_generation(1, "switch-build-one", &RetentionBuildRequest::default())
            .await
            .unwrap()
            .commit_seq,
        3
    );

    // Without predecode, Value would erase the first CAS/limit and activate.
    for (i, replacement) in [
        r#""expected_active":"2","expected_active":null"#,
        r#""expected_active":"2","expected_\u0061ctive":null"#,
        r#""expected_active":null,"limits":{"maximum_tail_commits":64,"maximum_tail_commits":64}"#,
    ]
    .into_iter()
    .enumerate()
    {
        let request =
            serde_json::to_string(&call(1, ACTIVATE, args(1, &format!("duplicate-{i}"), None)))
                .unwrap();
        assert_eq!(request.matches(r#""expected_active":null"#).count(), 1);
        let raw = request
            .replace(r#""expected_active":null"#, replacement)
            .into_bytes();
        let (success, responses) = mcp_frames(
            &program,
            root.path(),
            &base,
            MANAGER,
            Some(TOOLS),
            &[raw],
            100 + u8::try_from(i).unwrap(),
        )
        .await;
        eprintln!("strict duplicate process {i} exited success={success}; no response required");
        assert!(responses.is_empty());
        let health = super::super::read(&readiness, &base, "/v1/retention/health").await;
        assert_eq!(health["catalog_revision"], 2);
        assert_eq!(health["catalog_active_generation"], Value::Null);
        let readiness_state = super::super::diagnostics::ordinary_json(
            readiness.get(format!("{base}/health/ready")).send().await,
            "readiness",
            2048,
        )
        .await;
        assert_eq!(readiness_state["commit_seq"], 3);
    }
    let active_one = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(1, ACTIVATE, args(1, "switch-activate-one", None))],
        23,
    )
    .await;
    let active_one = content(&active_one).clone();
    assert_eq!(active_one["commit_seq"], "4");
    let registered=mcp(&program,root.path(),&base,MANAGER,Some(TOOLS),&[call(1,"cognivium_retention_register",json!({"idempotency_key":"switch-register-two","request":{"provider":"retention.paged","options_json":"{\"version\":1}"}}))],24).await;
    assert_eq!(content(&registered)["generation"], "2");
    assert_eq!(content(&registered)["commit_seq"], "5");
    assert_eq!(
        sdk.build_retention_generation(2, "switch-build-two", &RetentionBuildRequest::default())
            .await
            .unwrap()
            .commit_seq,
        6
    );
    let error = sdk
        .activate_retention_generation(2, "switch-activate-two", &body(None))
        .await
        .unwrap_err();
    assert_eq!(error.server().unwrap().code, "RETENTION_SWITCH_CAS");
    assert_eq!(
        error.server().unwrap().retention_build_progress().unwrap(),
        None
    );
    let active_two = sdk
        .activate_retention_generation(2, "switch-activate-two", &body(Some(1)))
        .await
        .unwrap();
    assert_eq!(active_two.commit_seq, 7);
    let original = sdk
        .activate_retention_generation(1, "switch-activate-one", &body(None))
        .await
        .unwrap();
    let mut replay_one = active_one.clone();
    replay_one["idempotent_replay"] = true.into();
    assert_eq!(expected(&original), replay_one);
    let rolled = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[call(1, ROLLBACK, args(1, "switch-rollback-one", Some(2)))],
        25,
    )
    .await;
    assert_eq!(content(&rolled)["commit_seq"], "8");
    let rollback = sdk
        .rollback_retention_generation(1, "switch-rollback-one", &body(Some(2)))
        .await
        .unwrap();
    assert_eq!(rollback.commit_seq, 8);
    assert!(rollback.idempotent_replay);
    let mut drift = body(Some(1));
    drift.limits.deadline_ms = 29999;
    assert_eq!(
        sdk.activate_retention_generation(2, "switch-activate-two", &drift)
            .await
            .unwrap_err()
            .server()
            .unwrap()
            .status,
        409
    );

    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 92, &keys);
    second.ready(&readiness, &base).await;
    let replay = sdk
        .activate_retention_generation(1, "switch-activate-one", &body(None))
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&replay).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    let replays = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        Some(TOOLS),
        &[
            call(1, ACTIVATE, args(2, "switch-activate-two", Some(1))),
            call(2, ROLLBACK, args(1, "switch-rollback-one", Some(2))),
        ],
        26,
    )
    .await;
    assert_eq!(
        replays[0]["result"]["structuredContent"],
        expected(&active_two)
    );
    assert_eq!(
        replays[1]["result"]["structuredContent"],
        expected(&rollback)
    );
    let health = super::super::read(&readiness, &base, "/v1/retention/health").await;
    assert_eq!(health["runtime_durable_head"], 8);
    assert_eq!(health["catalog_active_generation"], 1);
    assert_eq!(health["runtime_generation"], 1);
    let response = readiness
        .get(format!("{base}/v1/audit"))
        .bearer_auth("owner-key")
        .send()
        .await;
    let audit = super::super::diagnostics::ordinary_json(response, "audit", 131072).await;
    let audit: Vec<crate::model::AuditEvent> = serde_json::from_value(audit).unwrap();
    for (commit, action) in [(4, "activate"), (7, "activate"), (8, "rollback")] {
        let event = audit
            .iter()
            .find(|event| event.commit_seq == commit)
            .unwrap();
        assert_eq!(event.subject, "switch-sdk-mcp-subject");
        assert_eq!(event.action, format!("retention.generation.{action}"));
    }
    second.stop().await;
    drop(second);
    let db = crate::engine::retention_control::tests::reopen(root.path());
    assert_eq!(db.metrics().unwrap().commit_seq, 8);
    db.verify().unwrap();
}
