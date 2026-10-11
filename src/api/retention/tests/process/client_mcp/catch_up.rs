//! Current ordinary products: SDK and separate MCP processes share one real lease.
use super::*;
use crate::engine::retention_control::tests::fixture as physical;
use cognivium_client::{
    RetentionCatchUpRequest, RetentionCatchUpSessionRequest, RetentionCatchUpSessionSwitchRequest,
    RetentionRegisterRequest, RetentionSwitchBody, RetentionWriteResponse,
};

const MANAGER: &str = "catch-sdk-mcp";
const TOOLS: &str = "cognivium_retention_catch_up,cognivium_retention_catch_up_status,cognivium_retention_catch_up_advance,cognivium_retention_catch_up_activate,cognivium_retention_catch_up_rollback,cognivium_retention_catch_up_refresh,cognivium_retention_catch_up_cancel";

async fn tool(
    program: &Path,
    root: &Path,
    base: &str,
    name: &str,
    request: Value,
    key: Option<&str>,
    ordinal: u8,
) -> Value {
    let mut args = json!({"request":request});
    if let Some(key) = key {
        args["idempotency_key"] = json!(key);
    }
    let result = mcp(
        program,
        root,
        base,
        MANAGER,
        Some(TOOLS),
        &[call(1, name, args)],
        ordinal,
    )
    .await;
    assert!(result[0].get("error").is_none(), "{result:?}");
    assert_ne!(result[0]["result"]["isError"], true, "{result:?}");
    result[0]["result"]["structuredContent"].clone()
}
fn receipt(value: &Value) -> RetentionWriteResponse {
    let mut value = value.clone();
    for field in ["generation", "commit_seq"] {
        value[field] = json!(value[field].as_str().unwrap().parse::<u64>().unwrap());
    }
    serde_json::from_value(value).unwrap()
}
async fn audit(http: &reqwest::Client, base: &str) -> Vec<crate::model::AuditEvent> {
    serde_json::from_value(
        super::super::diagnostics::ordinary_json(
            http.get(format!("{base}/v1/audit"))
                .bearer_auth("owner-key")
                .send()
                .await,
            "audit",
            131072,
        )
        .await,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires Cargo-source-bound ordinary daemon/MCP in COGNIVIUM_RETENTION_CATCH_UP_* environment"]
async fn actual_sdk_mcp_catch_up_suffix_consumers_cancel_audit_and_original_term_confirmation() {
    let daemon = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_CATCH_UP_DAEMON").expect("source-bound daemon"),
    );
    let program = PathBuf::from(
        std::env::var_os("COGNIVIUM_RETENTION_CATCH_UP_MCP").expect("source-bound MCP"),
    );
    assert!(daemon.is_absolute() && daemon.is_file() && program.is_absolute() && program.is_file());
    let (root, db) = physical::ready(2, true);
    let original_head = db.metrics().unwrap().commit_seq;
    drop(db);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let base = format!("http://{address}");
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let keys = format!(
        "{},{MANAGER}=system|subject=catch-client-subject|allow=retention.manage,catch-other=system|subject=other-subject|allow=retention.manage",
        crate::api::retention::tests::KEYS
    );
    let mut first = Daemon::start_with_keys(&daemon, root.path(), address, 151, &keys);
    first.ready(&http, &base).await;
    let sdk = client(&base, MANAGER);
    let disabled = mcp(
        &program,
        root.path(),
        &base,
        MANAGER,
        None,
        &[call(
            1,
            "cognivium_retention_catch_up",
            json!({"request":{"generation":"1"}}),
        )],
        150,
    )
    .await;
    assert_eq!(disabled[0]["error"]["code"], -32602);
    let denied = mcp(
        &program,
        root.path(),
        &base,
        "read-key",
        Some(TOOLS),
        &[call(
            1,
            "cognivium_retention_catch_up",
            json!({"request":{"generation":"1"}}),
        )],
        151,
    )
    .await;
    assert_eq!(
        denied[0]["result"]["structuredContent"]["error"]["code"],
        "FORBIDDEN"
    );
    let initial = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 1,
            limits: Default::default(),
        })
        .await
        .unwrap();
    let session = RetentionCatchUpSessionRequest {
        session: initial.session,
    };
    assert_eq!(initial.observation.observed_head, original_head);
    assert_eq!(
        sdk.retention_catch_up_status(&session).await.unwrap(),
        initial
    );
    let status = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up_status",
        serde_json::to_value(session).unwrap(),
        None,
        152,
    )
    .await;
    assert_eq!(
        status["observation"]["observed_head"],
        original_head.to_string()
    );
    let foreign = client(&base, "catch-other")
        .retention_catch_up_status(&session)
        .await
        .unwrap_err();
    assert_eq!(foreign.server().unwrap().status, 404);
    let registered = sdk
        .register_retention_generation(
            "catch-client-register",
            &RetentionRegisterRequest {
                provider: "retention.paged".into(),
                options: serde_json::value::to_raw_value(&json!({"version":1})).unwrap(),
                deadline_ms: 30000,
            },
        )
        .await
        .unwrap();
    assert_eq!(registered.generation, 3);
    let advanced = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up_advance",
        serde_json::to_value(session).unwrap(),
        None,
        153,
    )
    .await;
    assert_eq!(
        advanced["session"],
        serde_json::to_value(initial.session).unwrap()
    );
    assert_eq!(
        advanced["observation"]["observed_head"],
        (original_head + 1).to_string()
    );
    let current = sdk.retention_catch_up_status(&session).await.unwrap();
    assert_eq!(
        sdk.advance_retention_catch_up_session(&session)
            .await
            .unwrap(),
        current
    );
    let activated = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up_activate",
        json!({"session":session.session,"expected_active":null}),
        Some("catch-client-activate-1"),
        154,
    )
    .await;
    let first_receipt = receipt(&activated);
    assert_eq!(first_receipt.generation, 1);
    assert_eq!(
        sdk.retention_catch_up_status(&session)
            .await
            .unwrap_err()
            .server()
            .unwrap()
            .status,
        404
    );
    let prepared = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up",
        json!({"generation":"2"}),
        None,
        155,
    )
    .await;
    let second_session = serde_json::from_value(prepared["session"].clone()).unwrap();
    let second_receipt = sdk
        .activate_retention_catch_up_session(
            "catch-client-activate-2",
            &RetentionCatchUpSessionSwitchRequest {
                session: second_session,
                expected_active: Some(1),
            },
        )
        .await
        .unwrap();
    assert_eq!(second_receipt.generation, 2);
    let retired = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 1,
            limits: Default::default(),
        })
        .await
        .unwrap();
    assert_eq!(retired.observation.state, RetentionLifecycleState::Retired);
    let rolled = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up_rollback",
        json!({"session":retired.session,"expected_active":"2"}),
        Some("catch-client-rollback"),
        156,
    )
    .await;
    let rollback_receipt = receipt(&rolled);
    let before = super::super::read(&http, &base, "/v1/retention/health").await;
    let active = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 1,
            limits: Default::default(),
        })
        .await
        .unwrap();
    let refreshed = tool(
        &program,
        root.path(),
        &base,
        "cognivium_retention_catch_up_refresh",
        json!({"session":active.session}),
        None,
        157,
    )
    .await;
    assert_eq!(
        refreshed["observed_head"],
        rollback_receipt.commit_seq.to_string()
    );
    assert_eq!(
        super::super::read(&http, &base, "/v1/retention/health").await,
        before
    );
    let cancel = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 2,
            limits: Default::default(),
        })
        .await
        .unwrap();
    assert_eq!(
        tool(
            &program,
            root.path(),
            &base,
            "cognivium_retention_catch_up_cancel",
            json!({"session":cancel.session}),
            None,
            158
        )
        .await,
        json!({"released":true})
    );
    assert_eq!(
        sdk.retention_catch_up_status(&RetentionCatchUpSessionRequest {
            session: cancel.session
        })
        .await
        .unwrap_err()
        .server()
        .unwrap()
        .status,
        404
    );
    let events = audit(&http, &base).await;
    let switches: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.action.as_str(),
                "retention.generation.activate" | "retention.generation.rollback"
            )
        })
        .collect();
    assert_eq!(switches.len(), 3);
    for receipt in [&first_receipt, &second_receipt, &rollback_receipt] {
        assert!(
            switches
                .iter()
                .any(|event| event.commit_seq == receipt.commit_seq
                    && event.subject == "catch-client-subject")
        );
    }
    let live = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 2,
            limits: Default::default(),
        })
        .await
        .unwrap();
    first.stop().await;
    drop(first);
    let mut second = Daemon::start_with_keys(&daemon, root.path(), address, 152, &keys);
    second.ready(&http, &base).await;
    assert_eq!(
        sdk.retention_catch_up_status(&RetentionCatchUpSessionRequest {
            session: live.session
        })
        .await
        .unwrap_err()
        .server()
        .unwrap()
        .status,
        404
    );
    for (generation, key, expected, mut original) in [
        (1, "catch-client-activate-1", None, first_receipt),
        (2, "catch-client-activate-2", Some(1), second_receipt),
        (1, "catch-client-rollback", Some(2), rollback_receipt),
    ] {
        let request = RetentionSwitchBody {
            expected_active: expected,
            limits: Default::default(),
        };
        let replay = if key == "catch-client-rollback" {
            sdk.rollback_retention_generation(generation, key, &request)
                .await
                .unwrap()
        } else {
            sdk.activate_retention_generation(generation, key, &request)
                .await
                .unwrap()
        };
        original.idempotent_replay = true;
        assert_eq!(replay, original);
    }
    assert_eq!(audit(&http, &base).await.len(), events.len());
    let check = sdk
        .catch_up_retention_generation(&RetentionCatchUpRequest {
            generation: 2,
            limits: Default::default(),
        })
        .await
        .unwrap();
    assert!(
        sdk.cancel_retention_catch_up_session(&RetentionCatchUpSessionRequest {
            session: check.session
        })
        .await
        .unwrap()
        .released
    );
    second.stop().await;
}
