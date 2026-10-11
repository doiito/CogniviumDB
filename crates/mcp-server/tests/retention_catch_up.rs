use cognivium_mcp::capabilities::{ALL_TOOLS, CapabilityCatalog, DEFAULT_TOOLS};
use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};
#[path = "retention_catch_up/raw.rs"]
mod raw;

const TOOLS: [&str; 7] = [
    "cognivium_retention_catch_up",
    "cognivium_retention_catch_up_status",
    "cognivium_retention_catch_up_advance",
    "cognivium_retention_catch_up_activate",
    "cognivium_retention_catch_up_rollback",
    "cognivium_retention_catch_up_refresh",
    "cognivium_retention_catch_up_cancel",
];
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-catch-up.json"
    ))
    .unwrap()
}
fn arguments(action: usize) -> Value {
    let mut value = json!({"request":fixture()[match action { 0 => "prepare_request", 3 => "activate_request", 4 => "rollback_request", _ => "session_request" }]});
    if action == 0 {
        value["request"]["generation"] = json!(u64::MAX.to_string());
        for field in [
            "maximum_candidates",
            "maximum_logical_io_bytes",
            "maximum_device_io_bytes",
            "maximum_metadata_operations",
        ] {
            value["request"]["limits"][field] = json!(u64::MAX.to_string());
        }
    }
    if matches!(action, 3 | 4) {
        value["idempotency_key"] = json!("original-key");
        if action == 4 {
            value["request"]["expected_active"] = json!("1");
        }
    }
    value
}
fn response(action: usize) -> Value {
    match action {
        3 | 4 => fixture()["write_response"].clone(),
        5 => {
            let mut value = fixture()["session_response"]["observation"].clone();
            value["state"] = json!("active");
            value
        }
        6 => fixture()["cancel_response"].clone(),
        _ => fixture()["session_response"].clone(),
    }
}

#[tokio::test]
async fn all_seven_enabled_tools_execute_exact_once_and_return_lossless_decimal_observations() {
    for (action, tool) in TOOLS.iter().enumerate() {
        let (server, observed) = server(response(action), 200, &TOOLS, 65536);
        let result = call(server, tool, arguments(action)).await;
        assert!(result.get("error").is_none(), "{result}");
        assert_ne!(result["result"]["isError"], true, "{result}");
        let value = &result["result"]["structuredContent"];
        if action <= 2 {
            assert_eq!(value["session"], fixture()["session_response"]["session"]);
            assert_eq!(value["observation"]["generation"], u64::MAX.to_string());
            assert_eq!(
                value["observation"]["catalog_revision"],
                u64::MAX.to_string()
            );
            for (key, field) in value["observation"].as_object().unwrap() {
                if !["state", "full_artifact"].contains(&key.as_str()) {
                    assert!(field.is_string());
                }
            }
        } else if action < 5 {
            assert_eq!(value["commit_seq"], u64::MAX.to_string());
        } else if action == 5 {
            assert_eq!(value["generation"], u64::MAX.to_string());
            assert_eq!(value["state"], "active");
        } else {
            assert_eq!(value, &json!({"released":true}));
        }
        let records = observed.requests.lock().unwrap();
        assert_eq!(records.len(), 1);
        let wire: Value = serde_json::from_slice(records[0].body.as_ref().unwrap()).unwrap();
        if action == 0 {
            assert_eq!(wire["generation"].as_u64(), Some(u64::MAX));
            assert_eq!(
                wire["limits"]["maximum_candidates"].as_u64(),
                Some(u64::MAX)
            );
        } else {
            assert!(wire.get("limits").is_none());
            assert!(wire.get("generation").is_none());
        }
    }
}

#[test]
fn closed_schemas_and_conservative_annotations_match_runtime_effects_and_exact_types() {
    assert_eq!(ALL_TOOLS.len(), 29);
    assert_eq!(DEFAULT_TOOLS.len(), 5);
    let enabled = TOOLS.map(str::to_string).into_iter().collect();
    let catalog = CapabilityCatalog::new(&enabled);
    assert_eq!(catalog.tools().len(), 7);
    for tool in catalog.tools() {
        let action = TOOLS.iter().position(|name| *name == tool.name).unwrap();
        let annotations = tool.annotations.as_ref().unwrap();
        assert_eq!(annotations.read_only_hint, Some(action == 1));
        assert_eq!(annotations.idempotent_hint, Some(action == 1));
        assert_eq!(annotations.destructive_hint, Some(matches!(action, 3 | 4)));
        assert_eq!(annotations.open_world_hint, Some(false));
        assert_eq!(tool.input_schema["additionalProperties"], false);
        let request = &tool.input_schema["properties"]["request"];
        assert_eq!(request["additionalProperties"], false);
        assert!(
            tool.input_schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("request"))
        );
        assert_eq!(
            tool.input_schema["properties"]
                .get("idempotency_key")
                .is_some(),
            matches!(action, 3 | 4)
        );
        if action == 0 {
            assert_eq!(request["properties"]["generation"]["type"], "string");
            assert_eq!(
                request["properties"]["limits"]["additionalProperties"],
                false
            );
        } else {
            assert_eq!(
                request["properties"]["session"]["pattern"],
                "^[0-9a-f]{32}$"
            );
            assert!(request["properties"].get("limits").is_none());
        }
        assert_eq!(
            tool.output_schema.as_ref().unwrap()["additionalProperties"],
            false
        );
        assert!(
            tool.description
                .as_ref()
                .unwrap()
                .contains("original finite deadline")
        );
    }
}

#[tokio::test]
async fn every_tool_is_default_off_even_for_invalid_or_privileged_arguments() {
    for name in TOOLS {
        let (server, observed) = server(json!({}), 200, DEFAULT_TOOLS, 65536);
        let result = call(server, name, json!({"request":null,"tenant":"system"})).await;
        assert_eq!(result["error"]["code"], -32602);
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn closed_requests_reject_decimal_loss_cas_missing_refills_bad_tokens_keys_and_capabilities()
{
    let mut invalid = vec![(0, json!({})), (0, json!({"request":null}))];
    for value in [
        json!(1),
        json!("01"),
        json!("0"),
        json!("18446744073709551616"),
        json!(" 1"),
        json!("+1"),
    ] {
        let mut body = arguments(0);
        body["request"]["generation"] = value.clone();
        invalid.push((0, body));
        let mut body = arguments(4);
        body["request"]["expected_active"] = value;
        invalid.push((4, body));
    }
    for action in 0..7 {
        for extra in ["tenant", "provider", "path", "approval"] {
            let mut body = arguments(action);
            body[extra] = json!("forbidden");
            invalid.push((action, body));
        }
        if !matches!(action, 3 | 4) {
            let mut body = arguments(action);
            body["idempotency_key"] = Value::Null;
            invalid.push((action, body));
        }
        if action > 0 {
            for extra in ["limits", "generation", "deadline_ms"] {
                let mut body = arguments(action);
                body["request"][extra] = json!({});
                invalid.push((action, body));
            }
            for token in ["", "a", &"A".repeat(32), &"g".repeat(32)] {
                let mut body = arguments(action);
                body["request"]["session"] = json!(token);
                invalid.push((action, body));
            }
        }
    }
    for action in [3, 4] {
        let mut body = arguments(action);
        body["request"]
            .as_object_mut()
            .unwrap()
            .remove("expected_active");
        invalid.push((action, body));
    }
    let mut body = arguments(4);
    body["request"]["expected_active"] = Value::Null;
    invalid.push((4, body));
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        let mut body = arguments(0);
        body["request"]["limits"][field] = json!(1);
        invalid.push((0, body));
    }
    for (action, args) in invalid {
        let (server, observed) = server(response(action), 200, &TOOLS, 65536);
        let result = call(server, TOOLS[action], args).await;
        assert!(
            result.get("error").is_some() || result["result"]["isError"] == true,
            "{result}"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn malformed_success_and_output_cap_are_not_promoted_to_reusable_proofs() {
    for (action, value) in [
        (0, json!({})),
        (5, fixture()["session_response"]["observation"].clone()),
        (6, json!({"released":false})),
    ] {
        let (server, observed) = server(value, 200, &TOOLS, 65536);
        let result = call(server, TOOLS[action], arguments(action)).await;
        assert_eq!(result["result"]["isError"], true);
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let (server, observed) = server(response(0), 200, &TOOLS, 1);
    let result = call(server, TOOLS[0], arguments(0)).await;
    assert_eq!(
        result["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn upstream_errors_are_single_attempt_preserve_typed_code_and_hide_private_diagnostics() {
    for (status, code, retryable) in [
        (404, "NOT_FOUND", false),
        (409, "RETENTION_CAS_CONFLICT", false),
        (503, "RETENTION_OPERATION_BUSY", true),
        (408, "DEADLINE_EXCEEDED", false),
    ] {
        let error = json!({"code":code,"retryable":retryable,"message":"private/root secret-token", "trace_id":"trace", "details":{}});
        let (server, observed) = server(error, status, &TOOLS, 65536);
        let result = call(server, TOOLS[3], arguments(3)).await;
        assert_eq!(result["result"]["structuredContent"]["error"]["code"], code);
        assert!(!result.to_string().contains("private/root"));
        assert!(!result.to_string().contains("secret-token"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
