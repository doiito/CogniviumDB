use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const ACTIVATE: &str = "cognivium_retention_activate";
const ROLLBACK: &str = "cognivium_retention_rollback";

fn receipt() -> Value {
    fixture()["active"].clone()
}
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-switch.json"
    ))
    .unwrap()
}
fn args() -> Value {
    json!({"generation":u64::MAX.to_string(),"idempotency_key":"original-key",
        "request":{"expected_active":(u64::MAX-1).to_string()}})
}

#[tokio::test]
async fn explicitly_enabled_switch_tools_deliver_original_exact_active_receipt() {
    for name in [ACTIVATE, ROLLBACK] {
        let (server, observed) = server(receipt(), 200, &[name], 65536);
        let result = call(server, name, json!({"generation":u64::MAX.to_string(),
            "idempotency_key":"stable-switch","request":{"expected_active":(u64::MAX-1).to_string()}})).await;
        assert!(
            result.get("error").is_none(),
            "switch tool must be registered"
        );
        let value = &result["result"]["structuredContent"];
        assert_eq!(value["generation"], u64::MAX.to_string());
        assert_eq!(value["commit_seq"], u64::MAX.to_string());
        assert_eq!(value["state"], "active");
        assert_eq!(value["trace_id"], "original-switch-trace");
        assert_eq!(value["idempotent_replay"], true);
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests[0].max_response_bytes, 4096);
        assert_eq!(requests[0].timeout, std::time::Duration::from_secs(30));
        assert!(requests[0].url.ends_with(if name == ACTIVATE {
            "/18446744073709551615/activate"
        } else {
            "/18446744073709551615/rollback"
        }));
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(body["expected_active"].as_u64(), Some(u64::MAX - 1));
        assert_eq!(body["limits"], fixture()["defaults"]);
        assert!(body.get("generation").is_none());
    }
}

#[tokio::test]
async fn switch_tools_are_default_off_and_no_upstream_call_occurs() {
    for name in [ACTIVATE, ROLLBACK] {
        let (server, observed) = server(
            receipt(),
            200,
            cognivium_mcp::capabilities::DEFAULT_TOOLS,
            65536,
        );
        let result = call(server, name, args()).await;
        assert_eq!(result["error"]["code"], -32602);
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn closed_switch_schemas_require_explicit_cas_and_mark_both_commands_destructive() {
    use cognivium_mcp::capabilities::{
        ALL_TOOLS, CapabilityCatalog, RETENTION_ACTIVATE_TOOL, RETENTION_ROLLBACK_TOOL,
    };
    assert_eq!(
        (RETENTION_ACTIVATE_TOOL, RETENTION_ROLLBACK_TOOL),
        (ACTIVATE, ROLLBACK)
    );
    assert!(ALL_TOOLS.contains(&ACTIVATE) && ALL_TOOLS.contains(&ROLLBACK));
    let catalog = CapabilityCatalog::new(
        &[ACTIVATE.to_string(), ROLLBACK.to_string()]
            .into_iter()
            .collect(),
    );
    assert_eq!(catalog.tools().len(), 2);
    for tool in catalog.tools() {
        assert_eq!(tool.input_schema["additionalProperties"], false);
        for required in ["generation", "idempotency_key", "request"] {
            assert!(
                tool.input_schema["required"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(required))
            );
        }
        let request = &tool.input_schema["properties"]["request"];
        assert_eq!(request["additionalProperties"], false);
        assert_eq!(request["required"], json!(["expected_active"]));
        assert_eq!(
            request["properties"]["expected_active"]["type"],
            if tool.name == ACTIVATE {
                json!(["string", "null"])
            } else {
                json!("string")
            }
        );
        let limits = &request["properties"]["limits"];
        assert_eq!(limits["additionalProperties"], false);
        assert_eq!(limits["properties"]["deadline_ms"]["default"], 30000);
        assert_eq!(limits["properties"]["maximum_tail_commits"]["maximum"], 64);
        for field in [
            "maximum_candidates",
            "maximum_device_io_bytes",
            "maximum_logical_io_bytes",
            "maximum_metadata_operations",
        ] {
            assert_eq!(limits["properties"][field]["type"], "string");
            assert_eq!(
                limits["properties"][field]["default"],
                fixture()["defaults"][field].as_u64().unwrap().to_string()
            );
        }
        let output = tool.output_schema.as_ref().unwrap();
        assert_eq!(output["additionalProperties"], false);
        assert_eq!(output["properties"]["state"]["enum"], json!(["active"]));
        let annotations = tool.annotations.as_ref().unwrap();
        assert_eq!(annotations.read_only_hint, Some(false));
        assert_eq!(annotations.destructive_hint, Some(true));
        assert_eq!(annotations.idempotent_hint, Some(true));
        assert_eq!(annotations.open_world_hint, Some(false));
    }
}

#[tokio::test]
async fn null_is_explicit_only_for_first_activation_and_full_u64_resources_remain_exact() {
    let (server, observed) = server(receipt(), 200, &[ACTIVATE], 65536);
    let mut args = args();
    args["request"]["expected_active"] = Value::Null;
    args["request"]["limits"] = json!({"maximum_candidates":u64::MAX.to_string(),"maximum_device_io_bytes":u64::MAX.to_string(),"deadline_ms":1,"maximum_tail_commits":1});
    let result = call(server, ACTIVATE, args).await;
    assert_eq!(result["result"]["structuredContent"]["state"], "active");
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    assert!(body.as_object().unwrap().contains_key("expected_active"));
    assert_eq!(body["expected_active"], Value::Null);
    assert_eq!(
        body["limits"]["maximum_candidates"].as_u64(),
        Some(u64::MAX)
    );
    assert_eq!(
        body["limits"]["maximum_device_io_bytes"].as_u64(),
        Some(u64::MAX)
    );
    assert_eq!(body["limits"]["deadline_ms"], 1);
}

#[tokio::test]
async fn ambiguous_identity_noncanonical_integer_unknown_fields_and_invalid_caps_refuse_without_network()
 {
    let mut invalid = vec![];
    for (field, value) in [
        ("generation", json!(1)),
        ("generation", json!("0")),
        ("generation", json!("01")),
        ("generation", json!("18446744073709551616")),
        ("idempotency_key", json!(" bad")),
        ("tenant", json!("system")),
        ("token", json!("secret")),
        ("request", Value::Null),
    ] {
        let mut args = args();
        args[field] = value;
        invalid.push(args);
    }
    let mut missing = args();
    missing["request"] = json!({});
    invalid.push(missing);
    for value in [
        json!(0),
        json!(1),
        json!("0"),
        json!("01"),
        json!("-1"),
        json!("1e2"),
        json!("18446744073709551616"),
        json!(u64::MAX.to_string()),
    ] {
        let mut args = args();
        args["request"]["expected_active"] = value;
        invalid.push(args);
    }
    for (field, value) in [
        ("generation", json!("1")),
        ("path", json!("private")),
        ("limits", Value::Null),
        ("limits", json!({"provider":"private"})),
    ] {
        let mut args = args();
        args["request"][field] = value;
        invalid.push(args);
    }
    for field in [
        "maximum_candidates",
        "maximum_device_io_bytes",
        "maximum_logical_io_bytes",
        "maximum_metadata_operations",
    ] {
        for value in [
            json!(1),
            json!("0"),
            json!("01"),
            json!("-1"),
            json!("18446744073709551616"),
            Value::Null,
        ] {
            let mut args = args();
            args["request"]["limits"] = json!({field:value});
            invalid.push(args);
        }
    }
    for limits in [
        json!({"deadline_ms":0}),
        json!({"deadline_ms":604800001u64}),
        json!({"deadline_ms":"1"}),
        json!({"maximum_tail_commits":0}),
        json!({"maximum_tail_commits":65}),
        json!({"maximum_tail_commits":"1"}),
    ] {
        let mut args = args();
        args["request"]["limits"] = limits;
        invalid.push(args);
    }
    for name in [ACTIVATE, ROLLBACK] {
        for args in &invalid {
            let (server, observed) = server(receipt(), 200, &[name], 65536);
            let result = call(server, name, args.clone()).await;
            assert_eq!(
                result["result"]["structuredContent"]["error"]["code"],
                "INVALID_REQUEST"
            );
            assert!(observed.requests.lock().unwrap().is_empty());
        }
    }
    let (server, observed) = server(receipt(), 200, &[ROLLBACK], 65536);
    let mut args = args();
    args["request"]["expected_active"] = Value::Null;
    assert_eq!(
        call(server, ROLLBACK, args).await["result"]["structuredContent"]["error"]["code"],
        "INVALID_REQUEST"
    );
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn original_error_is_safe_bounded_and_not_fabricated_build_progress_or_retry() {
    for name in [ACTIVATE, ROLLBACK] {
        let (server, observed) = server(fixture()["error"].clone(), 409, &[name], 65536);
        let result = call(server, name, args()).await;
        let value = &result["result"]["structuredContent"];
        assert_eq!(value["error"]["code"], "RETENTION_SWITCH_CAS");
        assert_eq!(value["error"]["trace_id"], "switch-error-trace");
        assert!(value.get("progress_status").is_none());
        assert!(value.get("retention_build_progress").is_none());
        assert!(!result.to_string().contains("sensitive"));
        assert!(!result.to_string().contains("credential/path"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
        let (server, observed) = support::server(receipt(), 200, &[name], 1);
        let result = call(server, name, args()).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "RESULT_TOO_LARGE"
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
