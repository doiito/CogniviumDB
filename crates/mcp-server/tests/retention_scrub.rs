use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const SCRUB: &str = "cognivium_retention_scrub";
#[path = "retention_scrub/raw.rs"]
mod raw;
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-scrub.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn explicitly_enabled_scrub_is_registered_and_returns_only_exact_base_proof() {
    let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 65536);
    let result = call(server, SCRUB, json!({"generation":u64::MAX.to_string()})).await;
    assert!(
        result.get("error").is_none(),
        "scrub tool must be registered"
    );
    let value = &result["result"]["structuredContent"];
    assert_eq!(value["generation"], u64::MAX.to_string());
    assert_eq!(value["base_seq"], u64::MAX.to_string());
    assert_eq!(value["scope"], "base_artifact");
    assert_eq!(value["full_artifact"], true);
    assert_eq!(value["device_write_bytes"], "0");
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn scrub_is_default_off_and_disabled_requests_never_reach_transport() {
    let (server, observed) = server(
        fixture()["response"].clone(),
        200,
        cognivium_mcp::capabilities::DEFAULT_TOOLS,
        65536,
    );
    let result = call(server, SCRUB, json!({"generation":"1","request":null})).await;
    assert_eq!(result["error"]["code"], -32602);
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[test]
fn closed_schemas_and_annotations_describe_opt_in_readonly_fresh_base_inspection() {
    use cognivium_mcp::capabilities::{ALL_TOOLS, CapabilityCatalog, RETENTION_SCRUB_TOOL};
    assert_eq!(RETENTION_SCRUB_TOOL, SCRUB);
    assert!(ALL_TOOLS.contains(&SCRUB));
    let catalog = CapabilityCatalog::new(&[SCRUB.to_string()].into_iter().collect());
    let tool = &catalog.tools()[0];
    assert_eq!(catalog.tools().len(), 1);
    assert_eq!(tool.input_schema["required"], json!(["generation"]));
    assert_eq!(tool.input_schema["additionalProperties"], false);
    assert!(
        tool.input_schema["properties"]
            .get("idempotency_key")
            .is_none()
    );
    let request = &tool.input_schema["properties"]["request"];
    assert_eq!(request["additionalProperties"], false);
    let limits = &request["properties"]["limits"];
    assert_eq!(limits["additionalProperties"], false);
    assert_eq!(limits["properties"].as_object().unwrap().len(), 5);
    for (field, value) in fixture()["request"]["limits"].as_object().unwrap() {
        let schema = &limits["properties"][field];
        if field == "deadline_ms" {
            assert_eq!(schema["default"], value.clone());
            assert_eq!(schema["maximum"], 604800000);
        } else {
            assert_eq!(schema["type"], "string");
            assert_eq!(schema["default"], value.as_u64().unwrap().to_string());
        }
    }
    let output = tool.output_schema.as_ref().unwrap();
    assert_eq!(output["required"].as_array().unwrap().len(), 15);
    assert_eq!(output["additionalProperties"], false);
    for field in fixture()["response"].as_object().unwrap().keys() {
        assert!(
            output["required"]
                .as_array()
                .unwrap()
                .contains(&json!(field))
        );
        if !["state", "scope", "full_artifact"].contains(&field.as_str()) {
            assert_eq!(output["properties"][field]["type"], "string");
        }
    }
    assert_eq!(output["properties"]["scope"]["const"], "base_artifact");
    assert_eq!(output["properties"]["full_artifact"]["const"], true);
    assert_eq!(output["properties"]["device_write_bytes"]["const"], "0");
    assert_eq!(
        output["properties"]["state"]["enum"],
        json!(["ready", "active", "retired"])
    );
    let annotations = tool.annotations.as_ref().unwrap();
    assert_eq!(annotations.read_only_hint, Some(true));
    assert_eq!(annotations.destructive_hint, Some(false));
    assert_eq!(annotations.open_world_hint, Some(false));
    assert!(
        tool.description
            .as_ref()
            .unwrap()
            .contains("fresh physical")
    );
}

#[tokio::test]
async fn four_decimal_resource_limits_are_exact_and_no_key_or_query_is_sent() {
    let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 65536);
    let mut limits = json!({"deadline_ms":604800000});
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        limits[field] = u64::MAX.to_string().into();
    }
    let result = call(
        server,
        SCRUB,
        json!({"generation":u64::MAX.to_string(),"request":{"limits":limits}}),
    )
    .await;
    assert_eq!(result["result"]["structuredContent"]["full_artifact"], true);
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].url.ends_with("/18446744073709551615/scrub"));
    assert!(!requests[0].url.contains('?'));
    assert!(
        !requests[0]
            .headers
            .iter()
            .any(|h| h.name() == "idempotency-key")
    );
    let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        assert_eq!(body["limits"][field].as_u64(), Some(u64::MAX));
    }
    assert_eq!(body["limits"]["deadline_ms"], 604800000);
}

#[tokio::test]
async fn null_arguments_are_rejected_by_the_protocol_before_scrub_dispatch() {
    let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 65536);
    let result = call(server, SCRUB, Value::Null).await;
    assert_eq!(result["id"], 1);
    assert_eq!(result["error"]["code"], -32602);
    assert!(result.get("result").is_none());
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn noncanonical_targets_ambiguous_identity_bad_shape_and_limits_refuse_without_network() {
    let mut invalid = vec![
        json!({}),
        json!({"generation":"1","request":null}),
        json!({"generation":"1","request":[]}),
    ];
    for value in [
        json!(0),
        json!(1),
        json!("0"),
        json!("01"),
        json!("1e2"),
        json!(" 1"),
        json!("18446744073709551616"),
        Value::Null,
    ] {
        invalid.push(json!({"generation":value}));
    }
    for field in ["idempotency_key", "tenant", "token", "path"] {
        invalid.push(json!({"generation":"1",field:"untrusted"}));
    }
    for field in ["generation", "path", "tenant", "maximum_tail_commits"] {
        invalid.push(json!({"generation":"1","request":{field:1}}));
    }
    for limits in [
        Value::Null,
        json!([]),
        json!({"unknown":1}),
        json!({"deadline_ms":0}),
        json!({"deadline_ms":604800001u64}),
        json!({"deadline_ms":"1"}),
        json!({"deadline_ms":1.0}),
    ] {
        invalid.push(json!({"generation":"1","request":{"limits":limits}}));
    }
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        for value in [
            json!(1),
            json!(1.0),
            json!("0"),
            json!("01"),
            json!("1e2"),
            json!("-1"),
            json!("18446744073709551616"),
            Value::Null,
        ] {
            invalid.push(json!({"generation":"1","request":{"limits":{field:value}}}));
        }
    }
    for args in invalid {
        let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 65536);
        let result = call(server, SCRUB, args).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn errors_and_result_cap_are_finite_redacted_and_never_retry_or_invent_progress() {
    for (status, code, retryable) in [
        (408, "DEADLINE_EXCEEDED", false),
        (503, "RETENTION_OPERATION_BUSY", true),
        (500, "CORRUPTION", false),
    ] {
        let error = json!({"code":code,"retryable":retryable,"message":"sensitive/path/token", "trace_id":"scrub-trace","details":{"private":"sensitive"}});
        let (server, observed) = server(error, status, &[SCRUB], 65536);
        let result = call(server, SCRUB, json!({"generation":"1"})).await;
        let value = &result["result"]["structuredContent"];
        assert_eq!(value["error"]["code"], code);
        assert_eq!(value["error"]["retryable"], retryable);
        assert!(value.get("retention_build_progress").is_none());
        assert!(value.get("full_artifact").is_none());
        assert!(!result.to_string().contains("sensitive"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let (server, observed) = server(fixture()["response"].clone(), 200, &[SCRUB], 1);
    let result = call(server, SCRUB, json!({"generation":u64::MAX.to_string()})).await;
    assert_eq!(
        result["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn forged_success_is_rejected_before_it_becomes_mcp_proof() {
    for (field, value) in [
        ("scope", json!("full_database")),
        ("full_artifact", json!(false)),
        ("device_write_bytes", json!(1)),
        ("generation", json!(1)),
    ] {
        let mut receipt = fixture()["response"].clone();
        receipt[field] = value;
        let (server, observed) = server(receipt, 200, &[SCRUB], 65536);
        let result = call(server, SCRUB, json!({"generation":u64::MAX.to_string()})).await;
        assert_eq!(result["result"]["isError"], true);
        assert!(
            result["result"]["structuredContent"]
                .get("full_artifact")
                .is_none()
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
