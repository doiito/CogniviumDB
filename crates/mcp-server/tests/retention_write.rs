use cognivium_mcp::capabilities::{CapabilityCatalog, DEFAULT_TOOLS, RETENTION_GENERATION_TOOL};
use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const REGISTER: &str = "cognivium_retention_register";
const BUILD: &str = "cognivium_retention_build";
const FAIL: &str = "cognivium_retention_fail";

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-write.json"
    ))
    .unwrap()
}

#[tokio::test]
async fn explicitly_enabled_management_tool_delivers_original_exact_receipt() {
    let receipt = json!({"generation": u64::MAX, "state": "building", "commit_seq": u64::MAX,
        "trace_id": "original-trace", "idempotent_replay": true});
    let (server, observed) = server(receipt, 200, &[REGISTER], 65536);
    let result = call(
        server,
        REGISTER,
        json!({"idempotency_key": "stable-register", "request": {
            "provider": "retention.paged", "options_json": "{\"version\":1}"
        }}),
    )
    .await;
    assert!(
        result.get("error").is_none(),
        "management tool must be registered: {result}"
    );
    assert_eq!(
        result["result"]["structuredContent"]["generation"],
        u64::MAX.to_string()
    );
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn management_tools_are_default_off_and_have_no_upstream_side_effect() {
    for name in [REGISTER, BUILD, FAIL] {
        let (server, observed) = server(json!({}), 200, DEFAULT_TOOLS, 65536);
        let result = call(server, name, json!({})).await;
        assert_eq!(result["error"]["code"], -32602);
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn management_schemas_are_closed_opt_in_exact_and_conservatively_destructive() {
    let names = [REGISTER, BUILD, FAIL]
        .into_iter()
        .map(ToString::to_string)
        .collect();
    let catalog = CapabilityCatalog::new(&names);
    assert_eq!(catalog.tools().len(), 3);
    for tool in catalog.tools() {
        assert_eq!(tool.input_schema["additionalProperties"], false);
        assert_eq!(
            tool.output_schema.as_ref().unwrap()["additionalProperties"],
            false
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().read_only_hint,
            Some(false)
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().idempotent_hint,
            Some(true)
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().destructive_hint,
            Some(tool.name == FAIL)
        );
        assert!(
            tool.input_schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("idempotency_key"))
        );
        if tool.name == BUILD {
            assert_eq!(
                tool.input_schema["properties"]["request"]["properties"]["maximum_candidates"]["type"],
                "string"
            );
            assert_eq!(
                tool.input_schema["properties"]["request"]["properties"]["maximum_candidates"]["default"],
                "10000000"
            );
        }
    }
}

#[tokio::test]
async fn build_and_fail_preserve_full_width_generation_and_original_operation_state() {
    for (name, state, request) in [
        (
            BUILD,
            "ready",
            json!({"maximum_candidates": u64::MAX.to_string(), "maximum_external_scratch_bytes":"0"}),
        ),
        (FAIL, "failed", json!({"failure_code":"BUILD_FAILED"})),
    ] {
        let (server, observed) = server(fixture()[state].clone(), 200, &[name], 65536);
        let result = call(server, name, json!({"generation":u64::MAX.to_string(), "idempotency_key":"stable-key", "request":request})).await;
        let result = &result["result"]["structuredContent"];
        assert_eq!(result["generation"], u64::MAX.to_string());
        assert_eq!(result["commit_seq"], u64::MAX.to_string());
        assert_eq!(result["state"], state);
        assert_eq!(result["idempotent_replay"], true);
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].max_response_bytes, 4096);
        assert!(requests[0].url.ends_with(&format!(
            "/18446744073709551615/{}",
            if name == BUILD { "build" } else { "fail" }
        )));
        let wire: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        if name == BUILD {
            assert_eq!(wire["maximum_candidates"].as_u64(), Some(u64::MAX));
            assert_eq!(wire["maximum_external_scratch_bytes"], 0);
            assert_eq!(wire["deadline_ms"], 3600000);
        }
    }
}

#[tokio::test]
async fn original_provider_options_json_is_forwarded_without_losing_integers_or_duplicates() {
    let raw = r#"{ "version":1, "custom":18446744073709551615, "custom":2 }"#;
    let (server, observed) = server(fixture()["building"].clone(), 200, &[REGISTER], 65536);
    let result = call(server, REGISTER, json!({"idempotency_key":"key", "request":{"provider":"retention.paged", "options_json":raw}})).await;
    assert_eq!(result["result"]["structuredContent"]["state"], "building");
    let requests = observed.requests.lock().unwrap();
    assert!(
        std::str::from_utf8(requests[0].body.as_ref().unwrap())
            .unwrap()
            .contains(raw)
    );
}

#[tokio::test]
async fn noncanonical_numbers_scope_injection_limits_and_keys_are_refused_before_network() {
    let mut invalid = vec![
        json!({"generation":1,"idempotency_key":"key"}),
        json!({"generation":"0","idempotency_key":"key"}),
        json!({"generation":"01","idempotency_key":"key"}),
        json!({"generation":"18446744073709551616","idempotency_key":"key"}),
        json!({"generation":"1","idempotency_key":" key"}),
        json!({"generation":"1","idempotency_key":"key","tenant":"system"}),
        json!({"generation":"1","idempotency_key":"key","request":{"path":"private"}}),
    ];
    for value in [
        json!(1),
        json!("01"),
        json!("1e2"),
        json!("-1"),
        json!("18446744073709551616"),
        json!("0"),
    ] {
        invalid.push(json!({"generation":"1","idempotency_key":"key", "request":{"maximum_candidates":value}}));
    }
    for args in invalid {
        let (server, observed) = server(json!({}), 200, &[BUILD], 65536);
        let result = call(server, BUILD, args).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
    for value in ["[]", "{} trailing"] {
        let (server, observed) = server(json!({}), 200, &[REGISTER], 65536);
        let result = call(server, REGISTER, json!({"idempotency_key":"key", "request":{"provider":"retention.paged","options_json":value}})).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn oversized_options_are_rejected_within_original_cli_message_limit_without_network() {
    // Separate field validation from the smaller framing cap used by other tests.
    // Use the CLI's existing default, not an increased product/test gate.
    use clap::Parser;
    let cli = cognivium_mcp::config::Cli::try_parse_from([
        "cognivium-mcp",
        "--base-url",
        "https://db.example",
    ])
    .unwrap();
    assert_eq!(cli.max_request_bytes, 4 * 1024 * 1024);
    let (server, observed) = support::server_with_message_limit(
        json!({}),
        200,
        &[REGISTER],
        65536,
        cli.max_request_bytes,
    );
    let result = support::call_with_message_limit(
        server,
        REGISTER,
        json!({"idempotency_key":"key", "request":{
            "provider":"retention.paged", "options_json":"x".repeat(65537)
        }}),
        cli.max_request_bytes,
    )
    .await;
    assert_eq!(
        result["result"]["structuredContent"]["error"]["code"],
        "INVALID_REQUEST"
    );
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn physical_failure_progress_is_exact_redacted_and_never_an_automatic_retry() {
    let fixture = fixture();
    let mut error = fixture["build_error"].clone();
    error["details"]["retention_build_progress_v1"] =
        json!(serde_json::to_string(&fixture["progress"]).unwrap());
    error["details"]["private"] = json!("credential/path/private");
    let (server, observed) = server(error, 503, &[BUILD], 65536);
    let result = call(
        server,
        BUILD,
        json!({"generation":"1","idempotency_key":"retry"}),
    )
    .await;
    let result = &result["result"]["structuredContent"];
    assert_eq!(result["error"]["code"], "IO_OPERATION_LIMIT");
    assert_eq!(result["error"]["trace_id"], "build-error-trace");
    assert_eq!(result["progress_status"], "observed");
    assert_eq!(
        result["retention_build_progress"]["recovered_publication_bytes"],
        u64::MAX.to_string()
    );
    assert_eq!(
        result["retention_build_progress"]["remaining_candidates"],
        "0"
    );
    assert_eq!(
        result["retention_build_progress"]["io"]["completed_write_bytes"],
        u64::MAX.to_string()
    );
    assert!(!result.to_string().contains("sensitive"));
    assert!(!result.to_string().contains("credential"));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn invalid_and_missing_progress_keep_original_error_with_explicit_unknown_observation() {
    for (detail, expected) in [
        (None, "unavailable"),
        (Some("{}"), "invalid"),
        (Some("{\"version\":2}"), "invalid"),
    ] {
        let mut error = fixture()["build_error"].clone();
        if let Some(detail) = detail {
            error["details"]["retention_build_progress_v1"] = json!(detail);
        }
        let (server, _) = server(error, 503, &[BUILD], 65536);
        let result = call(
            server,
            BUILD,
            json!({"generation":"1","idempotency_key":"retry"}),
        )
        .await;
        let result = &result["result"]["structuredContent"];
        assert_eq!(result["error"]["code"], "IO_OPERATION_LIMIT");
        assert_eq!(result["progress_status"], expected);
        assert_eq!(result["retention_build_progress"], Value::Null);
    }
}

#[tokio::test]
async fn complete_error_result_including_progress_and_legacy_tools_obeys_normal_result_cap() {
    for name in [BUILD, RETENTION_GENERATION_TOOL] {
        let mut error = fixture()["build_error"].clone();
        if name == BUILD {
            error["details"]["retention_build_progress_v1"] =
                json!(serde_json::to_string(&fixture()["progress"]).unwrap());
        } else {
            error["code"] = json!("A".repeat(1000));
        }
        let (server, observed) = server(error, 503, &[name], 512);
        let args = if name == BUILD {
            json!({"generation":"1","idempotency_key":"key"})
        } else {
            json!({"generation":"1"})
        };
        let result = call(server, name, args).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "RESULT_TOO_LARGE"
        );
        assert!(result.to_string().len() < 1024);
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
