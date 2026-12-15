use cognivium_client::{
    RetentionReclamationContinuation, encode_retention_reclamation_continuation,
};
use cognivium_mcp::capabilities::*;
use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};
const PLAN: &str = "cognivium_retention_reclamation_plan";
const RECLAIM: &str = "cognivium_retention_reclaim";
const DISCARD: &str = "cognivium_retention_discard_failed";

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-reclamation.json"
    ))
    .unwrap()
}
fn args(name: &str) -> Value {
    if name == PLAN {
        return json!({"request":{"operation":"reclaim_retired"}});
    }
    let mut request = json!({"generations":["1",u64::MAX.to_string()],"expected_catalog_revision":u64::MAX.to_string()});
    if name == RECLAIM {
        request["minimum_retired_commits"] = json!("1");
    }
    json!({"idempotency_key":"original-key","request":request})
}
fn kind(name: &str) -> &str {
    match name {
        PLAN => "plan",
        RECLAIM => "reclaim",
        _ => "discard",
    }
}

#[tokio::test]
async fn explicitly_enabled_tools_preserve_u64_body_keys_and_only_decimal_output() {
    for name in [PLAN, RECLAIM, DISCARD] {
        let (server, observed) = server(
            fixture()[format!("{}_response", kind(name))].clone(),
            200,
            &[name],
            65536,
        );
        let result = call(server, name, args(name)).await;
        assert!(result.get("error").is_none());
        assert_ne!(result["result"]["isError"], true);
        let content = &result["result"]["structuredContent"];
        if name == PLAN {
            for field in ["revision", "observed_head"] {
                assert_eq!(content[field], u64::MAX.to_string());
            }
            assert_eq!(content["rows"][0]["generation"], "1");
            assert_eq!(content["rows"][0]["artifact_bytes"], u64::MAX.to_string());
            assert!(content["rows"][1]["retired_at"].is_null());
            assert_eq!(content["examined"], 2);
        } else {
            assert_eq!(
                content["receipt"]["generations"],
                json!(["1", u64::MAX.to_string()])
            );
            assert_eq!(content["receipt"]["commit_seq"], u64::MAX.to_string());
            assert_eq!(
                content["physical_progress"]["quarantined_bytes"],
                u64::MAX.to_string()
            );
        }
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        if name == PLAN {
            assert_eq!(body, fixture()["plan_request"]);
            assert!(
                !requests[0]
                    .headers
                    .iter()
                    .any(|h| h.name() == "idempotency-key")
            );
        } else {
            assert_eq!(body["generations"][1].as_u64(), Some(u64::MAX));
            assert_eq!(body["expected_catalog_revision"].as_u64(), Some(u64::MAX));
            assert_eq!(
                requests[0]
                    .headers
                    .iter()
                    .find(|h| h.name() == "idempotency-key")
                    .unwrap()
                    .value(),
                "original-key"
            );
        }
    }
}

#[tokio::test]
async fn all_three_tools_are_default_off_before_any_transport_or_argument_decoding() {
    for name in [PLAN, RECLAIM, DISCARD] {
        let (server, observed) = server(Value::Null, 200, DEFAULT_TOOLS, 65536);
        // Use an object so the protocol decoder reaches the tool allowlist.
        let result = call(server, name, json!({"request":null})).await;
        assert_eq!(result["error"]["code"], -32602);
        assert_eq!(result["error"]["message"], "tool is not enabled");
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[test]
fn schemas_are_closed_exact_and_destructive_only_for_explicit_terminal_writes() {
    assert_eq!(
        [
            RETENTION_RECLAMATION_PLAN_TOOL,
            RETENTION_RECLAIM_TOOL,
            RETENTION_DISCARD_FAILED_TOOL
        ],
        [PLAN, RECLAIM, DISCARD]
    );
    assert_eq!(ALL_TOOLS.len(), 35);
    assert_eq!(DEFAULT_TOOLS.len(), 5);
    let catalog = CapabilityCatalog::new(
        &[PLAN, RECLAIM, DISCARD]
            .map(str::to_string)
            .into_iter()
            .collect(),
    );
    assert_eq!(catalog.tools().len(), 3);
    for tool in catalog.tools() {
        let plan = tool.name == PLAN;
        assert_eq!(tool.input_schema["additionalProperties"], false);
        assert_eq!(
            tool.input_schema["required"],
            if plan {
                json!(["request"])
            } else {
                json!(["idempotency_key", "request"])
            }
        );
        let request = &tool.input_schema["properties"]["request"];
        assert_eq!(request["additionalProperties"], false);
        assert_eq!(
            request["properties"]["limits"]["additionalProperties"],
            false
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().read_only_hint,
            Some(plan)
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().destructive_hint,
            Some(!plan)
        );
        assert_eq!(
            tool.annotations.as_ref().unwrap().idempotent_hint,
            Some(true)
        );
        let output = tool.output_schema.as_ref().unwrap();
        assert_eq!(output["additionalProperties"], false);
        if plan {
            assert_eq!(request["required"], json!(["operation"]));
            assert_eq!(
                output["properties"]["continuation"]["type"],
                json!(["string", "null"])
            );
            assert_eq!(
                output["properties"]["rows"]["items"]["additionalProperties"],
                false
            );
        } else {
            assert_eq!(request["properties"]["generations"]["maxItems"], 256);
            assert_eq!(
                output["properties"]["receipt"]["additionalProperties"],
                false
            );
            assert_eq!(
                output["properties"]["physical_progress"]["anyOf"][0]["additionalProperties"],
                false
            );
            assert!(tool.description.as_ref().unwrap().contains("original key"));
        }
    }
}

#[tokio::test]
async fn exact_resource_limits_and_opaque_continuation_roundtrip_without_float_coercion() {
    let token:RetentionReclamationContinuation=serde_json::from_value(json!({"observed_head":u64::MAX,"cursor":{"version":1,"catalog_epoch":vec![1;16],"revision":u64::MAX,"after_generation":2,"state":null,"authentication":vec![2;32]}})).unwrap();
    let encoded = encode_retention_reclamation_continuation(&token).unwrap();
    let mut body = fixture()["plan_response"].clone();
    body["rows"] = json!([{"generation":3,"state":"failed","retired_at":null,"artifact_bytes":null,"disposition":"incompatible_lifecycle"}]);
    body["examined"] = json!(1);
    let mut next = token;
    next.cursor.after_generation = 3;
    body["continuation"] = serde_json::to_value(next).unwrap();
    let (server, observed) = server(body, 200, &[PLAN], 65536);
    let mut args = args(PLAN);
    args["request"]["continuation"] = json!(encoded);
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        args["request"]["limits"][field] = json!(u64::MAX.to_string());
    }
    let result = call(server, PLAN, args).await;
    assert_eq!(
        result["result"]["structuredContent"]["continuation"],
        encode_retention_reclamation_continuation(&next).unwrap()
    );
    let requests = observed.requests.lock().unwrap();
    let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    assert_eq!(body["continuation"], encoded);
    for field in [
        "maximum_candidates",
        "maximum_logical_io_bytes",
        "maximum_device_io_bytes",
        "maximum_metadata_operations",
    ] {
        assert_eq!(body["limits"][field].as_u64(), Some(u64::MAX));
    }
}

#[tokio::test]
async fn noncanonical_decimal_identity_policy_unknown_and_oversized_sets_have_zero_network() {
    let mut invalid = vec![
        (PLAN, json!({})),
        (PLAN, json!({"request":null})),
        (PLAN, json!({"request":{}})),
        (
            PLAN,
            json!({"request":{"operation":"discard_failed","minimum_retired_commits":"2"}}),
        ),
    ];
    for name in [PLAN, RECLAIM, DISCARD] {
        for field in ["tenant", "path", "provider", "token"] {
            let mut a = args(name);
            a[field] = json!("sensitive");
            invalid.push((name, a));
            let mut a = args(name);
            a["request"][field] = json!("sensitive");
            invalid.push((name, a));
        }
        for value in [
            json!(1),
            json!(1.0),
            json!("0"),
            json!("01"),
            json!(" 1"),
            json!("1e2"),
            json!("18446744073709551616"),
            Value::Null,
        ] {
            let mut a = args(name);
            a["request"]["minimum_retired_commits"] = value.clone();
            invalid.push((name, a));
            if name != PLAN {
                let mut a = args(name);
                a["request"]["generations"][0] = value.clone();
                invalid.push((name, a));
                let mut a = args(name);
                a["request"]["expected_catalog_revision"] = value.clone();
                invalid.push((name, a));
            }
            let mut a = args(name);
            a["request"]["limits"]["maximum_candidates"] = value;
            invalid.push((name, a));
        }
    }
    let mut a = args(PLAN);
    a["idempotency_key"] = json!("not-a-write");
    invalid.push((PLAN, a));
    for generations in [
        json!([]),
        json!(["2", "1"]),
        json!(["1", "1"]),
        json!(vec!["1"; 257]),
    ] {
        let mut a = args(RECLAIM);
        a["request"]["generations"] = generations;
        invalid.push((RECLAIM, a));
    }
    for key in ["", " key", "key\n"] {
        let mut a = args(DISCARD);
        a["idempotency_key"] = json!(key);
        invalid.push((DISCARD, a));
    }
    for (name, args) in invalid {
        let (server, observed) = server(Value::Null, 200, &[name], 65536);
        let result = call(server, name, args).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"], "INVALID_REQUEST",
            "{name} {result}"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn replay_null_and_unknown_commit_errors_and_output_cap_never_invent_progress() {
    for name in [RECLAIM, DISCARD] {
        let mut receipt = fixture()[format!("{}_response", kind(name))].clone();
        receipt["receipt"]["idempotent_replay"] = json!(true);
        receipt["physical_progress"] = Value::Null;
        let (server, observed) = server(receipt, 200, &[name], 65536);
        let result = call(server, name, args(name)).await;
        assert!(result["result"]["structuredContent"]["physical_progress"].is_null());
        assert_eq!(
            result["result"]["structuredContent"]["receipt"]["idempotent_replay"],
            true
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    for name in [PLAN, RECLAIM, DISCARD] {
        for (status, code, retryable) in [
            (409, "RETENTION_CATALOG_CURSOR", false),
            (503, "RETENTION_OPERATION_BUSY", true),
            (500, "RECOVERY_REQUIRED", false),
        ] {
            let (server, observed) = server(
                json!({"code":code,"retryable":retryable,"message":"sensitive/path","trace_id":"original","details":{"path":"sensitive"}}),
                status,
                &[name],
                65536,
            );
            let result = call(server, name, args(name)).await;
            assert_eq!(result["result"]["structuredContent"]["error"]["code"], code);
            assert_eq!(
                result["result"]["structuredContent"]["error"]["retryable"],
                retryable
            );
            assert!(!result.to_string().contains("sensitive"));
            assert!(
                result["result"]["structuredContent"]
                    .get("physical_progress")
                    .is_none()
            );
            assert_eq!(observed.requests.lock().unwrap().len(), 1);
        }
        let (server, observed) = server(
            fixture()[format!("{}_response", kind(name))].clone(),
            200,
            &[name],
            1,
        );
        let result = call(server, name, args(name)).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "RESULT_TOO_LARGE"
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn forged_success_is_rejected_by_typed_sdk_before_mcp_publishes_receipt() {
    for name in [PLAN, RECLAIM, DISCARD] {
        let mut body = fixture()[format!("{}_response", kind(name))].clone();
        if name == PLAN {
            body["rows"][0]["generation"] = json!(0);
        } else {
            body["physical_progress"] = Value::Null;
        }
        let (server, observed) = server(body, 200, &[name], 65536);
        let result = call(server, name, args(name)).await;
        assert_eq!(result["result"]["isError"], true);
        assert!(
            result["result"]["structuredContent"]
                .get("receipt")
                .is_none()
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
