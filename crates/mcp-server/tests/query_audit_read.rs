use cognivium_client::HttpMethod;
use cognivium_mcp::capabilities::{DEFAULT_TOOLS, QUERY_AUDIT_HISTORY_TOOL};
use serde_json::{Value, json};

#[path = "support/retention.rs"]
mod support;
use support::{call, server};

fn entry(seq: u64, ordinal: u32) -> Value {
    let execution_id = "0123456789abcdef0123456789abcdef";
    let digest = vec![7u8; 32];
    json!({
        "audit": {
            "id": format!("query-audit:{execution_id}:{ordinal}"),
            "tenant_id": "tenant-a", "action": "query_page_prepared", "subject": "auditor-a",
            "object_ids": [], "outcome": "committed", "timestamp": i64::MIN, "commit_seq": seq,
        },
        "page": {
            "execution_id": execution_id, "page_ordinal": ordinal, "identity_digest": digest,
            "rule_stamp": {"generation": 1, "digest": digest},
            "authorization_digest": digest, "plan_digest": digest, "snapshot_seq": 1,
            "request_digest": digest, "publication": "materialized_page", "row_count": 2,
            "result_digest": digest,
        }
    })
}

fn page() -> Value {
    json!({"through_seq":u64::MAX, "entries":[entry(10, 0)], "next_after_seq":10})
}

#[tokio::test]
async fn tool_is_default_off_and_schema_is_closed_with_exact_decimal_fields() {
    let (default, observed) = server(page(), 200, DEFAULT_TOOLS, 65_536);
    let disabled = call(
        default,
        QUERY_AUDIT_HISTORY_TOOL,
        json!({"expected_tenant":"tenant-a"}),
    )
    .await;
    assert_eq!(disabled["error"]["code"], -32602);
    assert!(observed.requests.lock().unwrap().is_empty());
    let enabled = [QUERY_AUDIT_HISTORY_TOOL]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let catalog = cognivium_mcp::CapabilityCatalog::new(&enabled);
    let tool = catalog
        .tools()
        .iter()
        .find(|tool| tool.name == QUERY_AUDIT_HISTORY_TOOL)
        .unwrap();
    assert_eq!(tool.input_schema["additionalProperties"], false);
    assert_eq!(
        tool.input_schema["properties"]["after_seq"]["type"],
        "string"
    );
    assert_eq!(
        tool.output_schema.as_ref().unwrap()["additionalProperties"],
        false
    );
    assert_eq!(
        tool.output_schema.as_ref().unwrap()["properties"]["entries"]["items"]["additionalProperties"],
        false
    );
    assert_eq!(
        tool.output_schema.as_ref().unwrap()["properties"]["entries"]["items"]["properties"]["audit"]
            ["properties"]["timestamp"]["type"],
        "string"
    );
}

#[tokio::test]
async fn valid_page_has_exact_strings_and_a_single_authenticated_get() {
    let (mcp, observed) = server(page(), 200, &[QUERY_AUDIT_HISTORY_TOOL], 65_536);
    let result = call(
        mcp,
        QUERY_AUDIT_HISTORY_TOOL,
        json!({"expected_tenant":"tenant-a", "max_rows":1}),
    )
    .await;
    let content = &result["result"]["structuredContent"];
    assert_eq!(content["through_seq"], u64::MAX.to_string());
    assert_eq!(content["next_after_seq"], "10");
    assert_eq!(
        content["entries"][0]["audit"]["timestamp"],
        i64::MIN.to_string()
    );
    assert_eq!(content["entries"][0]["audit"]["commit_seq"], "10");
    assert_eq!(content["entries"][0]["page"]["snapshot_seq"], "1");
    assert_eq!(
        content["entries"][0]["page"]["rule_stamp"]["generation"],
        "1"
    );
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, HttpMethod::Get);
    assert!(requests[0].body.is_none());
    assert!(
        requests[0]
            .url
            .contains("/v1/audit/query-pages?after_seq=0&max_rows=1")
    );
}

#[tokio::test]
async fn malformed_arguments_are_rejected_before_upstream() {
    for args in [
        json!({}),
        json!({"expected_tenant":""}),
        json!({"expected_tenant":"tenant-a", "after_seq":1}),
        json!({"expected_tenant":"tenant-a", "after_seq":"01"}),
        json!({"expected_tenant":"tenant-a", "after_seq":"18446744073709551616"}),
        json!({"expected_tenant":"tenant-a", "after_seq":"2", "through_seq":"1"}),
        json!({"expected_tenant":"tenant-a", "through_seq":"-1"}),
        json!({"expected_tenant":"tenant-a", "max_rows":0}),
        json!({"expected_tenant":"tenant-a", "max_materialized_bytes":16777217}),
        json!({"expected_tenant":"tenant-a", "deadline_ms":30001}),
        json!({"expected_tenant":"tenant-a", "idempotency_key":"write-key"}),
        json!({"expected_tenant":"tenant-a", "tenant":"tenant-b"}),
    ] {
        let (mcp, observed) = server(page(), 200, &[QUERY_AUDIT_HISTORY_TOOL], 65_536);
        let result = call(mcp, QUERY_AUDIT_HISTORY_TOOL, args).await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "INVALID_REQUEST"
        );
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn typed_upstream_rejects_tenant_head_and_envelope_tampering() {
    for (body, expected_tenant) in [
        (page(), "tenant-b"),
        (
            json!({"through_seq":9, "entries":[entry(10, 0)], "next_after_seq":10}),
            "tenant-a",
        ),
        (
            json!({"through_seq":10, "entries":[entry(10, 0)], "next_after_seq":9}),
            "tenant-a",
        ),
    ] {
        let (mcp, observed) = server(body, 200, &[QUERY_AUDIT_HISTORY_TOOL], 65_536);
        let result = call(
            mcp,
            QUERY_AUDIT_HISTORY_TOOL,
            json!({"expected_tenant":expected_tenant, "max_rows":1}),
        )
        .await;
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "UPSTREAM_PROTOCOL"
        );
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn upstream_403_and_complete_result_cap_are_safe() {
    let error = json!({"code":"FORBIDDEN", "retryable":false,
        "message":"secret physical detail", "trace_id":"audit-trace"});
    let (mcp, observed) = server(error, 403, &[QUERY_AUDIT_HISTORY_TOOL], 65_536);
    let value = call(
        mcp,
        QUERY_AUDIT_HISTORY_TOOL,
        json!({"expected_tenant":"tenant-a"}),
    )
    .await;
    assert_eq!(
        value["result"]["structuredContent"]["error"]["code"],
        "FORBIDDEN"
    );
    assert!(!value.to_string().contains("secret physical"));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);

    let (mcp, observed) = server(page(), 200, &[QUERY_AUDIT_HISTORY_TOOL], 128);
    let value = call(
        mcp,
        QUERY_AUDIT_HISTORY_TOOL,
        json!({"expected_tenant":"tenant-a"}),
    )
    .await;
    assert_eq!(
        value["result"]["structuredContent"]["error"]["code"],
        "RESULT_TOO_LARGE"
    );
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}
