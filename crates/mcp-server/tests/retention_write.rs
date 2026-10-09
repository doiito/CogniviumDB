use serde_json::json;
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const REGISTER: &str = "cognivium_retention_register";
const BUILD: &str = "cognivium_retention_build";
const FAIL: &str = "cognivium_retention_fail";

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
