use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const ACTIVATE: &str = "cognivium_retention_activate";
const ROLLBACK: &str = "cognivium_retention_rollback";

fn receipt() -> Value {
    json!({"generation":u64::MAX,"commit_seq":u64::MAX,"state":"active",
        "trace_id":"original-switch-trace","idempotent_replay":true})
}

#[tokio::test]
async fn explicitly_enabled_switch_tools_deliver_original_exact_active_receipt() {
    for name in [ACTIVATE, ROLLBACK] {
        let (server, observed) = server(receipt(), 200, &[name], 65536);
        let result = call(server, name, json!({"generation":u64::MAX.to_string(),
            "idempotency_key":"stable-switch","request":{"expected_active":(u64::MAX-1).to_string()}})).await;
        assert!(result.get("error").is_none(), "switch tool must be registered");
        let value = &result["result"]["structuredContent"];
        assert_eq!(value["generation"], u64::MAX.to_string());
        assert_eq!(value["commit_seq"], u64::MAX.to_string());
        assert_eq!(value["state"], "active");
        assert_eq!(value["trace_id"], "original-switch-trace");
        assert_eq!(value["idempotent_replay"], true);
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}
