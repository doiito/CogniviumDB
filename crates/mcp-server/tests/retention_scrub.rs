use serde_json::{Value, json};
#[path = "support/retention.rs"]
mod support;
use support::{call, server};

const SCRUB: &str = "cognivium_retention_scrub";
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
