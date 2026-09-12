use std::time::Duration;

use cognivium_client::{Client, ClientConfig, ClientError};
use serde_json::{Value, json};

#[tokio::test]
async fn live_service_contract() {
    let Ok(base_url) = std::env::var("COGNIVIUM_CLIENT_E2E_BASE_URL") else {
        eprintln!("skipped: COGNIVIUM_CLIENT_E2E_BASE_URL is not set");
        return;
    };
    let token = std::env::var("COGNIVIUM_CLIENT_E2E_TOKEN").unwrap();
    let client = Client::new(
        ClientConfig::builder(&base_url, token)
            .allow_insecure_loopback(true)
            .request_timeout(Duration::from_secs(10))
            .build()
            .unwrap(),
    )
    .unwrap();
    let resource = json!({
        "id": "sdk-rust-resource",
        "payload": {"kind": "resource", "iri": "urn:sdk:rust", "scope": "client-e2e"},
        "attributes": {"language": "rust"}
    });
    let first: Value = client
        .upsert_resource("sdk-rust-resource-1", &resource)
        .await
        .unwrap();
    let replay: Value = client
        .upsert_resource("sdk-rust-resource-1", &resource)
        .await
        .unwrap();
    assert_eq!(first["id"], replay["id"]);
    assert_eq!(first["commit_seq"], replay["commit_seq"]);
    assert_eq!(first["idempotent_replay"], false);
    assert_eq!(replay["idempotent_replay"], true);
    let stored: Value = client
        .get_resource("sdk-rust-resource", None)
        .await
        .unwrap();
    assert_eq!(stored["id"], "sdk-rust-resource");

    let memory = json!({
        "id": "sdk-rust-memory",
        "kind": "episodic",
        "agent_id": "sdk-rust-agent",
        "content": {"result": "ok"},
        "source_digest": "sha256:12345678"
    });
    let memory_write: Value = client
        .upsert_memory("sdk-rust-memory-1", &memory)
        .await
        .unwrap();
    let memories: Value = client.list_memories(Some("sdk-rust-agent")).await.unwrap();
    assert_eq!(memories.as_array().unwrap().len(), 1);
    assert_eq!(memories[0]["id"], "sdk-rust-memory");
    let searched: Value = client
        .search_memories(&json!({"agent_id": "sdk-rust-agent"}))
        .await
        .unwrap();
    assert_eq!(searched["records"][0]["id"], "sdk-rust-memory");
    let events: Value = client
        .outbox(Some("sdk-rust-consumer"), None, Some(100))
        .await
        .unwrap();
    assert!(events.as_array().unwrap().len() >= 2);
    let _: Value = client
        .ack_outbox(
            "sdk-rust-outbox-1",
            &json!({
                "consumer": "sdk-rust-consumer",
                "acknowledged_seq": memory_write["commit_seq"]
            }),
        )
        .await
        .unwrap();

    let unauthorized = Client::new(
        ClientConfig::builder(base_url, "wrong-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap(),
    )
    .unwrap()
    .query::<_, Value>(&json!({"cypher": "RETURN 1"}))
    .await
    .unwrap_err();
    let ClientError::Server(error) = unauthorized else {
        panic!("expected server authorization error, got {unauthorized:?}");
    };
    assert_eq!(error.code, "UNAUTHORIZED");
}
