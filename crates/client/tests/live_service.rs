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
    let client = Client::new(client_config(&base_url, token)).unwrap();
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
    let feedback: Value = client
        .record_memory_feedback(
            "sdk-rust-feedback-1",
            &json!({
                "target": {"target_type": "memory", "memory_id": "sdk-rust-memory", "version": 1},
                "actor_kind": "user",
                "signal": "helpful",
                "reason": "Rust SDK live feedback"
            }),
        )
        .await
        .unwrap();
    let feedback_id = feedback["id"].as_str().unwrap();
    if let Ok(reviewer_token) = std::env::var("COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN") {
        let reviewer = Client::new(client_config(&base_url, reviewer_token)).unwrap();
        let adjudication: Value = reviewer
            .adjudicate_memory_feedback(
                feedback_id,
                "sdk-rust-feedback-adjudication-1",
                &json!({
                    "disposition": "invalidated",
                    "expected_revision": 0,
                    "expected_revision_commit_seq": feedback["commit_seq"],
                    "reason": "Rust SDK independent review",
                    "deadline_ms": 5_000
                }),
            )
            .await
            .unwrap();
        let current: Value = client
            .get_memory_feedback_adjudication(feedback_id)
            .await
            .unwrap();
        assert_eq!(current["adjudication_id"], adjudication["id"]);
        let history: Value = client
            .search_memory_feedback_adjudications(
                feedback_id,
                &json!({"limit": 1, "deadline_ms": 5_000}),
            )
            .await
            .unwrap();
        assert_eq!(history["records"][0]["id"], adjudication["id"]);
    }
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

    let unauthorized = Client::new(client_config(&base_url, "wrong-token"))
        .unwrap()
        .query::<_, Value>(&json!({"cypher": "RETURN 1"}))
        .await
        .unwrap_err();
    let ClientError::Server(error) = unauthorized else {
        panic!("expected server authorization error, got {unauthorized:?}");
    };
    assert_eq!(error.code, "UNAUTHORIZED");
}

fn client_config(base_url: &str, token: impl Into<String>) -> ClientConfig {
    let mut builder = ClientConfig::builder(base_url, token)
        .allow_insecure_loopback(base_url.starts_with("http://"))
        .request_timeout(Duration::from_secs(10));
    if let Ok(path) = std::env::var("COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE") {
        builder = builder.server_ca_file(path);
    }
    if let Ok(path) = std::env::var("COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE") {
        builder = builder.client_certificate_file(path);
    }
    if let Ok(path) = std::env::var("COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE") {
        builder = builder.client_private_key_file(path);
    }
    if let Ok(name) = std::env::var("COGNIVIUM_CLIENT_E2E_SERVER_NAME") {
        builder = builder.server_name(name);
    }
    builder.build().unwrap()
}
