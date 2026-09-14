use std::sync::Arc;
use std::time::Duration;

use cognivium_client::{Client, ClientConfig, Endpoint, RequestOptions};
use cogniviumdb::api::{ApiKeys, router};
use cogniviumdb::{Database, DatabaseConfig};

async fn serve(app: axum::Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), task)
}

#[tokio::test]
async fn rust_sdk_preserves_version_auth_and_ingest_idempotency() {
    let directory = tempfile::tempdir().unwrap();
    let database = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
    let app = router(
        database,
        ApiKeys::parse("secret-token=tenant-a").unwrap(),
        1024 * 1024,
    );
    let (base, task) = serve(app).await;
    let config = ClientConfig::builder(&base, "secret-token")
        .allow_insecure_loopback(true)
        .build()
        .unwrap();
    let client = Client::new(config).unwrap();
    let request = serde_json::json!({
        "subject": "urn:entity:a",
        "predicate": "urn:predicate:state",
        "object": {"type": "string", "value": "ready"},
        "confidence": 0.95,
        "evidence": {
            "artifact_uri": "urn:artifact:a",
            "content_hash": "sha256:abc",
            "locator": "line:1",
            "trust": 0.95
        }
    });
    let options = RequestOptions {
        idempotency_key: Some("sdk-e2e-1".to_owned()),
        timeout: Some(Duration::from_secs(2)),
        approval_bearer_token: None,
    };
    let first = client
        .execute(&Endpoint::ingest(), Some(&request), options.clone())
        .await
        .unwrap();
    let second = client
        .execute(&Endpoint::ingest(), Some(&request), options)
        .await
        .unwrap();
    assert_eq!(first.status, 201);
    let first: serde_json::Value = first.json().unwrap();
    let second: serde_json::Value = second.json().unwrap();
    assert_eq!(
        first["externalObservationId"],
        second["externalObservationId"]
    );
    assert_eq!(first["claimIds"], second["claimIds"]);
    assert_eq!(first["commitSeq"], second["commitSeq"]);
    assert_eq!(first["idempotentReplay"], false);
    assert_eq!(second["idempotentReplay"], true);

    let unauthorized = Client::new(
        ClientConfig::builder(base, "wrong-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap(),
    )
    .unwrap()
    .execute(
        &Endpoint::graph_rag(),
        Some(&serde_json::json!({"query": "state"})),
        RequestOptions::default(),
    )
    .await
    .unwrap_err();
    assert_eq!(unauthorized.server().unwrap().code, "UNAUTHORIZED");
    task.abort();
}
