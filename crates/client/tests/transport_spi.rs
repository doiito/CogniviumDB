use std::sync::{Arc, Mutex};

use cognivium_client::{
    Client, ClientConfig, Transport, TransportFuture, TransportRequest, TransportResponse,
};

#[derive(Debug, Default)]
struct RecordingTransport {
    requests: Mutex<Vec<TransportRequest>>,
}

impl Transport for RecordingTransport {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        Box::pin(async move {
            self.requests.lock().unwrap().push(request);
            Ok(TransportResponse::new(
                200,
                [
                    ("X-Cognivium-Protocol-Version".to_owned(), "1".to_owned()),
                    ("Content-Type".to_owned(), "application/json".to_owned()),
                ],
                br#"{"rows":[]}"#.to_vec(),
            ))
        })
    }
}

#[tokio::test]
async fn injected_transport_observes_one_bounded_redacted_request() {
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .max_response_bytes(4096)
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone());
    let response: serde_json::Value = client
        .query(&serde_json::json!({"cypher": "RETURN 1"}))
        .await
        .unwrap();
    assert_eq!(response["rows"], serde_json::json!([]));

    let requests = transport.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(request.url, "https://db.example/v1/query");
    assert_eq!(request.max_response_bytes, 4096);
    assert_eq!(
        request.body.as_deref(),
        Some(br#"{"cypher":"RETURN 1"}"#.as_slice())
    );
    let authorization = request
        .headers
        .iter()
        .find(|header| header.name() == "authorization")
        .unwrap();
    assert!(authorization.is_sensitive());
    assert_eq!(authorization.value(), "Bearer secret-token");
    assert!(!format!("{request:?}").contains("secret-token"));
}

#[tokio::test]
async fn deletion_governance_transports_both_credentials_as_sensitive_headers() {
    let config = ClientConfig::builder("https://db.example", "primary-secret")
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone());
    let _: serde_json::Value = client
        .establish_deletion_hold(
            "deletion:1:abc",
            "approval-secret",
            &serde_json::json!({
                "source": "legal.case.v1",
                "reason": "confidential",
                "expected_revision": 1,
                "expected_revision_commit_seq": 1
            }),
        )
        .await
        .unwrap();

    let requests = transport.requests.lock().unwrap();
    let request = requests.last().unwrap();
    let approval = request
        .headers
        .iter()
        .find(|header| header.name() == "x-cognivium-approval-authorization")
        .unwrap();
    assert!(approval.is_sensitive());
    assert_eq!(approval.value(), "Bearer approval-secret");
    let debug = format!("{request:?}");
    assert!(!debug.contains("primary-secret"));
    assert!(!debug.contains("approval-secret"));
    assert!(!debug.contains("confidential"));
}

#[test]
fn deletion_governance_options_redact_the_approval_credential() {
    let options = cognivium_client::RequestOptions {
        approval_bearer_token: Some("approval-secret-token".into()),
        ..cognivium_client::RequestOptions::default()
    };
    let debug = format!("{options:?}");
    assert!(debug.contains("[REDACTED]"));
    assert!(!debug.contains("approval-secret-token"));
}
