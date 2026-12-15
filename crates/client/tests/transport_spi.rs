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
    let client = Client::with_transport(config, transport.clone()).unwrap();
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
async fn governed_http_context_reaches_transport_as_canonical_headers() {
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone()).unwrap();
    let response = client
        .execute_with_context(
            &cognivium_client::Endpoint::query_page(),
            Some(&serde_json::json!({"query":{"cypher":"RETURN 1"}})),
            cognivium_client::RequestOptions::default(),
            cognivium_client::RequestContext::default()
                .purpose("research")
                .workspace("space-a"),
        )
        .await
        .unwrap();
    assert_eq!(response.status, 200);

    let requests = transport.requests.lock().unwrap();
    let request = requests.last().unwrap();
    assert_eq!(
        request
            .headers
            .iter()
            .find(|header| header.name() == "x-cognivium-purpose")
            .unwrap()
            .value(),
        "research"
    );
    assert_eq!(
        request
            .headers
            .iter()
            .find(|header| header.name() == "x-cognivium-workspace")
            .unwrap()
            .value(),
        "space-a"
    );
}

#[tokio::test]
async fn invalid_governed_http_context_is_rejected_before_transport() {
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone()).unwrap();

    for context in [
        cognivium_client::RequestContext::default().purpose(""),
        cognivium_client::RequestContext::default().purpose(" research"),
        cognivium_client::RequestContext::default().workspace("space\nother"),
        cognivium_client::RequestContext::default().workspace("x".repeat(257)),
    ] {
        let error = client
            .execute_with_context(
                &cognivium_client::Endpoint::query_page(),
                Some(&serde_json::json!({"query":{"cypher":"RETURN 1"}})),
                cognivium_client::RequestOptions::default(),
                context,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            cognivium_client::ClientError::InvalidRequest(_)
        ));
    }
    assert!(transport.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn deletion_governance_transports_both_credentials_as_sensitive_headers() {
    let config = ClientConfig::builder("https://db.example", "primary-secret")
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone()).unwrap();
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

#[tokio::test]
async fn exact_maximum_primary_and_approval_bearers_reach_transport() {
    let primary = "p".repeat(cognivium_credentials::MAX_BEARER_BYTES);
    let approval = "a".repeat(cognivium_credentials::MAX_BEARER_BYTES);
    let config = ClientConfig::builder("https://db.example", &primary)
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone()).unwrap();
    let _: serde_json::Value = client
        .release_deletion_hold(
            "deletion:maximum",
            &approval,
            &serde_json::json!({
                "source": "legal.case.v1",
                "reason": "bounded",
                "expected_revision": 2,
                "expected_revision_commit_seq": 3
            }),
        )
        .await
        .unwrap();

    let requests = transport.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    let primary_header = request
        .headers
        .iter()
        .find(|header| header.name() == "authorization")
        .unwrap();
    let approval_header = request
        .headers
        .iter()
        .find(|header| header.name() == "x-cognivium-approval-authorization")
        .unwrap();
    assert_eq!(
        primary_header.value().len(),
        "Bearer ".len() + primary.len()
    );
    assert_eq!(
        approval_header.value().len(),
        "Bearer ".len() + approval.len()
    );
    assert!(primary_header.is_sensitive() && approval_header.is_sensitive());
    let debug = format!("{request:?}");
    assert!(!debug.contains(&primary));
    assert!(!debug.contains(&approval));
}

#[tokio::test]
async fn invalid_approval_bearers_are_rejected_before_transport() {
    let config = ClientConfig::builder("https://db.example", "primary-secret")
        .build()
        .unwrap();
    let transport = Arc::new(RecordingTransport::default());
    let client = Client::with_transport(config, transport.clone()).unwrap();

    for approval in [
        "a".repeat(cognivium_credentials::MAX_BEARER_BYTES + 1),
        "approval=padding".to_owned(),
        "approval:colon".to_owned(),
        "approval\u{5bc6}\u{94a5}".to_owned(),
    ] {
        let result = client
            .release_deletion_hold::<_, serde_json::Value>(
                "deletion:invalid",
                &approval,
                &serde_json::json!({}),
            )
            .await;
        let error = result.unwrap_err();
        assert!(!format!("{error:?} {error}").contains(&approval));
    }
    assert!(transport.requests.lock().unwrap().is_empty());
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
