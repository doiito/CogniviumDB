use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::SystemTime,
};

use cognivium_credentials::BearerCredential;
use cognivium_mcp::{
    approval::{
        ApprovalBroker, ApprovalError, ApprovalErrorKind, ApprovalProvider, ApprovalRequest,
        ApprovalRequestDigest, DELETION_HOLD_ESTABLISH_TOOL, DELETION_HOLD_RELEASE_TOOL,
        GrantFileApprovalProvider,
    },
    capabilities::DEFAULT_TOOLS,
};
use serde_json::{Value, json};

#[path = "support/retention.rs"]
mod support;
use support::{call, server, server_with_approval};

const REFERENCE: &str = "cogap_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const APPROVAL_TOKEN: &str = "approval-private-token-123";
const MAIN_TOKEN: &str = "secret-token";

fn broker(
    tool: &str,
    deletion_id: &str,
    request: &Value,
    not_before: u64,
    expires: u64,
) -> ApprovalBroker {
    let grants = json!({
        "schema": "cognivium.mcp-approval-grants.v1",
        "grants": [{
            "reference": REFERENCE,
            "tool": tool,
            "deletion_id": deletion_id,
            "request_digest": ApprovalRequestDigest::for_value(request).unwrap().encode(),
            "not_before_unix_seconds": not_before,
            "expires_at_unix_seconds": expires,
            "approval_bearer_token": APPROVAL_TOKEN,
        }]
    });
    let provider =
        GrantFileApprovalProvider::from_json(&serde_json::to_vec(&grants).unwrap()).unwrap();
    ApprovalBroker::new(Arc::new(provider), 2).unwrap()
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn arguments(deletion_id: &str, request: Value) -> Value {
    json!({
        "deletion_id": deletion_id,
        "request": request,
        "approval_reference": REFERENCE,
    })
}

#[tokio::test]
async fn valid_establish_and_release_forward_exact_body_path_and_two_sensitive_bearers() {
    let timestamp = now();
    for (tool, suffix) in [
        (DELETION_HOLD_ESTABLISH_TOOL, "/hold/establish"),
        (DELETION_HOLD_RELEASE_TOOL, "/hold/release"),
    ] {
        let request = json!({"expected_revision": 7, "reason": "legal hold"});
        let approval_broker = broker(
            tool,
            "deletion:a/b",
            &request,
            timestamp - 1,
            timestamp + 60,
        );
        let (server, observed) = server_with_approval(
            json!({"status": "ok"}),
            200,
            &[tool],
            65_536,
            65_536,
            approval_broker.clone(),
        );
        let response = call(server, tool, arguments("deletion:a/b", request.clone())).await;
        assert_eq!(response["result"]["structuredContent"]["status"], "ok");
        let (retry_server, retry_observed) = server_with_approval(
            json!({"status": "ok"}),
            200,
            &[tool],
            65_536,
            65_536,
            approval_broker,
        );
        let retry = call(
            retry_server,
            tool,
            arguments("deletion:a/b", request.clone()),
        )
        .await;
        assert_eq!(retry["result"]["structuredContent"]["status"], "ok");
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(retry_observed.requests.lock().unwrap().len(), 1);
        let upstream = &requests[0];
        assert!(upstream.url.ends_with(&format!("/deletion:a%2Fb{suffix}")));
        assert_eq!(
            serde_json::from_slice::<Value>(upstream.body.as_ref().unwrap()).unwrap(),
            request
        );
        let authorization = upstream
            .headers
            .iter()
            .find(|header| header.name() == "authorization")
            .unwrap();
        let approval = upstream
            .headers
            .iter()
            .find(|header| header.name() == "x-cognivium-approval-authorization")
            .unwrap();
        assert_eq!(authorization.value(), format!("Bearer {MAIN_TOKEN}"));
        assert_eq!(approval.value(), format!("Bearer {APPROVAL_TOKEN}"));
        assert!(authorization.is_sensitive());
        assert!(approval.is_sensitive());
        let rendered = format!("{upstream:?}");
        assert!(!rendered.contains(MAIN_TOKEN));
        assert!(!rendered.contains(APPROVAL_TOKEN));
        assert!(!response.to_string().contains(REFERENCE));
    }
}

#[tokio::test]
async fn missing_broker_mismatch_expiry_and_invalid_arguments_never_reach_transport() {
    let timestamp = now();
    let request = json!({"expected_revision": 7});
    let cases = [
        (
            ApprovalBroker::deny(),
            arguments("deletion:alpha", request.clone()),
            "APPROVAL_DENIED",
        ),
        (
            broker(
                DELETION_HOLD_ESTABLISH_TOOL,
                "deletion:alpha",
                &request,
                timestamp - 1,
                timestamp + 60,
            ),
            arguments("deletion:other", request.clone()),
            "APPROVAL_DENIED",
        ),
        (
            broker(
                DELETION_HOLD_ESTABLISH_TOOL,
                "deletion:alpha",
                &request,
                timestamp - 1,
                timestamp + 60,
            ),
            arguments("deletion:alpha", json!({"expected_revision": 8})),
            "APPROVAL_DENIED",
        ),
        (
            broker(
                DELETION_HOLD_ESTABLISH_TOOL,
                "deletion:alpha",
                &request,
                timestamp - 60,
                timestamp,
            ),
            arguments("deletion:alpha", request.clone()),
            "APPROVAL_DENIED",
        ),
        (
            broker(
                DELETION_HOLD_ESTABLISH_TOOL,
                "deletion:alpha",
                &request,
                timestamp - 1,
                timestamp + 60,
            ),
            json!({
                "deletion_id": "deletion:alpha",
                "request": request,
                "approval_reference": "invalid",
            }),
            "INVALID_REQUEST",
        ),
    ];
    for (approval_broker, arguments, code) in cases {
        let (server, observed) = server_with_approval(
            json!({}),
            200,
            &[DELETION_HOLD_ESTABLISH_TOOL],
            65_536,
            65_536,
            approval_broker,
        );
        let response = call(server, DELETION_HOLD_ESTABLISH_TOOL, arguments).await;
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"],
            code
        );
        assert!(observed.requests.lock().unwrap().is_empty());
        let rendered = response.to_string();
        assert!(!rendered.contains(REFERENCE));
        assert!(!rendered.contains(APPROVAL_TOKEN));
    }
}

#[tokio::test]
async fn governance_is_default_off_and_ordinary_query_never_needs_an_approval_provider() {
    let (disabled, disabled_observed) = server(json!({}), 200, DEFAULT_TOOLS, 65_536);
    let response = call(
        disabled,
        DELETION_HOLD_ESTABLISH_TOOL,
        arguments("deletion:alpha", json!({"expected_revision": 1})),
    )
    .await;
    assert_eq!(response["error"]["code"], -32602);
    assert!(disabled_observed.requests.lock().unwrap().is_empty());

    #[derive(Debug)]
    struct CountingProvider(Arc<AtomicUsize>);
    impl ApprovalProvider for CountingProvider {
        fn resolve(
            &self,
            _request: &ApprovalRequest<'_>,
        ) -> Result<BearerCredential, ApprovalError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err(ApprovalError::new(ApprovalErrorKind::Denied))
        }
    }

    let resolves = Arc::new(AtomicUsize::new(0));
    let (query, observed) = server_with_approval(
        json!({"rows": []}),
        200,
        &["cognivium_query"],
        65_536,
        65_536,
        ApprovalBroker::new(Arc::new(CountingProvider(resolves.clone())), 1).unwrap(),
    );
    let response = call(
        query,
        "cognivium_query",
        json!({"request":{"cypher":"RETURN 1"}}),
    )
    .await;
    assert_eq!(response["result"]["structuredContent"]["rows"], json!([]));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
    assert_eq!(resolves.load(Ordering::Relaxed), 0);
}
