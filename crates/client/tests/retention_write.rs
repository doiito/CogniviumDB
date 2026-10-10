use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, HttpMethod, RequestOptions, RetentionBuildRequest,
    RetentionFailRequest, RetentionRegisterRequest, RetentionWriteResponse, ServerError, Transport,
    TransportFuture, TransportRequest, TransportResponse,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[path = "retention_write/switch.rs"]
mod switch;

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-write.json"
    ))
    .unwrap()
}

#[derive(Debug)]
struct Recording {
    body: Vec<u8>,
    status: u16,
    requests: Mutex<Vec<TransportRequest>>,
}
impl Transport for Recording {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async move {
            Ok(TransportResponse::new(
                self.status,
                [
                    ("content-type".into(), "application/json".into()),
                    ("x-cognivium-protocol-version".into(), "1".into()),
                ],
                self.body.clone(),
            ))
        })
    }
}
fn client(body: Vec<u8>, status: u16, limit: usize) -> (Client, Arc<Recording>) {
    let recorded = Arc::new(Recording {
        body,
        status,
        requests: Mutex::new(Vec::new()),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .request_timeout(Duration::from_secs(5))
        .max_response_bytes(limit)
        .build()
        .unwrap();
    (Client::with_transport(config, recorded.clone()), recorded)
}
fn key_options() -> RequestOptions {
    RequestOptions {
        idempotency_key: Some("stable-key".into()),
        ..Default::default()
    }
}

#[derive(Debug, Default)]
struct TimedOut {
    requests: Mutex<Vec<TransportRequest>>,
}
impl Transport for TimedOut {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async {
            Err(ClientError::Transport {
                kind: cognivium_client::TransportFailure::Timeout,
                message: "unknown commit outcome".into(),
            })
        })
    }
}

#[tokio::test]
async fn uncertain_transport_outcome_never_retries_or_changes_original_key_and_deadline() {
    for operation in 0..3 {
        let observed = Arc::new(TimedOut::default());
        let config = ClientConfig::builder("https://db.example", "secret-token")
            .request_timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let sdk = Client::with_transport(config, observed.clone());
        assert!(matches!(
            write(&sdk, operation).await,
            Err(ClientError::Transport {
                kind: cognivium_client::TransportFailure::Timeout,
                ..
            })
        ));
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].timeout, Duration::from_secs(5));
        assert!(
            requests[0]
                .headers
                .iter()
                .any(|h| h.name() == "idempotency-key" && h.value() == "stable-key")
        );
        if operation == 1 {
            let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
            assert_eq!(body["deadline_ms"], 3600000);
        }
    }
}
fn register() -> RetentionRegisterRequest {
    serde_json::from_value(fixture()["register_request"].clone()).unwrap()
}
fn fail() -> RetentionFailRequest {
    serde_json::from_value(fixture()["fail_request"].clone()).unwrap()
}

async fn write(sdk: &Client, operation: usize) -> Result<RetentionWriteResponse, ClientError> {
    match operation {
        0 => {
            sdk.register_retention_generation("stable-key", &register())
                .await
        }
        1 => {
            sdk.build_retention_generation(
                u64::MAX,
                "stable-key",
                &RetentionBuildRequest::default(),
            )
            .await
        }
        _ => {
            sdk.fail_retention_generation(u64::MAX, "stable-key", &fail())
                .await
        }
    }
}

#[test]
fn typed_management_endpoint_inventory_is_fixed_and_requires_body_and_key() {
    let endpoints = [
        Endpoint::register_retention_generation(),
        Endpoint::build_retention_generation(u64::MAX).unwrap(),
        Endpoint::fail_retention_generation(u64::MAX).unwrap(),
    ];
    for (endpoint, expected) in endpoints
        .iter()
        .zip(fixture()["endpoints"].as_array().unwrap())
    {
        assert_eq!(endpoint.method(), HttpMethod::Post);
        assert_eq!(
            endpoint.path_and_query(),
            expected["path"].as_str().unwrap()
        );
        assert!(endpoint.requires_idempotency());
        assert!(!endpoint.requires_approval());
    }
    assert!(Endpoint::build_retention_generation(0).is_err());
    assert!(Endpoint::fail_retention_generation(0).is_err());
}

#[tokio::test]
async fn three_typed_commands_keep_original_full_u64_receipts_and_single_attempt() {
    let fixture = fixture();
    for (operation, state) in ["building", "ready", "failed"].into_iter().enumerate() {
        let (sdk, observed) = client(serde_json::to_vec(&fixture[state]).unwrap(), 200, 65536);
        let receipt = write(&sdk, operation).await.unwrap();
        assert_eq!(receipt.generation, u64::MAX);
        assert_eq!(receipt.commit_seq, u64::MAX);
        assert!(receipt.idempotent_replay);
        assert_eq!(receipt.trace_id, "retention-write-trace");
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].max_response_bytes, 4096);
        assert_eq!(requests[0].timeout, Duration::from_secs(5));
        assert_eq!(requests[0].method, HttpMethod::Post);
        assert!(
            requests[0]
                .headers
                .iter()
                .any(|h| h.name() == "idempotency-key" && h.value() == "stable-key")
        );
        assert!(!format!("{:?}", requests[0]).contains("secret-token"));
        let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        if operation == 1 {
            assert_eq!(body["deadline_ms"], 3600000);
        }
    }
}

#[tokio::test]
async fn options_keep_raw_provider_json_integers_and_duplicate_fields_verbatim() {
    let raw = r#"{ "version":1, "custom":18446744073709551615, "custom":2 }"#;
    let mut request = register();
    request.options = serde_json::from_str(raw).unwrap();
    let (sdk, observed) = client(
        serde_json::to_vec(&fixture()["building"]).unwrap(),
        200,
        65536,
    );
    let mut options = key_options();
    options.timeout = Some(Duration::from_secs(1));
    sdk.register_retention_generation_with_options(&request, options)
        .await
        .unwrap();
    let requests = observed.requests.lock().unwrap();
    assert!(
        std::str::from_utf8(requests[0].body.as_ref().unwrap())
            .unwrap()
            .contains(raw)
    );
    assert_eq!(requests[0].timeout, Duration::from_secs(1));
}

#[tokio::test]
async fn invalid_static_request_key_options_and_generation_have_zero_network_calls() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    for key in ["", " bad", "bad ", "bad\n", &"x".repeat(513)] {
        assert!(matches!(
            sdk.build_retention_generation(1, key, &RetentionBuildRequest::default())
                .await,
            Err(ClientError::InvalidRequest(_))
        ));
    }
    for options in [
        RequestOptions::default(),
        RequestOptions {
            timeout: Some(Duration::ZERO),
            ..key_options()
        },
        RequestOptions {
            timeout: Some(Duration::from_secs(6)),
            ..key_options()
        },
        RequestOptions {
            approval_bearer_token: Some("secret-approval".into()),
            ..key_options()
        },
    ] {
        assert!(
            sdk.build_retention_generation_with_options(
                1,
                &RetentionBuildRequest::default(),
                options
            )
            .await
            .is_err()
        );
    }
    let request = RetentionBuildRequest {
        maximum_candidates: 0,
        ..Default::default()
    };
    assert!(
        sdk.build_retention_generation(1, "key", &request)
            .await
            .is_err()
    );
    assert!(
        sdk.build_retention_generation(0, "key", &RetentionBuildRequest::default())
            .await
            .is_err()
    );
    let mut request = register();
    request.options =
        serde_json::from_str(&format!("{{\"x\":\"{}\"}}", "x".repeat(65536))).unwrap();
    assert!(
        sdk.register_retention_generation("key", &request)
            .await
            .is_err()
    );
    request = register();
    request.deadline_ms = 0;
    assert!(
        sdk.register_retention_generation("key", &request)
            .await
            .is_err()
    );
    let mut request = fail();
    request.failure_code = "sensitive error text".into();
    assert!(
        sdk.fail_retention_generation(1, "key", &request)
            .await
            .is_err()
    );
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_success_is_protocol_and_never_another_operation_or_generation() {
    let original = fixture()["ready"].clone();
    for (field, value) in [
        ("generation", json!(0)),
        ("generation", json!(1)),
        ("commit_seq", json!(0)),
        ("state", json!("building")),
        ("trace_id", json!("")),
        ("trace_id", json!("x".repeat(129))),
        ("trace_id", json!("bad\n")),
        ("path", json!("private")),
    ] {
        let mut receipt = original.clone();
        receipt[field] = value;
        let (sdk, observed) = client(serde_json::to_vec(&receipt).unwrap(), 200, 65536);
        assert!(matches!(
            write(&sdk, 1).await,
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    for body in [
        br#"{"generation":1,"generation":2}"#.to_vec(),
        br#"{"generation":18446744073709551616}"#.to_vec(),
        b"null".to_vec(),
        vec![b' '; 2049],
    ] {
        let (sdk, _) = client(body, 200, 65536);
        assert!(matches!(
            write(&sdk, 1).await,
            Err(ClientError::Protocol(_))
        ));
    }
}

#[tokio::test]
async fn response_and_request_hard_caps_are_enforced_for_injected_transports() {
    let (sdk, observed) = client(vec![b'x'; 4097], 503, 65536);
    assert!(matches!(
        write(&sdk, 1).await,
        Err(ClientError::ResponseTooLarge { limit: 4096 })
    ));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
    let (sdk, observed) = client(serde_json::to_vec(&fixture()["ready"]).unwrap(), 200, 32);
    assert!(matches!(
        write(&sdk, 1).await,
        Err(ClientError::ResponseTooLarge { limit: 32 })
    ));
    assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, 32);
    let recorded = Arc::new(Recording {
        body: b"{}".to_vec(),
        status: 200,
        requests: Mutex::new(Vec::new()),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .max_request_bytes(1)
        .build()
        .unwrap();
    let sdk = Client::with_transport(config, recorded.clone());
    assert!(matches!(
        write(&sdk, 1).await,
        Err(ClientError::RequestTooLarge { limit: 1 })
    ));
    assert!(recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn original_server_error_and_independent_progress_are_preserved_without_retry() {
    let fixture = fixture();
    let mut error = fixture["build_error"].clone();
    error["details"]["retention_build_progress_v1"] =
        json!(serde_json::to_string(&fixture["progress"]).unwrap());
    let body = serde_json::to_vec(&error).unwrap();
    let (sdk, observed) = client(body.clone(), 503, 65536);
    let error = write(&sdk, 1).await.unwrap_err();
    let server = error.server().unwrap();
    assert_eq!(server.code, "IO_OPERATION_LIMIT");
    assert_eq!(server.raw_body, body);
    let progress = server.retention_build_progress().unwrap().unwrap();
    assert_eq!(progress.recovered_publication_bytes, u64::MAX);
    assert_eq!(progress.remaining_candidates, Some(0));
    assert_eq!(progress.io.unwrap().completed_write_bytes, u64::MAX);
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[test]
fn missing_or_malformed_progress_never_becomes_a_zero_receipt_or_replaces_original_error() {
    let mut error = ServerError {
        status: 408,
        code: "DEADLINE_EXCEEDED".into(),
        retryable: false,
        message: "redacted".into(),
        trace_id: "trace".into(),
        details: Default::default(),
        raw_body: vec![],
    };
    assert_eq!(error.retention_build_progress().unwrap(), None);
    let valid = serde_json::to_string(&fixture()["progress"]).unwrap();
    for value in [
        "".into(),
        "x".repeat(2049),
        "{}".into(),
        valid.replace("\"version\":1", "\"version\":2"),
        valid.replace("18446744073709551615", "-1"),
    ] {
        error
            .details
            .insert("retention_build_progress_v1".into(), value);
        assert!(matches!(
            error.retention_build_progress(),
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
    }
}
