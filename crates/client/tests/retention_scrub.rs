use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, HttpMethod, RequestOptions,
    RetentionInspectionLimits, RetentionScrubRequest,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
#[path = "support/retention.rs"]
mod support;
use support::{Recording, TimedOut, client};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-scrub.json"
    ))
    .unwrap()
}
fn receipt() -> Vec<u8> {
    serde_json::to_vec(&fixture()["response"]).unwrap()
}

#[test]
fn endpoint_and_golden_defaults_are_exact_nonkeyed_required_body_contracts() {
    let endpoint = Endpoint::scrub_retention_generation(u64::MAX).unwrap();
    assert_eq!(endpoint.method(), HttpMethod::Post);
    assert_eq!(
        endpoint.path_and_query(),
        "/v1/retention/generations/18446744073709551615/scrub"
    );
    assert!(!endpoint.requires_idempotency() && !endpoint.requires_approval());
    assert!(Endpoint::scrub_retention_generation(0).is_err());
    assert_eq!(
        serde_json::to_value(RetentionScrubRequest::default()).unwrap(),
        fixture()["request"]
    );
}

#[tokio::test]
async fn every_call_transmits_fresh_once_with_exact_u64_and_no_key() {
    for state in ["ready", "active", "retired"] {
        let mut value = fixture()["response"].clone();
        value["state"] = state.into();
        let (sdk, observed) = client(serde_json::to_vec(&value).unwrap(), 200, 65536);
        for _ in 0..2 {
            let response = sdk
                .scrub_retention_generation(u64::MAX, &Default::default())
                .await
                .unwrap();
            assert_eq!(response.generation, u64::MAX);
            assert_eq!(response.base_seq, u64::MAX);
            assert_eq!(response.catalog_revision, u64::MAX);
            assert!(response.full_artifact);
        }
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            assert_eq!(request.max_response_bytes, 4096);
            assert_eq!(request.timeout, Duration::from_secs(5));
            assert!(
                !request
                    .headers
                    .iter()
                    .any(|h| h.name() == "idempotency-key")
            );
            assert_eq!(
                serde_json::from_slice::<Value>(request.body.as_ref().unwrap()).unwrap(),
                fixture()["request"]
            );
            assert!(!format!("{request:?}").contains("secret-token"));
        }
    }
}

#[tokio::test]
async fn exact_resource_u64_and_shorter_transport_timeout_do_not_rewrite_business_deadline() {
    let (sdk, observed) = client(receipt(), 200, 65536);
    let request = RetentionScrubRequest {
        limits: RetentionInspectionLimits {
            maximum_candidates: u64::MAX,
            maximum_device_io_bytes: u64::MAX,
            ..Default::default()
        },
    };
    sdk.scrub_retention_generation_with_options(
        u64::MAX,
        &request,
        RequestOptions {
            timeout: Some(Duration::from_secs(1)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].timeout, Duration::from_secs(1));
    let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    assert_eq!(
        body["limits"]["maximum_candidates"].as_u64(),
        Some(u64::MAX)
    );
    assert_eq!(
        body["limits"]["maximum_device_io_bytes"].as_u64(),
        Some(u64::MAX)
    );
    assert_eq!(body["limits"]["deadline_ms"], 30000);
}

#[tokio::test]
async fn invalid_target_limits_and_key_approval_or_timeout_options_have_zero_network_calls() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    assert!(
        sdk.scrub_retention_generation(0, &Default::default())
            .await
            .is_err()
    );
    for (field, value) in [
        ("deadline_ms", 0),
        ("deadline_ms", 604800001),
        ("maximum_candidates", 0),
        ("maximum_logical_io_bytes", 0),
        ("maximum_device_io_bytes", 0),
        ("maximum_metadata_operations", 0),
    ] {
        let mut request = fixture()["request"].clone();
        request["limits"][field] = json!(value);
        let request = serde_json::from_value(request).unwrap();
        assert!(
            sdk.scrub_retention_generation(u64::MAX, &request)
                .await
                .is_err()
        );
    }
    for options in [
        RequestOptions {
            idempotency_key: Some("not-a-write".into()),
            ..Default::default()
        },
        RequestOptions {
            idempotency_key: Some(String::new()),
            ..Default::default()
        },
        RequestOptions {
            approval_bearer_token: Some("secret-approval".into()),
            ..Default::default()
        },
        RequestOptions {
            timeout: Some(Duration::ZERO),
            ..Default::default()
        },
        RequestOptions {
            timeout: Some(Duration::from_secs(6)),
            ..Default::default()
        },
    ] {
        assert!(
            sdk.scrub_retention_generation_with_options(u64::MAX, &Default::default(), options)
                .await
                .is_err()
        );
    }
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn incomplete_wrong_target_lifecycle_unknown_duplicate_or_over_budget_success_is_rejected() {
    let mut invalid = vec![Value::Null, json!({})];
    for (field, value) in [
        ("generation", json!(1)),
        ("generation", json!(0)),
        ("state", json!("building")),
        ("state", json!("failed")),
        ("state", json!("reclaimed")),
        ("scope", json!("full_database")),
        ("full_artifact", json!(false)),
        ("checked_artifacts", json!(0)),
        ("device_write_bytes", json!(1)),
        ("examined_candidates", json!(10000001)),
        ("logical_io_bytes", json!(137438953473u64)),
        ("device_read_bytes", json!(274877906945u64)),
        ("device_metadata_operations", json!(1000001)),
        ("private_path", json!("sensitive/path")),
        ("generation", json!("18446744073709551615")),
        ("generation", json!(1.0)),
    ] {
        let mut altered = fixture()["response"].clone();
        altered[field] = value;
        invalid.push(altered);
    }
    let mut missing = fixture()["response"].clone();
    missing.as_object_mut().unwrap().remove("full_artifact");
    invalid.push(missing);
    for value in invalid {
        let (sdk, observed) = client(serde_json::to_vec(&value).unwrap(), 200, 65536);
        assert!(matches!(
            sdk.scrub_retention_generation(u64::MAX, &Default::default())
                .await,
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let duplicate = String::from_utf8(receipt()).unwrap().replace(
        "\"full_artifact\":true",
        "\"full_artifact\":true,\"full_artifact\":true",
    );
    let (sdk, _) = client(duplicate.into_bytes(), 200, 65536);
    assert!(matches!(
        sdk.scrub_retention_generation(u64::MAX, &Default::default())
            .await,
        Err(ClientError::Protocol(_))
    ));
}

#[tokio::test]
async fn success_error_and_smaller_client_caps_are_independently_enforced() {
    for length in [2048, 2049, 4096, 4097] {
        let mut body = receipt();
        body.resize(length, b' ');
        let (sdk, observed) = client(body, 200, 65536);
        let result = sdk
            .scrub_retention_generation(u64::MAX, &Default::default())
            .await;
        match length {
            2048 => assert!(result.is_ok()),
            4097 => assert!(matches!(
                result,
                Err(ClientError::ResponseTooLarge { limit: 4096 })
            )),
            _ => assert!(matches!(result, Err(ClientError::Protocol(_)))),
        }
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let (sdk, observed) = client(receipt(), 200, 32);
    assert!(matches!(
        sdk.scrub_retention_generation(u64::MAX, &Default::default())
            .await,
        Err(ClientError::ResponseTooLarge { limit: 32 })
    ));
    assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, 32);
    let observed = Arc::new(Recording {
        body: receipt(),
        status: 200,
        requests: Mutex::new(Vec::new()),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .max_request_bytes(1)
        .build()
        .unwrap();
    let sdk = Client::with_transport(config, observed.clone()).unwrap();
    assert!(matches!(
        sdk.scrub_retention_generation(u64::MAX, &Default::default())
            .await,
        Err(ClientError::RequestTooLarge { limit: 1 })
    ));
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn timeout_and_retryable_native_errors_never_retry_cache_or_expose_raw_diagnostics_in_display()
 {
    for (status, code, retryable) in [
        (408, "DEADLINE_EXCEEDED", false),
        (503, "RETENTION_OPERATION_BUSY", true),
        (500, "CORRUPTION", false),
    ] {
        let error = json!({"code":code,"retryable":retryable,"message":"sensitive/path", "trace_id":"scrub-trace", "details":{}});
        let (sdk, observed) = client(serde_json::to_vec(&error).unwrap(), status, 65536);
        let error = sdk
            .scrub_retention_generation(u64::MAX, &Default::default())
            .await
            .unwrap_err();
        assert_eq!(error.server().unwrap().status, status);
        assert_eq!(error.server().unwrap().code, code);
        assert_eq!(error.server().unwrap().retryable, retryable);
        assert!(!error.to_string().contains("sensitive/path"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let observed = Arc::new(TimedOut::default());
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .build()
        .unwrap();
    let sdk = Client::with_transport(config, observed.clone()).unwrap();
    assert!(matches!(
        sdk.scrub_retention_generation(u64::MAX, &Default::default())
            .await,
        Err(ClientError::Transport { .. })
    ));
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}
