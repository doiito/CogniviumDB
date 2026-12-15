use cognivium_client::{Client, ClientError, Endpoint, HttpMethod, RequestOptions};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
#[path = "support/retention.rs"]
mod support;
use support::{TimedOut, client};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-catch-up.json"
    ))
    .unwrap()
}
fn request(action: usize) -> Value {
    fixture()[match action {
        0 => "prepare_request",
        3 => "activate_request",
        4 => "rollback_request",
        _ => "session_request",
    }]
    .clone()
}
fn response(action: usize) -> Value {
    match action {
        3 | 4 => fixture()["write_response"].clone(),
        5 => {
            let mut value = fixture()["session_response"]["observation"].clone();
            value["state"] = json!("active");
            value
        }
        6 => fixture()["cancel_response"].clone(),
        _ => fixture()["session_response"].clone(),
    }
}
async fn invoke(
    sdk: &Client,
    action: usize,
    body: Value,
    options: RequestOptions,
) -> Result<Value, ClientError> {
    macro_rules! call {
        ($method:ident) => {
            serde_json::to_value(
                sdk.$method(&serde_json::from_value(body).unwrap(), options)
                    .await?,
            )
            .map_err(Into::into)
        };
    }
    match action {
        0 => call!(catch_up_retention_generation_with_options),
        1 => call!(retention_catch_up_status_with_options),
        2 => call!(advance_retention_catch_up_session_with_options),
        3 => call!(activate_retention_catch_up_session_with_options),
        4 => call!(rollback_retention_catch_up_session_with_options),
        5 => call!(refresh_retention_catch_up_session_with_options),
        6 => call!(cancel_retention_catch_up_session_with_options),
        _ => unreachable!(),
    }
}
fn options(action: usize) -> RequestOptions {
    RequestOptions {
        idempotency_key: matches!(action, 3 | 4).then(|| "original-key".into()),
        ..Default::default()
    }
}

#[tokio::test]
async fn seven_exact_paths_headers_bodies_u64_caps_and_timeout_remain_single_attempt() {
    let endpoints = [
        Endpoint::catch_up_retention_generation(),
        Endpoint::retention_catch_up_status(),
        Endpoint::advance_retention_catch_up_session(),
        Endpoint::activate_retention_catch_up_session(),
        Endpoint::rollback_retention_catch_up_session(),
        Endpoint::refresh_retention_catch_up_session(),
        Endpoint::cancel_retention_catch_up_session(),
    ];
    for (action, suffix) in [
        "",
        "/status",
        "/advance",
        "/activate",
        "/rollback",
        "/refresh",
        "/cancel",
    ]
    .into_iter()
    .enumerate()
    {
        let (sdk, observed) = client(serde_json::to_vec(&response(action)).unwrap(), 200, 65536);
        let mut opts = options(action);
        opts.timeout = Some(Duration::from_secs(1));
        assert_eq!(
            invoke(&sdk, action, request(action), opts).await.unwrap(),
            response(action)
        );
        let records = observed.requests.lock().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].method, HttpMethod::Post);
        assert!(
            records[0]
                .url
                .ends_with(&format!("/v1/retention/catch-up{suffix}"))
        );
        assert!(!records[0].url.contains(&"a".repeat(32)));
        assert_eq!(records[0].max_response_bytes, 4096);
        assert_eq!(records[0].timeout, Duration::from_secs(1));
        assert_eq!(
            serde_json::from_slice::<Value>(records[0].body.as_ref().unwrap()).unwrap(),
            request(action)
        );
        assert_eq!(
            records[0]
                .headers
                .iter()
                .any(|h| h.name() == "idempotency-key"),
            matches!(action, 3 | 4)
        );
        assert!(!format!("{:?}", records[0]).contains(&"a".repeat(32)));
        assert_eq!(
            endpoints[action].requires_idempotency(),
            matches!(action, 3 | 4)
        );
        assert!(!endpoints[action].requires_approval());
    }
}

#[tokio::test]
async fn invalid_limits_cas_keys_approval_and_timeouts_are_rejected_before_transport() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    for (field, value) in [
        ("generation", 0),
        ("deadline_ms", 0),
        ("deadline_ms", 604800001),
        ("maximum_candidates", 0),
        ("maximum_logical_io_bytes", 0),
        ("maximum_device_io_bytes", 0),
        ("maximum_metadata_operations", 0),
        ("maximum_tail_commits", 0),
        ("maximum_tail_commits", 65),
    ] {
        let mut body = request(0);
        if field == "generation" {
            body[field] = json!(value);
        } else {
            body["limits"][field] = json!(value);
        }
        assert!(matches!(
            invoke(&sdk, 0, body, Default::default()).await,
            Err(ClientError::InvalidRequest(_))
        ));
    }
    for action in 0..7 {
        let wrong_key = if matches!(action, 3 | 4) {
            None
        } else {
            Some("not-allowed".into())
        };
        let mut bad = options(action);
        bad.idempotency_key = wrong_key;
        assert!(invoke(&sdk, action, request(action), bad).await.is_err());
        for timeout in [Duration::ZERO, Duration::from_secs(6)] {
            let mut bad = options(action);
            bad.timeout = Some(timeout);
            assert!(invoke(&sdk, action, request(action), bad).await.is_err());
        }
        let mut bad = options(action);
        bad.approval_bearer_token = Some("secret".into());
        assert!(invoke(&sdk, action, request(action), bad).await.is_err());
    }
    for (action, expected) in [(3, json!(0)), (4, json!(0)), (4, Value::Null)] {
        let mut body = request(action);
        body["expected_active"] = expected;
        assert!(invoke(&sdk, action, body, options(action)).await.is_err());
    }
    for key in ["", " key", "key\n", &"x".repeat(513)] {
        let bad = RequestOptions {
            idempotency_key: Some(key.into()),
            ..Default::default()
        };
        assert!(invoke(&sdk, 3, request(3), bad).await.is_err());
    }
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn observations_reject_identity_lifecycle_arithmetic_writes_and_original_budget_overruns() {
    let mut invalid = vec![Value::Null, json!({})];
    for (field, value) in [
        ("generation", json!(1)),
        ("state", json!("building")),
        ("full_artifact", json!(false)),
        ("checked_artifacts", json!(0)),
        ("device_write_bytes", json!(1)),
        ("examined_commits", json!(1)),
        ("applied_commits", json!(1)),
        ("applied_mutations", json!(2)),
        ("examined_candidates", json!(10000001)),
        ("logical_io_bytes", json!(137438953473u64)),
        ("device_read_bytes", json!(274877906945u64)),
        ("device_metadata_operations", json!(1000001)),
        ("observed_head", json!(0)),
    ] {
        let mut body = response(0);
        body["observation"][field] = value;
        invalid.push(body);
    }
    for name in response(0)["observation"].as_object().unwrap().keys() {
        let mut body = response(0);
        body["observation"].as_object_mut().unwrap().remove(name);
        invalid.push(body);
    }
    let mut overflow = response(0);
    overflow["observation"]["base_seq"] = json!(0);
    overflow["observation"]["examined_commits"] = json!(u64::MAX);
    overflow["observation"]["applied_mutations"] = json!(1);
    invalid.push(overflow);
    for body in invalid {
        let (sdk, observed) = client(serde_json::to_vec(&body).unwrap(), 200, 65536);
        assert!(matches!(
            invoke(&sdk, 0, request(0), options(0)).await,
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    // Cumulative history can exceed the final switch suffix cap.
    let mut good = response(0);
    good["observation"]["base_seq"] = json!(0);
    good["observation"]["observed_head"] = json!(500);
    good["observation"]["examined_commits"] = json!(500);
    good["observation"]["applied_commits"] = json!(500);
    good["observation"]["examined_candidates"] = json!(500);
    let mut body = request(0);
    body["limits"]["maximum_tail_commits"] = json!(1);
    let (sdk, _) = client(serde_json::to_vec(&good).unwrap(), 200, 65536);
    assert!(invoke(&sdk, 0, body, options(0)).await.is_ok());
}

#[tokio::test]
async fn closed_raw_responses_reject_duplicate_unknown_float_overflow_and_locator_drift() {
    let text = serde_json::to_string(&response(0)).unwrap();
    for bad in [
        text.replace("\"observation\":{", "\"observation\":{\"extra\":1,"),
        text.replace(
            "\"generation\":18446744073709551615",
            "\"generation\":1,\"generatio\\u006e\":18446744073709551615",
        ),
        text.replace("\"checked_pages\":1", "\"checked_pages\":1.0"),
        text.replace("18446744073709551615", "18446744073709551616"),
        text.replace(&"a".repeat(32), &"A".repeat(32)),
        text.replace("\"session\":", "\"unknown\":"),
    ] {
        let (sdk, _) = client(bad.into_bytes(), 200, 65536);
        assert!(matches!(
            invoke(&sdk, 0, request(0), options(0)).await,
            Err(ClientError::Protocol(_))
        ));
    }
    for action in [1, 2] {
        let mut body = response(action);
        body["session"] = json!("b".repeat(32));
        let (sdk, _) = client(serde_json::to_vec(&body).unwrap(), 200, 65536);
        assert!(matches!(
            invoke(&sdk, action, request(action), options(action)).await,
            Err(ClientError::Protocol(_))
        ));
    }
}

#[tokio::test]
async fn consuming_actions_require_active_receipt_or_active_refresh_and_real_release() {
    for (action, body) in [
        (5, response(0)["observation"].clone()),
        (6, json!({"released":false})),
        (6, json!({"released":true,"session":"hidden"})),
        (
            3,
            json!({"generation":1,"state":"ready","commit_seq":1,"trace_id":"trace","idempotent_replay":false}),
        ),
        (
            4,
            json!({"generation":1,"state":"active","commit_seq":1,"trace_id":"trace","idempotent_replay":false}),
        ),
    ] {
        let (sdk, observed) = client(serde_json::to_vec(&body).unwrap(), 200, 65536);
        assert!(matches!(
            invoke(&sdk, action, request(action), options(action)).await,
            Err(ClientError::Protocol(_))
        ));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn capped_requests_responses_and_smaller_client_cap_are_enforced_without_renewal() {
    for length in [4096, 4097] {
        let mut body = serde_json::to_vec(&response(0)).unwrap();
        body.resize(length, b' ');
        let (sdk, _) = client(body, 200, 65536);
        let result = invoke(&sdk, 0, request(0), options(0)).await;
        if length == 4096 {
            assert!(result.is_ok());
        } else {
            assert!(matches!(
                result,
                Err(ClientError::ResponseTooLarge { limit: 4096 })
            ));
        }
    }
    let (sdk, observed) = client(serde_json::to_vec(&response(0)).unwrap(), 200, 32);
    assert!(matches!(
        invoke(&sdk, 0, request(0), options(0)).await,
        Err(ClientError::ResponseTooLarge { limit: 32 })
    ));
    assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, 32);
    let recorded = Arc::new(support::Recording {
        body: vec![],
        status: 200,
        requests: Default::default(),
    });
    let config = cognivium_client::ClientConfig::builder("https://db.example", "secret-token")
        .max_request_bytes(1)
        .build()
        .unwrap();
    let sdk = Client::with_transport(config, recorded.clone()).unwrap();
    assert!(matches!(
        invoke(&sdk, 0, request(0), options(0)).await,
        Err(ClientError::RequestTooLarge { limit: 1 })
    ));
    assert!(recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn timeout_conflict_busy_deadline_and_permanent_errors_are_single_attempt_and_redacted() {
    for (status, code, retryable) in [
        (404, "NOT_FOUND", false),
        (409, "RETENTION_CAS_CONFLICT", false),
        (503, "RETENTION_OPERATION_BUSY", true),
        (408, "DEADLINE_EXCEEDED", false),
        (500, "CORRUPTION", false),
    ] {
        let error = json!({"code":code,"retryable":retryable,"message":"sensitive/path", "trace_id":"trace", "details":{}});
        let (sdk, observed) = client(serde_json::to_vec(&error).unwrap(), status, 65536);
        let error = invoke(&sdk, 3, request(3), options(3)).await.unwrap_err();
        assert_eq!(error.server().unwrap().code, code);
        assert_eq!(error.server().unwrap().status, status);
        assert_eq!(error.server().unwrap().retryable, retryable);
        assert!(!error.to_string().contains("sensitive/path"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let timed = Arc::new(TimedOut::default());
    let config = cognivium_client::ClientConfig::builder("https://db.example", "secret-token")
        .build()
        .unwrap();
    let sdk = Client::with_transport(config, timed.clone()).unwrap();
    assert!(matches!(
        invoke(&sdk, 3, request(3), options(3)).await,
        Err(ClientError::Transport { .. })
    ));
    assert_eq!(timed.requests.lock().unwrap().len(), 1);
}
