use super::*;
use cognivium_client::{RetentionLifecycleState, RetentionSwitchBody, RetentionSwitchLimits};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../sdk/contract/v1-retention-switch.json"
    ))
    .unwrap()
}
fn body() -> RetentionSwitchBody {
    serde_json::from_value(fixture()["body"].clone()).unwrap()
}
async fn switch(
    sdk: &Client,
    rollback: bool,
    generation: u64,
    key: &str,
    body: &RetentionSwitchBody,
) -> Result<RetentionWriteResponse, ClientError> {
    if rollback {
        sdk.rollback_retention_generation(generation, key, body)
            .await
    } else {
        sdk.activate_retention_generation(generation, key, body)
            .await
    }
}
async fn options(
    sdk: &Client,
    rollback: bool,
    body: &RetentionSwitchBody,
    options: RequestOptions,
) -> Result<RetentionWriteResponse, ClientError> {
    if rollback {
        sdk.rollback_retention_generation_with_options(u64::MAX, body, options)
            .await
    } else {
        sdk.activate_retention_generation_with_options(u64::MAX, body, options)
            .await
    }
}

#[test]
fn endpoint_inventory_is_exact_keyed_post_and_preserves_full_u64_path() {
    for (endpoint, action) in [
        (
            Endpoint::activate_retention_generation(u64::MAX).unwrap(),
            "activate",
        ),
        (
            Endpoint::rollback_retention_generation(u64::MAX).unwrap(),
            "rollback",
        ),
    ] {
        assert_eq!(endpoint.method(), HttpMethod::Post);
        assert_eq!(
            endpoint.path_and_query(),
            format!("/v1/retention/generations/18446744073709551615/{action}")
        );
        assert!(endpoint.requires_idempotency());
        assert!(!endpoint.requires_approval());
    }
    assert!(Endpoint::activate_retention_generation(0).is_err());
    assert!(Endpoint::rollback_retention_generation(0).is_err());
}

#[tokio::test]
async fn both_commands_send_exact_cas_limits_and_return_original_active_receipt_once() {
    for rollback in [false, true] {
        let (sdk, observed) = client(
            serde_json::to_vec(&fixture()["active"]).unwrap(),
            200,
            65536,
        );
        let body = RetentionSwitchBody {
            limits: RetentionSwitchLimits {
                maximum_candidates: u64::MAX,
                maximum_device_io_bytes: u64::MAX,
                ..body().limits
            },
            ..body()
        };
        let receipt = switch(&sdk, rollback, u64::MAX, "stable-switch", &body)
            .await
            .unwrap();
        assert_eq!(
            (receipt.generation, receipt.commit_seq),
            (u64::MAX, u64::MAX)
        );
        assert_eq!(receipt.state, RetentionLifecycleState::Active);
        assert!(receipt.idempotent_replay);
        assert_eq!(receipt.trace_id, "original-switch-trace");
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].max_response_bytes, 4096);
        assert_eq!(requests[0].timeout, Duration::from_secs(5));
        assert!(
            requests[0]
                .headers
                .iter()
                .any(|h| h.name() == "idempotency-key" && h.value() == "stable-switch")
        );
        let wire: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
        assert_eq!(wire, serde_json::to_value(body).unwrap());
        assert!(wire.get("generation").is_none());
        assert_eq!(wire["expected_active"].as_u64(), Some(u64::MAX - 1));
        assert!(!format!("{:?}", requests[0]).contains("secret-token"));
    }
}

#[tokio::test]
async fn explicit_first_null_and_tightened_options_keep_product_deadline_and_one_key() {
    let (sdk, observed) = client(
        serde_json::to_vec(&fixture()["active"]).unwrap(),
        200,
        65536,
    );
    let first = RetentionSwitchBody {
        expected_active: None,
        limits: RetentionSwitchLimits::default(),
    };
    let options = RequestOptions {
        timeout: Some(Duration::from_secs(1)),
        ..key_options()
    };
    sdk.activate_retention_generation_with_options(u64::MAX, &first, options)
        .await
        .unwrap();
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].timeout, Duration::from_secs(1));
    let wire: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    assert!(wire.as_object().unwrap().contains_key("expected_active"));
    assert!(wire["expected_active"].is_null());
    assert_eq!(wire["limits"], fixture()["defaults"]);
}

#[tokio::test]
async fn invalid_cas_limits_keys_and_options_have_zero_network_calls() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    for rollback in [false, true] {
        for expected in [Some(0), Some(u64::MAX)] {
            assert!(
                switch(
                    &sdk,
                    rollback,
                    u64::MAX,
                    "key",
                    &RetentionSwitchBody {
                        expected_active: expected,
                        ..body()
                    }
                )
                .await
                .is_err()
            );
        }
        assert!(switch(&sdk, rollback, 0, "key", &body()).await.is_err());
        for key in ["", " bad", "bad ", "bad\n", &"x".repeat(513)] {
            assert!(
                switch(&sdk, rollback, u64::MAX, key, &body())
                    .await
                    .is_err()
            );
        }
        for limits in [
            RetentionSwitchLimits {
                deadline_ms: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                deadline_ms: 604800001,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_candidates: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_logical_io_bytes: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_device_io_bytes: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_metadata_operations: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_tail_commits: 0,
                ..body().limits
            },
            RetentionSwitchLimits {
                maximum_tail_commits: 65,
                ..body().limits
            },
        ] {
            assert!(
                switch(
                    &sdk,
                    rollback,
                    u64::MAX,
                    "key",
                    &RetentionSwitchBody { limits, ..body() }
                )
                .await
                .is_err()
            );
        }
        for opt in [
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
            assert!(options(&sdk, rollback, &body(), opt).await.is_err());
        }
    }
    assert!(
        switch(
            &sdk,
            true,
            u64::MAX,
            "key",
            &RetentionSwitchBody {
                expected_active: None,
                ..body()
            }
        )
        .await
        .is_err()
    );
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn uncertain_outcome_is_one_attempt_with_original_key_request_and_timeout() {
    for rollback in [false, true] {
        let observed = Arc::new(TimedOut::default());
        let sdk = Client::with_transport(
            ClientConfig::builder("https://db.example", "secret-token")
                .request_timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            observed.clone(),
        )
        .unwrap();
        assert!(matches!(
            switch(&sdk, rollback, u64::MAX, "original-key", &body()).await,
            Err(ClientError::Transport { .. })
        ));
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].timeout, Duration::from_secs(5));
        assert!(
            requests[0]
                .headers
                .iter()
                .any(|h| h.name() == "idempotency-key" && h.value() == "original-key")
        );
        assert_eq!(
            serde_json::from_slice::<Value>(requests[0].body.as_ref().unwrap()).unwrap(),
            serde_json::to_value(body()).unwrap()
        );
    }
}

#[tokio::test]
async fn malformed_active_receipts_are_not_current_state_or_success() {
    for rollback in [false, true] {
        for (field, value) in [
            ("generation", json!(0)),
            ("generation", json!(1)),
            ("commit_seq", json!(0)),
            ("state", json!("ready")),
            ("trace_id", json!("")),
            ("trace_id", json!("bad\n")),
            ("trace_id", json!("x".repeat(129))),
            ("path", json!("private")),
        ] {
            let mut active = fixture()["active"].clone();
            active[field] = value;
            let (sdk, observed) = client(serde_json::to_vec(&active).unwrap(), 200, 65536);
            assert!(matches!(
                switch(&sdk, rollback, u64::MAX, "key", &body()).await,
                Err(ClientError::Protocol(_))
            ));
            assert_eq!(observed.requests.lock().unwrap().len(), 1);
        }
        for wire in [b"null".to_vec(), vec![b' ';2049],
            br#"{"generation":18446744073709551615,"generation":1,"state":"active","commit_seq":1,"trace_id":"t","idempotent_replay":false}"#.to_vec()] {
            let (sdk, _) = client(wire,200,65536);
            assert!(matches!(switch(&sdk, rollback, u64::MAX, "key", &body()).await, Err(ClientError::Protocol(_))));
        }
    }
}

#[tokio::test]
async fn caps_and_original_server_error_are_preserved_without_retry_or_fake_progress() {
    for rollback in [false, true] {
        let original = serde_json::to_vec(&fixture()["error"]).unwrap();
        let (sdk, observed) = client(original.clone(), 409, 65536);
        let error = switch(&sdk, rollback, u64::MAX, "key", &body())
            .await
            .unwrap_err();
        let server = error.server().unwrap();
        assert_eq!(server.code, "RETENTION_SWITCH_CAS");
        assert_eq!(server.raw_body, original);
        assert_eq!(server.retention_build_progress().unwrap(), None);
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
        for (bytes, status, limit, expected) in [
            (vec![b'x'; 4097], 503, 65536, 4096),
            (
                serde_json::to_vec(&fixture()["active"]).unwrap(),
                200,
                32,
                32,
            ),
        ] {
            let (sdk, _) = client(bytes, status, limit);
            assert!(
                matches!(switch(&sdk,rollback,u64::MAX,"key",&body()).await,Err(ClientError::ResponseTooLarge {limit}) if limit==expected)
            );
        }
        let (_, observed) = client(b"{}".to_vec(), 200, 65536);
        let sdk = Client::with_transport(
            ClientConfig::builder("https://db.example", "secret-token")
                .max_request_bytes(1)
                .build()
                .unwrap(),
            observed.clone(),
        )
        .unwrap();
        assert!(matches!(
            switch(&sdk, rollback, u64::MAX, "key", &body()).await,
            Err(ClientError::RequestTooLarge { limit: 1 })
        ));
        assert!(observed.requests.lock().unwrap().is_empty());
    }
}
