use cognivium_client::*;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
#[path = "support/retention.rs"]
mod support;
use support::{TimedOut, client};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../sdk/contract/v1-retention-reclamation.json"
    ))
    .unwrap()
}
fn bytes(value: Value) -> Vec<u8> {
    serde_json::to_vec(&value).unwrap()
}
fn reclaim() -> RetentionReclaimRequest {
    serde_json::from_value(fixture()["reclaim_request"].clone()).unwrap()
}
fn discard() -> RetentionDiscardFailedRequest {
    serde_json::from_value(fixture()["discard_request"].clone()).unwrap()
}
fn token(after: u64) -> RetentionReclamationContinuation {
    serde_json::from_value(json!({"observed_head":u64::MAX,"cursor":{"version":1,"catalog_epoch":vec![1;16],"revision":u64::MAX,"after_generation":after,"state":null,"authentication":vec![2;32]}})).unwrap()
}

#[tokio::test]
async fn public_helpers_send_exact_paths_body_keys_and_u64_without_implicit_retries() {
    for (kind, path) in [
        ("reclaim", "/v1/retention/reclaim"),
        ("discard", "/v1/retention/discard-failed"),
        ("plan", "/v1/retention/reclamation-plan"),
    ] {
        let (sdk, observed) = client(
            bytes(fixture()[format!("{kind}_response")].clone()),
            200,
            65536,
        );
        for _ in 0..2 {
            match kind {
                "reclaim" => {
                    let result = sdk
                        .reclaim_retention_generations("original-key", &reclaim())
                        .await
                        .unwrap();
                    assert_eq!(result.receipt.commit_seq, u64::MAX);
                }
                "discard" => {
                    sdk.discard_failed_retention_generations("original-key", &discard())
                        .await
                        .unwrap();
                }
                _ => {
                    let result = sdk
                        .plan_retention_reclamation(&Default::default())
                        .await
                        .unwrap();
                    assert_eq!(result.observed_head, u64::MAX);
                }
            }
        }
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for request in requests.iter() {
            assert_eq!(request.url, format!("https://db.example{path}"));
            assert_eq!(
                request.max_response_bytes,
                if kind == "plan" { 32768 } else { 8192 }
            );
            let key = request
                .headers
                .iter()
                .find(|h| h.name() == "idempotency-key");
            if kind == "plan" {
                assert!(key.is_none());
            } else {
                assert_eq!(key.unwrap().value(), "original-key");
            }
            let body: Value = serde_json::from_slice(request.body.as_ref().unwrap()).unwrap();
            if kind == "plan" {
                assert_eq!(body, fixture()["plan_request"]);
            } else {
                assert_eq!(body["generations"][1].as_u64(), Some(u64::MAX));
                assert_eq!(body["expected_catalog_revision"].as_u64(), Some(u64::MAX));
            }
            assert!(!format!("{request:?}").contains("secret-token"));
        }
    }
}

#[tokio::test]
async fn frozen_opaque_paging_keeps_head_epoch_and_original_policy() {
    let mut page = fixture()["plan_response"].clone();
    page["rows"] = json!([{"generation":3,"state":"failed","retired_at":null,"artifact_bytes":null,"disposition":"incompatible_lifecycle"}]);
    page["examined"] = json!(1);
    page["continuation"] = serde_json::to_value(token(3)).unwrap();
    let request = RetentionReclamationPlanRequest {
        continuation: Some(encode_retention_reclamation_continuation(&token(2)).unwrap()),
        ..Default::default()
    };
    let (sdk, observed) = client(bytes(page), 200, 65536);
    let result = sdk.plan_retention_reclamation(&request).await.unwrap();
    assert_eq!(result.continuation.unwrap(), token(3));
    let body: Value =
        serde_json::from_slice(observed.requests.lock().unwrap()[0].body.as_ref().unwrap())
            .unwrap();
    assert_eq!(body["continuation"], request.continuation.unwrap());
}

#[tokio::test]
async fn invalid_plan_limits_policy_tokens_and_options_have_zero_network() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    for (field, value) in [
        ("limit", json!(0)),
        ("limit", json!(257)),
        ("maximum_examined", json!(4097)),
        ("maximum_output_bytes", json!(4095)),
        ("minimum_retired_commits", json!(0)),
        ("continuation", json!("{}")),
        ("continuation", json!("x".repeat(513))),
    ] {
        let mut request = fixture()["plan_request"].clone();
        request[field] = value;
        let request = serde_json::from_value(request).unwrap();
        assert!(sdk.plan_retention_reclamation(&request).await.is_err());
    }
    for changes in [
        json!({"version":2}),
        json!({"after_generation":0}),
        json!({"state":"retired"}),
        json!({"private":1}),
    ] {
        let mut value = serde_json::to_value(token(2)).unwrap();
        for (field, value2) in changes.as_object().unwrap() {
            value["cursor"][field] = value2.clone();
        }
        assert!(
            sdk.plan_retention_reclamation(&RetentionReclamationPlanRequest {
                continuation: Some(value.to_string()),
                ..Default::default()
            })
            .await
            .is_err()
        );
    }
    let duplicate = encode_retention_reclamation_continuation(&token(2))
        .unwrap()
        .replace(
            "\"observed_head\":",
            "\"observed_head\":1,\"observed_head\":",
        );
    assert!(
        sdk.plan_retention_reclamation(&RetentionReclamationPlanRequest {
            continuation: Some(duplicate),
            ..Default::default()
        })
        .await
        .is_err()
    );
    assert!(
        sdk.plan_retention_reclamation(&RetentionReclamationPlanRequest {
            operation: RetentionTerminalKind::DiscardFailed,
            minimum_retired_commits: 2,
            ..Default::default()
        })
        .await
        .is_err()
    );
    for options in [
        RequestOptions {
            idempotency_key: Some(String::new()),
            ..Default::default()
        },
        RequestOptions {
            approval_bearer_token: Some("private".into()),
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
            sdk.plan_retention_reclamation_with_options(&Default::default(), options)
                .await
                .is_err()
        );
    }
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn invalid_terminal_sets_cas_grace_keys_and_options_have_zero_network() {
    let (sdk, observed) = client(b"{}".to_vec(), 200, 65536);
    for generations in [vec![], vec![0], vec![2, 1], vec![1, 1], (1..=257).collect()] {
        let mut r = reclaim();
        r.generations = generations.clone();
        assert!(sdk.reclaim_retention_generations("key", &r).await.is_err());
        let mut d = discard();
        d.generations = generations;
        assert!(
            sdk.discard_failed_retention_generations("key", &d)
                .await
                .is_err()
        );
    }
    for key in ["", " key", "key ", "k\n", "k\0"] {
        assert!(
            sdk.reclaim_retention_generations(key, &reclaim())
                .await
                .is_err()
        );
        assert!(
            sdk.discard_failed_retention_generations(key, &discard())
                .await
                .is_err()
        );
    }
    assert!(
        sdk.reclaim_retention_generations("k".repeat(513), &reclaim())
            .await
            .is_err()
    );
    let mut r = reclaim();
    r.expected_catalog_revision = 0;
    assert!(sdk.reclaim_retention_generations("key", &r).await.is_err());
    r = reclaim();
    r.minimum_retired_commits = 0;
    assert!(sdk.reclaim_retention_generations("key", &r).await.is_err());
    let mut d = discard();
    d.expected_catalog_revision = 0;
    assert!(
        sdk.discard_failed_retention_generations("key", &d)
            .await
            .is_err()
    );
    for options in [
        RequestOptions::default(),
        RequestOptions {
            idempotency_key: Some("key".into()),
            approval_bearer_token: Some("private".into()),
            ..Default::default()
        },
        RequestOptions {
            idempotency_key: Some("key".into()),
            timeout: Some(Duration::ZERO),
            ..Default::default()
        },
    ] {
        assert!(
            sdk.reclaim_retention_generations_with_options(&reclaim(), options.clone())
                .await
                .is_err()
        );
        assert!(
            sdk.discard_failed_retention_generations_with_options(&discard(), options)
                .await
                .is_err()
        );
    }
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn plan_rejects_wrong_operation_policy_row_order_grace_and_progress_tokens() {
    let mut invalid = vec![Value::Null, json!({})];
    for (field, value) in [
        ("operation", json!("discard_failed")),
        ("minimum_retired_commits", json!(2)),
        ("examined", json!(0)),
        ("examined", json!(257)),
        ("rows", json!([])),
        ("private_path", json!("sensitive")),
    ] {
        let mut page = fixture()["plan_response"].clone();
        page[field] = value;
        if field == "rows" {
            page["rows"] = Value::Array(vec![page["rows"].clone(); 65]);
        }
        invalid.push(page);
    }
    for (field, value) in [
        ("generation", json!(0)),
        ("generation", json!(2)),
        ("retired_at", Value::Null),
        ("retired_at", json!(u64::MAX)),
        ("disposition", json!("incompatible_lifecycle")),
        ("private", json!(1)),
    ] {
        let mut page = fixture()["plan_response"].clone();
        page["rows"][0][field] = value;
        invalid.push(page);
    }
    for (field, value) in [("observed_head", json!(1)), ("cursor", json!({}))] {
        let mut page = fixture()["plan_response"].clone();
        let mut t = serde_json::to_value(token(2)).unwrap();
        t[field] = value;
        page["continuation"] = t;
        invalid.push(page);
    }
    let mut backwards = fixture()["plan_response"].clone();
    backwards["continuation"] = serde_json::to_value(token(1)).unwrap();
    invalid.push(backwards);
    for page in invalid {
        let (sdk, _) = client(bytes(page), 200, 65536);
        assert!(matches!(
            sdk.plan_retention_reclamation(&Default::default()).await,
            Err(ClientError::Protocol(_))
        ));
    }
    for (disposition, retired_at) in [("grace_pending", u64::MAX), ("busy", u64::MAX - 1)] {
        let mut page = fixture()["plan_response"].clone();
        page["rows"][0]["disposition"] = json!(disposition);
        page["rows"][0]["retired_at"] = json!(retired_at);
        let (sdk, _) = client(bytes(page), 200, 65536);
        sdk.plan_retention_reclamation(&Default::default())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn terminal_rejects_forged_receipts_missing_progress_and_invalid_arithmetic() {
    let mut invalid = vec![Value::Null, json!({})];
    for (field, value) in [
        ("operation", json!("discard_failed")),
        ("generations", json!([1])),
        ("generations", json!([u64::MAX, 1])),
        ("state", json!("retired")),
        ("commit_seq", json!(0)),
        ("trace_id", json!(" x")),
        ("trace_id", json!("x".repeat(129))),
        ("idempotent_replay", json!(true)),
        ("private", json!(1)),
    ] {
        let mut v = fixture()["reclaim_response"].clone();
        v["receipt"][field] = value;
        invalid.push(v);
    }
    for progress in [
        Value::Null,
        json!({}),
        json!({"quarantined":0,"quarantined_bytes":1,"physical_pending":2}),
        json!({"quarantined":0,"quarantined_bytes":0,"physical_pending":1}),
        json!({"quarantined":u64::MAX,"quarantined_bytes":0,"physical_pending":1}),
        json!({"quarantined":3,"quarantined_bytes":1,"physical_pending":0}),
    ] {
        let mut v = fixture()["reclaim_response"].clone();
        v["physical_progress"] = progress;
        invalid.push(v);
    }
    let mut missing = fixture()["reclaim_response"].clone();
    missing.as_object_mut().unwrap().remove("physical_progress");
    invalid.push(missing);
    for value in invalid {
        let (sdk, _) = client(bytes(value), 200, 65536);
        assert!(matches!(
            sdk.reclaim_retention_generations("original", &reclaim())
                .await,
            Err(ClientError::Protocol(_))
        ));
    }
    for kind in ["reclaim", "discard"] {
        let raw = fixture()[format!("{kind}_response")]
            .to_string()
            .replace("\"commit_seq\":", "\"commit_seq\":1,\"commit_seq\":");
        let (sdk, _) = client(raw.into_bytes(), 200, 65536);
        let result = if kind == "reclaim" {
            sdk.reclaim_retention_generations("original", &reclaim())
                .await
        } else {
            sdk.discard_failed_retention_generations("original", &discard())
                .await
        };
        assert!(matches!(result, Err(ClientError::Protocol(_))));
    }
}

#[tokio::test]
async fn replay_is_original_logical_truth_with_null_physical_observation() {
    for kind in ["reclaim", "discard"] {
        let mut value = fixture()[format!("{kind}_response")].clone();
        value["receipt"]["idempotent_replay"] = json!(true);
        value["physical_progress"] = Value::Null;
        let (sdk, _) = client(bytes(value), 200, 65536);
        let result = if kind == "reclaim" {
            sdk.reclaim_retention_generations("original", &reclaim())
                .await
        } else {
            sdk.discard_failed_retention_generations("original", &discard())
                .await
        }
        .unwrap();
        assert!(result.receipt.idempotent_replay);
        assert!(result.physical_progress.is_none());
        assert_eq!(result.receipt.commit_seq, u64::MAX);
    }
}

#[tokio::test]
async fn paging_rejects_frozen_head_epoch_revision_and_cursor_drift() {
    let request = RetentionReclamationPlanRequest {
        continuation: Some(encode_retention_reclamation_continuation(&token(2)).unwrap()),
        ..Default::default()
    };
    let mut valid = fixture()["plan_response"].clone();
    valid["rows"] = json!([{"generation":3,"state":"failed","retired_at":null,"artifact_bytes":null,"disposition":"incompatible_lifecycle"}]);
    valid["examined"] = json!(1);
    valid["continuation"] = serde_json::to_value(token(3)).unwrap();
    for path in [
        "head",
        "revision",
        "epoch",
        "after",
        "state",
        "token_head",
        "token_revision",
    ] {
        let mut page = valid.clone();
        match path {
            "head" => page["observed_head"] = json!(1),
            "revision" => page["revision"] = json!(1),
            "epoch" => page["continuation"]["cursor"]["catalog_epoch"] = json!(vec![3; 16]),
            "after" => page["continuation"]["cursor"]["after_generation"] = json!(2),
            "state" => page["continuation"]["cursor"]["state"] = json!("retired"),
            "token_head" => page["continuation"]["observed_head"] = json!(1),
            _ => page["continuation"]["cursor"]["revision"] = json!(1),
        }
        let (sdk, _) = client(bytes(page), 200, 65536);
        assert!(
            matches!(
                sdk.plan_retention_reclamation(&request).await,
                Err(ClientError::Protocol(_))
            ),
            "{path}"
        );
    }
    let duplicate = fixture()["plan_response"]
        .to_string()
        .replace("\"revision\":", "\"revision\":1,\"revision\":");
    let (sdk, _) = client(duplicate.into_bytes(), 200, 65536);
    assert!(matches!(
        sdk.plan_retention_reclamation(&Default::default()).await,
        Err(ClientError::Protocol(_))
    ));
}

#[tokio::test]
async fn discard_allows_unbound_failed_but_never_grace_pending_or_excess_progress() {
    let request = RetentionReclamationPlanRequest {
        operation: RetentionTerminalKind::DiscardFailed,
        ..Default::default()
    };
    for disposition in [
        "eligible",
        "busy",
        "grace_pending",
        "incompatible_lifecycle",
    ] {
        let mut page = fixture()["plan_response"].clone();
        page["operation"] = json!("discard_failed");
        page["rows"] = json!([{"generation":1,"state":"failed","retired_at":null,"artifact_bytes":null,"disposition":disposition}]);
        page["examined"] = json!(1);
        let (sdk, _) = client(bytes(page), 200, 65536);
        assert_eq!(
            sdk.plan_retention_reclamation(&request).await.is_ok(),
            ["eligible", "busy"].contains(&disposition)
        );
    }
    for count in [0, 2, 3] {
        let mut outcome = fixture()["discard_response"].clone();
        outcome["physical_progress"] =
            json!({"quarantined":0,"quarantined_bytes":0,"physical_pending":count});
        let (sdk, _) = client(bytes(outcome), 200, 65536);
        assert_eq!(
            sdk.discard_failed_retention_generations("original", &discard())
                .await
                .is_ok(),
            count <= 2
        );
    }
}

#[tokio::test]
async fn transport_caps_before_parsing_and_smaller_client_cap_and_business_deadline() {
    for (kind, cap) in [("plan", 4096), ("reclaim", 8192)] {
        for length in [cap, cap + 1] {
            let mut body = bytes(fixture()[format!("{kind}_response")].clone());
            body.resize(length, b' ');
            let (sdk, observed) = client(body, 200, 65536);
            let result = if kind == "plan" {
                sdk.plan_retention_reclamation(&RetentionReclamationPlanRequest {
                    maximum_output_bytes: cap,
                    ..Default::default()
                })
                .await
                .map(|_| ())
            } else {
                sdk.reclaim_retention_generations("original", &reclaim())
                    .await
                    .map(|_| ())
            };
            if length == cap {
                result.unwrap();
            } else {
                assert!(matches!(result,Err(ClientError::ResponseTooLarge{limit}) if limit==cap));
            }
            assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, cap);
        }
    }
    let (sdk, observed) = client(bytes(fixture()["reclaim_response"].clone()), 200, 32);
    assert!(matches!(
        sdk.reclaim_retention_generations("original", &reclaim())
            .await,
        Err(ClientError::ResponseTooLarge { limit: 32 })
    ));
    assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, 32);
    let (sdk, observed) = client(bytes(fixture()["reclaim_response"].clone()), 200, 65536);
    sdk.reclaim_retention_generations_with_options(
        &reclaim(),
        RequestOptions {
            idempotency_key: Some("original".into()),
            timeout: Some(Duration::from_secs(1)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let requests = observed.requests.lock().unwrap();
    assert_eq!(requests[0].timeout, Duration::from_secs(1));
    let body: Value = serde_json::from_slice(requests[0].body.as_ref().unwrap()).unwrap();
    assert_eq!(body["limits"]["deadline_ms"], 30000);
}

#[tokio::test]
async fn unknown_commit_and_native_conflict_errors_are_single_attempt_and_redacted() {
    for (status, code, retryable) in [
        (409, "RETENTION_CATALOG_REVISION", false),
        (503, "RETENTION_OPERATION_BUSY", true),
        (500, "RECOVERY_REQUIRED", false),
    ] {
        let body = json!({"code":code,"retryable":retryable,"message":"sensitive/path","trace_id":"original","details":{}});
        let (sdk, observed) = client(bytes(body), status, 65536);
        let error = sdk
            .reclaim_retention_generations("original", &reclaim())
            .await
            .unwrap_err();
        assert_eq!(error.server().unwrap().code, code);
        assert_eq!(error.server().unwrap().retryable, retryable);
        assert!(!error.to_string().contains("sensitive"));
        assert_eq!(observed.requests.lock().unwrap().len(), 1);
    }
    let transport = Arc::new(TimedOut::default());
    let sdk = Client::with_transport(
        ClientConfig::builder("https://db.example", "secret-token")
            .build()
            .unwrap(),
        transport.clone(),
    )
    .unwrap();
    assert!(matches!(
        sdk.discard_failed_retention_generations("original", &discard())
            .await,
        Err(ClientError::Transport { .. })
    ));
    assert_eq!(transport.requests.lock().unwrap().len(), 1);
}
