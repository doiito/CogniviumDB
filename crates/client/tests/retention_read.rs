use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, HttpMethod, RequestOptions,
    RetentionGenerationsRequest, RetentionLifecycleState, RetentionReadRequest, Transport,
    TransportFuture, TransportRequest, TransportResponse, encode_retention_continuation,
};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../sdk/contract/v1-retention-read.json")).unwrap()
}

#[derive(Debug)]
struct Recording {
    status: u16,
    body: Vec<u8>,
    requests: Mutex<Vec<TransportRequest>>,
}

impl Transport for Recording {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.requests.lock().unwrap().push(request);
        Box::pin(async move {
            Ok(TransportResponse::new(
                self.status,
                [
                    ("content-type".to_owned(), "application/json".to_owned()),
                    ("x-cognivium-protocol-version".to_owned(), "1".to_owned()),
                ],
                self.body.clone(),
            ))
        })
    }
}

fn make_client(value: &Value, status: u16, limit: usize) -> (Client, Arc<Recording>) {
    raw_client(serde_json::to_vec(value).unwrap(), status, limit)
}

fn raw_client(body: Vec<u8>, status: u16, limit: usize) -> (Client, Arc<Recording>) {
    let transport = Arc::new(Recording {
        status,
        body,
        requests: Mutex::new(Vec::new()),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .max_response_bytes(limit)
        .request_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    (
        Client::with_transport(config, transport.clone()).unwrap(),
        transport,
    )
}

#[test]
fn extension_endpoint_inventory_matches_shared_wire_fixture() {
    let endpoints = [
        Endpoint::retention_generations(&RetentionGenerationsRequest::default()).unwrap(),
        Endpoint::retention_generation(u64::MAX, RetentionReadRequest::default()).unwrap(),
        Endpoint::retention_health(RetentionReadRequest::default()).unwrap(),
    ];
    let golden = fixture();
    for (endpoint, expected) in endpoints
        .iter()
        .zip(golden["endpoints"].as_array().unwrap())
    {
        assert_eq!(endpoint.method(), HttpMethod::Get);
        assert_eq!(
            endpoint.path_and_query(),
            expected["path_and_query"].as_str().unwrap()
        );
        assert!(!endpoint.requires_idempotency());
        assert!(!endpoint.requires_approval());
    }
}

#[tokio::test]
async fn typed_get_and_health_preserve_full_u64_and_do_not_transmit_bodies() {
    let golden = fixture();
    let (get, observed) = make_client(&golden["metadata"], 200, 65536);
    let metadata = get
        .retention_generation(u64::MAX, RetentionReadRequest::default())
        .await
        .unwrap();
    assert_eq!(metadata.generation, u64::MAX);
    assert_eq!(metadata.target_seq, u64::MAX);
    assert_eq!(metadata.artifact_bytes, None);
    {
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].max_response_bytes, 2048);
        assert!(requests[0].body.is_none());
        assert!(!format!("{:?}", requests[0]).contains("secret-token"));
    }
    let (health, _) = make_client(&golden["health"], 200, 65536);
    let health = health
        .retention_health(RetentionReadRequest::default())
        .await
        .unwrap();
    assert_eq!(health.catalog_revision, u64::MAX);
    assert_eq!(health.provider_config_bytes, u64::MAX);
}

#[tokio::test]
async fn hard_request_limits_reject_before_any_upstream_call() {
    let (client, observed) = make_client(&json!({}), 200, 65536);
    for (key, value) in [
        ("limit", 0),
        ("limit", 257),
        ("maximum_examined", 0),
        ("maximum_examined", 4097),
        ("maximum_output_bytes", 2047),
        ("maximum_output_bytes", 131073),
        ("deadline_ms", 0),
        ("deadline_ms", 30001),
    ] {
        let mut request = serde_json::to_value(RetentionGenerationsRequest::default()).unwrap();
        request[key] = json!(value);
        let request = serde_json::from_value(request).unwrap();
        assert!(matches!(
            client.retention_generations(&request).await,
            Err(ClientError::InvalidRequest(_))
        ));
    }
    assert!(
        client
            .retention_generation(0, RetentionReadRequest::default())
            .await
            .is_err()
    );
    assert!(
        client
            .retention_health(RetentionReadRequest { deadline_ms: 0 })
            .await
            .is_err()
    );
    let request = RetentionGenerationsRequest {
        continuation: Some(" ".repeat(513)),
        ..Default::default()
    };
    assert!(client.retention_generations(&request).await.is_err());
    assert!(observed.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn empty_filtered_page_advances_with_an_exact_opaque_token() {
    let (client, observed) = make_client(&fixture()["empty_filtered_page"], 200, 65536);
    let request = RetentionGenerationsRequest {
        state: Some(RetentionLifecycleState::Retired),
        maximum_examined: 1,
        ..Default::default()
    };
    let page = client.retention_generations(&request).await.unwrap();
    assert!(page.rows.is_empty());
    let token = page.continuation.unwrap();
    let encoded = encode_retention_continuation(&token).unwrap();
    assert!(encoded.contains("18446744073709551615"));
    let next = RetentionGenerationsRequest {
        continuation: Some(encoded),
        ..request
    };
    let endpoint = Endpoint::retention_generations(&next).unwrap();
    assert!(endpoint.path_and_query().contains("&continuation=%7B"));
    assert_eq!(endpoint.path_and_query().matches("&state=").count(), 1);
    // Same position cannot be returned a second time; there is no implicit retry.
    assert!(matches!(
        client.retention_generations(&next).await,
        Err(ClientError::Protocol(_))
    ));
    assert_eq!(observed.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn page_rejects_count_order_filter_and_continuation_contract_violations() {
    let row = fixture()["metadata"].clone();
    let good = json!({"rows": [row], "revision": 9, "examined": 1, "continuation": null});
    let mut invalid = vec![];
    for (key, value) in [
        ("examined", json!(0)),
        ("examined", json!(4097)),
        ("rows", json!([row.clone(), row.clone()])),
        ("extra", json!(true)),
    ] {
        let mut changed = good.clone();
        changed[key] = value;
        invalid.push(changed);
    }
    let mut zero = good.clone();
    zero["rows"][0]["generation"] = json!(0);
    invalid.push(zero);
    let mut wrong_type = good.clone();
    wrong_type["rows"][0]["generation"] = json!("1");
    invalid.push(wrong_type);
    for value in invalid {
        let (client, _) = make_client(&value, 200, 65536);
        assert!(
            matches!(
                client
                    .retention_generations(&RetentionGenerationsRequest::default())
                    .await,
                Err(ClientError::Protocol(_))
            ),
            "{value}"
        );
    }
    let (client, _) = make_client(&good, 200, 65536);
    let filter = RetentionGenerationsRequest {
        state: Some(RetentionLifecycleState::Retired),
        ..Default::default()
    };
    assert!(matches!(
        client.retention_generations(&filter).await,
        Err(ClientError::Protocol(_))
    ));
    for (key, value) in [
        ("version", json!(2)),
        ("after_generation", json!(0)),
        ("state", json!("active")),
        ("revision", json!(8)),
    ] {
        let mut page = fixture()["empty_filtered_page"].clone();
        page["continuation"][key] = value;
        let (client, _) = make_client(&page, 200, 65536);
        assert!(matches!(
            client.retention_generations(&filter).await,
            Err(ClientError::Protocol(_))
        ));
    }
}

#[tokio::test]
async fn continuation_rejects_shape_filter_epoch_and_revision_drift() {
    let golden = fixture();
    let token: cognivium_client::RetentionCatalogContinuation =
        serde_json::from_value(golden["empty_filtered_page"]["continuation"].clone()).unwrap();
    let request = RetentionGenerationsRequest {
        state: Some(RetentionLifecycleState::Retired),
        continuation: Some(encode_retention_continuation(&token).unwrap()),
        ..Default::default()
    };
    for input in [
        "{}".to_owned(),
        "{\"subject\":\"inject\"}".to_owned(),
        "not-json&state=active".to_owned(),
    ] {
        assert!(
            Endpoint::retention_generations(&RetentionGenerationsRequest {
                continuation: Some(input),
                ..request.clone()
            })
            .is_err()
        );
    }
    assert!(
        Endpoint::retention_generations(&RetentionGenerationsRequest {
            state: None,
            ..request.clone()
        })
        .is_err()
    );
    for drift in ["revision", "epoch"] {
        let mut page = golden["empty_filtered_page"].clone();
        page["continuation"]["after_generation"] = json!(8);
        if drift == "epoch" {
            page["continuation"]["catalog_epoch"][0] = json!(3);
        } else {
            page["revision"] = json!(1);
            page["continuation"]["revision"] = json!(1);
        }
        let (client, _) = make_client(&page, 200, 65536);
        assert!(matches!(
            client.retention_generations(&request).await,
            Err(ClientError::Protocol(_))
        ));
    }
}

#[tokio::test]
async fn cursor_conflict_is_one_call_without_hidden_restart_or_retry() {
    let (client, observed) = make_client(&fixture()["cursor_error"], 409, 65536);
    let error = client
        .retention_generations(&RetentionGenerationsRequest::default())
        .await
        .unwrap_err();
    let error = error.server().unwrap();
    assert_eq!(error.status, 409);
    assert_eq!(error.code, "RETENTION_CATALOG_CURSOR");
    assert!(!error.retryable);
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn response_limit_is_tightened_before_decode_even_for_injected_transport() {
    let (client, observed) = raw_client(vec![b'X'; 2049], 200, 65536);
    assert!(matches!(
        client
            .retention_health(RetentionReadRequest::default())
            .await,
        Err(ClientError::ResponseTooLarge { limit: 2048 })
    ));
    assert_eq!(
        observed.requests.lock().unwrap()[0].max_response_bytes,
        2048
    );
    let (client, observed) = raw_client(vec![b'X'; 129], 409, 128);
    assert!(matches!(
        client
            .retention_health(RetentionReadRequest::default())
            .await,
        Err(ClientError::ResponseTooLarge { limit: 128 })
    ));
    assert_eq!(observed.requests.lock().unwrap()[0].max_response_bytes, 128);
}

#[tokio::test]
async fn explicit_network_timeout_never_extends_configuration_or_changes_server_deadline() {
    let (client, observed) = make_client(&fixture()["health"], 200, 65536);
    client
        .retention_health_with_options(
            RetentionReadRequest { deadline_ms: 900 },
            RequestOptions {
                timeout: Some(Duration::from_millis(10)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    {
        let requests = observed.requests.lock().unwrap();
        assert_eq!(requests[0].timeout, Duration::from_millis(10));
        assert!(requests[0].url.ends_with("?deadline_ms=900"));
    }
    assert!(
        client
            .retention_health_with_options(
                RetentionReadRequest::default(),
                RequestOptions {
                    timeout: Some(Duration::from_secs(6)),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(observed.requests.lock().unwrap().len(), 1);
}
