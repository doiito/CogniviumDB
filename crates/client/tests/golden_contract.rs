use std::fmt;
use std::sync::{Arc, Mutex};

use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, PROTOCOL_VERSION, RequestOptions, Transport,
    TransportFuture, TransportRequest, TransportResponse,
};
use serde_json::Value;

#[derive(Clone)]
struct GoldenTransport {
    status: u16,
    body: Vec<u8>,
    observed: Arc<Mutex<Vec<TransportRequest>>>,
}

impl fmt::Debug for GoldenTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GoldenTransport")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

impl Transport for GoldenTransport {
    fn execute(&self, request: TransportRequest) -> TransportFuture<'_> {
        self.observed.lock().unwrap().push(request);
        let response = TransportResponse::new(
            self.status,
            [
                ("content-type".to_owned(), "application/json".to_owned()),
                (
                    "x-cognivium-protocol-version".to_owned(),
                    PROTOCOL_VERSION.to_owned(),
                ),
            ],
            self.body.clone(),
        );
        Box::pin(async move { Ok(response) })
    }
}

fn golden() -> Value {
    serde_json::from_str(include_str!("../../../sdk/contract/v1-golden.json")).unwrap()
}

#[tokio::test]
async fn sql_preserves_the_shared_fixed_snapshot_and_result() {
    let sample: Value =
        serde_json::from_str(include_str!("../../../sdk/contract/v1-sql.json")).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let transport = GoldenTransport {
        status: 200,
        body: serde_json::to_vec(&sample["response"]).unwrap(),
        observed: observed.clone(),
    };
    let config = ClientConfig::builder("https://db.example", "reader-key")
        .build()
        .unwrap();
    let client = Client::with_transport(config, Arc::new(transport)).unwrap();
    let result: Value = client.query_sql(&sample["request"]).await.unwrap();
    assert_eq!(result, sample["response"]);
    let requests = observed.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let sent = &requests[0];
    assert_eq!(sent.method, cognivium_client::HttpMethod::Post);
    assert_eq!(sample["http"]["method"], "POST");
    assert_eq!(
        sent.url,
        format!(
            "https://db.example{}",
            sample["http"]["path"].as_str().unwrap()
        )
    );
    assert!(
        !sent
            .headers
            .iter()
            .any(|h| h.name().eq_ignore_ascii_case("idempotency-key"))
    );
    let body: Value = serde_json::from_slice(sent.body.as_deref().unwrap()).unwrap();
    assert_eq!(body, sample["request"]);
}

#[tokio::test]
async fn shared_golden_contract_matches_paths_headers_and_server_errors() {
    let golden = golden();
    assert_eq!(golden["protocol_version"], PROTOCOL_VERSION);
    let resource = &golden["resource_path"];
    let resource_endpoint = Endpoint::get_resource(
        resource["id"].as_str().unwrap(),
        resource["snapshot_seq"].as_u64(),
    )
    .unwrap();
    assert_eq!(
        resource_endpoint.path_and_query(),
        resource["path_and_query"].as_str().unwrap()
    );
    let outbox = &golden["outbox_path"];
    let outbox_endpoint = Endpoint::outbox(
        outbox["consumer"].as_str(),
        outbox["after_seq"].as_u64(),
        outbox["limit"].as_u64().map(|value| value as usize),
    )
    .unwrap();
    assert_eq!(
        outbox_endpoint.path_and_query(),
        outbox["path_and_query"].as_str().unwrap()
    );
    let memory_ttl = &golden["memory_ttl_reap_path"];
    let memory_ttl_endpoint = Endpoint::reap_expired_memories();
    assert_eq!(
        memory_ttl_endpoint.path_and_query(),
        memory_ttl["path_and_query"].as_str().unwrap()
    );
    assert_eq!(
        memory_ttl_endpoint.requires_idempotency(),
        memory_ttl["requires_idempotency"].as_bool().unwrap()
    );
    let retention = &golden["artifact_retention_reap_path"];
    let retention_endpoint = Endpoint::reap_retained_artifacts();
    assert_eq!(
        retention_endpoint.path_and_query(),
        retention["path_and_query"].as_str().unwrap()
    );
    assert_eq!(
        retention_endpoint.requires_idempotency(),
        retention["requires_idempotency"].as_bool().unwrap()
    );
    let contradiction = &golden["contradiction_open_path"];
    let contradiction_endpoint = Endpoint::open_contradiction();
    assert_eq!(
        contradiction_endpoint.path_and_query(),
        contradiction["path_and_query"].as_str().unwrap()
    );
    assert_eq!(
        contradiction_endpoint.requires_idempotency(),
        contradiction["requires_idempotency"].as_bool().unwrap()
    );
    let deletion = &golden["deletion_record_path"];
    let deletion_endpoint =
        Endpoint::get_deletion_record(deletion["id"].as_str().unwrap()).unwrap();
    assert_eq!(
        deletion_endpoint.path_and_query(),
        deletion["path_and_query"].as_str().unwrap()
    );

    let hold = &golden["deletion_hold_paths"];
    let establish = Endpoint::establish_deletion_hold(hold["id"].as_str().unwrap()).unwrap();
    let release = Endpoint::release_deletion_hold(hold["id"].as_str().unwrap()).unwrap();
    assert_eq!(establish.path_and_query(), hold["establish"]);
    assert_eq!(release.path_and_query(), hold["release"]);
    assert_eq!(
        establish.requires_approval(),
        hold["requires_approval"].as_bool().unwrap()
    );
    assert!(release.requires_approval());

    let server = &golden["server_error"];
    let body = serde_json::to_vec(&server["body"]).unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let transport = Arc::new(GoldenTransport {
        status: server["status"].as_u64().unwrap() as u16,
        body,
        observed: observed.clone(),
    });
    let config = ClientConfig::builder("https://db.example", "secret-token")
        .build()
        .unwrap();
    let client = Client::with_transport(config, transport).unwrap();
    let error = client
        .execute(
            &Endpoint::query(),
            Some(&serde_json::json!({"cypher": "RETURN 1"})),
            RequestOptions::default(),
        )
        .await
        .unwrap_err();
    let ClientError::Server(error) = error else {
        panic!("expected shared server error, got {error:?}");
    };
    assert_eq!(error.status, 503);
    assert_eq!(error.code, "STORAGE_BACKPRESSURE");
    assert!(error.retryable);
    assert_eq!(error.message, "设备繁忙");
    assert_eq!(error.details["class"], "interactive");
    assert!(
        String::from_utf8(error.raw_body)
            .unwrap()
            .contains("future_field")
    );

    let request = observed.lock().unwrap().pop().unwrap();
    assert!(request.headers.iter().any(|header| {
        header
            .name()
            .eq_ignore_ascii_case("x-cognivium-protocol-version")
            && header.value() == PROTOCOL_VERSION
    }));
}
