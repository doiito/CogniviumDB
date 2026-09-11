use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, Response, StatusCode};
use axum::routing::{get, post};
use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER,
    RequestOptions,
};

async fn serve(app: Router) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), task)
}

fn versioned(mut response: Response<Body>) -> Response<Body> {
    response.headers_mut().insert(
        PROTOCOL_VERSION_HEADER,
        HeaderValue::from_static(PROTOCOL_VERSION),
    );
    response
        .headers_mut()
        .insert("content-type", HeaderValue::from_static("application/json"));
    response
}

#[tokio::test]
async fn auth_version_idempotency_and_encoded_path_are_exact() {
    let handler = |request: Request| async move {
        assert_eq!(
            request.uri().path(),
            "/v1/resources/urn:%E8%B5%84%E6%BA%90%2Fa"
        );
        assert_eq!(request.uri().query(), Some("snapshot_seq=7"));
        assert_eq!(request.headers()[PROTOCOL_VERSION_HEADER], PROTOCOL_VERSION);
        assert_eq!(request.headers()["authorization"], "Bearer secret-token");
        versioned(
            Response::builder()
                .status(StatusCode::OK)
                .body(Body::from(r#"{"id":"ok"}"#))
                .unwrap(),
        )
    };
    let app = Router::new().route("/v1/resources/{*id}", get(handler));
    let (base, task) = serve(app).await;
    let config = ClientConfig::builder(base, "secret-token")
        .allow_insecure_loopback(true)
        .build()
        .unwrap();
    let client = Client::new(config).unwrap();
    let response = client
        .execute::<serde_json::Value>(
            &Endpoint::get_resource("urn:资源/a", Some(7)).unwrap(),
            None,
            RequestOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(response.json::<serde_json::Value>().unwrap()["id"], "ok");

    let missing = client
        .execute(
            &Endpoint::ingest(),
            Some(&serde_json::json!({})),
            RequestOptions::default(),
        )
        .await;
    assert!(matches!(missing, Err(ClientError::InvalidRequest(_))));
    let body_on_get = client
        .execute(
            &Endpoint::get_resource("id", None).unwrap(),
            Some(&serde_json::json!({})),
            RequestOptions::default(),
        )
        .await;
    assert!(matches!(body_on_get, Err(ClientError::InvalidRequest(_))));
    task.abort();
}

#[tokio::test]
async fn response_limit_protocol_and_server_errors_fail_closed() {
    let app = Router::new()
        .route(
            "/v1/query",
            post(|| async {
                versioned(
                    Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .body(Body::from(
                            r#"{"code":"STORAGE_BACKPRESSURE","retryable":true,"message":"busy","trace_id":"trace-1","details":{"class":"interactive"},"future":"kept"}"#,
                        ))
                        .unwrap(),
                )
            }),
        )
        .route(
            "/v1/retrieval/graph-rag",
            post(|| async {
                versioned(
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Body::from(vec![b'x'; 1025]))
                        .unwrap(),
                )
            }),
        )
        .route(
            "/v1/knowledge/verify-answer",
            post(|| async { (StatusCode::OK, "{}") }),
        );
    let (base, task) = serve(app).await;
    let limited_client = Client::new(
        ClientConfig::builder(&base, "secret-token")
            .allow_insecure_loopback(true)
            .max_request_bytes(16)
            .build()
            .unwrap(),
    )
    .unwrap();
    let config = ClientConfig::builder(base, "secret-token")
        .allow_insecure_loopback(true)
        .max_response_bytes(1024)
        .request_timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let client = Client::new(config).unwrap();

    let request_too_large = limited_client
        .execute(
            &Endpoint::query(),
            Some(&serde_json::json!({"cypher": "this is over the bound"})),
            RequestOptions::default(),
        )
        .await;
    assert!(matches!(
        request_too_large,
        Err(ClientError::RequestTooLarge { limit: 16 })
    ));

    let error = client
        .execute(
            &Endpoint::query(),
            Some(&serde_json::json!({"cypher":"RETURN 1"})),
            RequestOptions::default(),
        )
        .await
        .unwrap_err();
    let server = error.server().unwrap();
    assert_eq!(server.status, 503);
    assert_eq!(server.code, "STORAGE_BACKPRESSURE");
    assert!(server.retryable);
    assert_eq!(server.details["class"], "interactive");
    assert!(server.raw_body.windows(6).any(|part| part == b"future"));

    let large = client
        .execute(
            &Endpoint::graph_rag(),
            Some(&serde_json::json!({})),
            RequestOptions::default(),
        )
        .await;
    assert!(matches!(
        large,
        Err(ClientError::ResponseTooLarge { limit: 1024 })
    ));

    let missing_version = client
        .execute(
            &Endpoint::verify_answer(),
            Some(&serde_json::json!({})),
            RequestOptions::default(),
        )
        .await;
    assert!(matches!(missing_version, Err(ClientError::Protocol(_))));
    task.abort();
}

#[tokio::test]
async fn request_timeout_is_classified_without_automatic_retry() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let app = Router::new().route(
        "/v1/query",
        post(move || {
            let observed = Arc::clone(&observed);
            async move {
                observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(100)).await;
                versioned(Response::new(Body::from("{}")))
            }
        }),
    );
    let (base, task) = serve(app).await;
    let client = Client::new(
        ClientConfig::builder(base, "secret-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap(),
    )
    .unwrap();
    let result = client
        .execute(
            &Endpoint::query(),
            Some(&serde_json::json!({})),
            RequestOptions {
                timeout: Some(Duration::from_millis(10)),
                ..RequestOptions::default()
            },
        )
        .await;
    assert!(matches!(
        result,
        Err(ClientError::Transport {
            kind: cognivium_client::TransportFailure::Timeout,
            ..
        })
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    task.abort();
}
