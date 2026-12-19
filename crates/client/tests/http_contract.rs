use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderValue, Response, StatusCode};
use axum::routing::{get, post};
use cognivium_client::{
    Client, ClientConfig, ClientError, Endpoint, PROTOCOL_VERSION, PROTOCOL_VERSION_HEADER,
    RequestOptions, SemanticExportFormat, SemanticExportOptions,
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

#[tokio::test(start_paused = true)]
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
    // Keep the executor runnable until the real loopback handler has the
    // request. Otherwise a paused runtime can jump to the request timer
    // while the OS is still scheduling the TCP handshake.
    let started = tokio::time::Instant::now();
    let request = tokio::spawn(async move {
        client
            .execute(
                &Endpoint::query(),
                Some(&serde_json::json!({})),
                RequestOptions {
                    timeout: Some(Duration::from_millis(10)),
                    ..RequestOptions::default()
                },
            )
            .await
    });
    let watchdog = std::time::Instant::now();
    while calls.load(std::sync::atomic::Ordering::Relaxed) == 0 {
        assert!(!request.is_finished(), "request ended before handler entry");
        assert!(
            watchdog.elapsed() < Duration::from_secs(5),
            "loopback did not connect"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(started.elapsed(), Duration::ZERO);
    tokio::time::advance(Duration::from_millis(11)).await;
    let result = request.await.unwrap();
    assert!(started.elapsed() < Duration::from_millis(100));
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

#[tokio::test]
async fn semantic_export_validates_media_length_proofs_and_encoded_path() {
    let handler = |request: Request| async move {
        assert_eq!(
            request.uri().path_and_query().unwrap().as_str(),
            "/v1/semantic/documents/document%2Fa/export?format=n_quads&snapshot_seq=7&maximum_bytes=4096&deadline_ms=800"
        );
        assert_eq!(
            request.headers()["accept"],
            "application/ld+json, application/n-quads"
        );
        let body = b"<urn:a> <urn:b> <urn:c> .\n";
        Response::builder()
            .status(StatusCode::OK)
            .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
            .header("content-type", "application/n-quads")
            .header("content-length", body.len())
            .header("x-request-id", "trace-export")
            .header("x-cognivium-export-profile", "safe-v1")
            .header("x-cognivium-dataset-digest", "blake3:dataset")
            .header("x-cognivium-content-digest", "blake3:content")
            .header("x-cognivium-context-hash", "blake3:context")
            .header("x-cognivium-document-version", "2")
            .header("x-cognivium-snapshot-seq", "7")
            .header("x-cognivium-context-generation", "3")
            .body(Body::from(body.as_slice()))
            .unwrap()
    };
    let app = Router::new().route("/v1/semantic/documents/{*id}", get(handler));
    let (base, task) = serve(app).await;
    let client = Client::new(
        ClientConfig::builder(base, "secret-token")
            .allow_insecure_loopback(true)
            .build()
            .unwrap(),
    )
    .unwrap();
    let export = client
        .semantic_export(
            "document/a",
            &SemanticExportOptions {
                format: SemanticExportFormat::NQuads,
                snapshot_seq: Some(7),
                maximum_bytes: 4096,
                deadline_ms: 800,
            },
        )
        .await
        .unwrap();
    assert_eq!(export.media_type, "application/n-quads");
    assert_eq!(export.snapshot_seq, 7);
    assert_eq!(export.document_version, 2);
    assert_eq!(export.trace_id.as_deref(), Some("trace-export"));
    task.abort();
}

#[tokio::test]
async fn semantic_export_rejects_missing_proof_headers() {
    let app = Router::new().route(
        "/v1/semantic/documents/{*id}",
        get(|| async {
            Response::builder()
                .status(StatusCode::OK)
                .header(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION)
                .header("content-type", "application/ld+json")
                .header("content-length", 2)
                .header("x-cognivium-export-profile", "safe-v1")
                .body(Body::from("{}"))
                .unwrap()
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
    let error = client
        .semantic_export("document", &SemanticExportOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(error, ClientError::Protocol(_)));
    task.abort();
}

#[tokio::test]
async fn readiness_preserves_not_ready_payload_as_health_state() {
    let app = Router::new().route(
        "/health/ready",
        get(|| async {
            versioned(
                Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .body(Body::from(r#"{"status":"not_ready","commit_seq":null}"#))
                    .unwrap(),
            )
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
    let health: serde_json::Value = client.readiness().await.unwrap();
    assert_eq!(health["status"], "not_ready");
    task.abort();
}
