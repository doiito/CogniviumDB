use super::*;
use http_body_util::BodyExt;
use prost::Message;
use serde_json::{Value, json};
use tower::ServiceExt;

const RPC: &str = "/cognivium.query.v1.SqlService/Execute";

#[derive(Clone, Message)]
struct Envelope {
    #[prost(bytes = "vec", tag = "1")]
    json: Vec<u8>,
}

fn frame(data: &Value) -> Vec<u8> {
    let payload = Envelope {
        json: data.to_string().into_bytes(),
    }
    .encode_to_vec();
    let mut out = vec![0];
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend(payload);
    out
}

fn request() -> axum::http::request::Builder {
    Request::builder()
        .version(axum::http::Version::HTTP_2)
        .method("POST")
        .uri(RPC)
        .header("authorization", "Bearer query-key")
        .header("content-type", "application/grpc+proto")
}

fn fixture() -> (tempfile::TempDir, Arc<Database>, Router) {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(Database::open(crate::DatabaseConfig::new(root.path())).unwrap());
    let keys = ApiKeys::parse("query-key=tenant-a|roles=reader|allow=query.execute").unwrap();
    let app = router(db.clone(), keys, 1024);
    (root, db, app)
}

#[tokio::test]
async fn sql_sdk_golden_frames_hold_the_requested_snapshot() {
    let sample: Value =
        serde_json::from_str(include_str!("../../../sdk/contract/v1-sql.json")).unwrap();
    assert_eq!(sample["rpc"], RPC);
    let decode = |key: &str| {
        let hex = sample[key].as_str().unwrap();
        assert!(hex.is_ascii() && hex.len().is_multiple_of(2));
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>()
    };
    let payload = decode("request_proto_hex");
    let decoded = Envelope::decode(payload.as_slice()).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&decoded.json).unwrap(),
        sample["request"]
    );
    let mut data = vec![0];
    data.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    data.extend(payload);
    let (_dir, db, app) = fixture();
    for seq in 1..=38 {
        let key = format!("sdk-{seq}");
        let subject = if seq >= 35 { "知识库" } else { "其他" };
        let mut input = crate::api::tests::graph_observation(subject, &key);
        input.predicate = format!("related-{seq}");
        input.confidence = match seq {
            35 => 0.75, // Below the default threshold, must not appear in SQL.
            38 => 0.875,
            _ => 0.9375,
        };
        let receipt = db.ingest("tenant-a", &key, input).unwrap();
        assert_eq!(receipt.commit_seq, seq);
        if seq == 35 {
            assert_eq!(receipt.status, ObservationStatus::ReviewRequired);
            assert!(receipt.claim_ids.is_empty());
        } else {
            assert_eq!(receipt.status, ObservationStatus::Committed);
            assert_eq!(receipt.claim_ids.len(), 1);
        }
    }
    let resp = app
        .clone()
        .oneshot(request().body(Body::from(data)).unwrap())
        .await
        .unwrap();
    let mut body = resp.into_body();
    let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(&bytes[5..], decode("response_proto_hex"));
    assert_eq!(
        body.frame()
            .await
            .unwrap()
            .unwrap()
            .into_trailers()
            .unwrap()["grpc-status"],
        "0"
    );
    let reply = Envelope::decode(&bytes[5..]).unwrap();
    let http = |value: Value| {
        Request::builder()
            .method(sample["http"]["method"].as_str().unwrap())
            .uri(sample["http"]["path"].as_str().unwrap())
            .header("authorization", "Bearer query-key")
            .header("content-type", "application/json")
            .body(Body::from(value.to_string()))
            .unwrap()
    };
    let response = app
        .clone()
        .oneshot(http(sample["request"].clone()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let json = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(&json[..], reply.json);
    assert_eq!(
        serde_json::from_slice::<Value>(&json).unwrap(),
        sample["response"]
    );

    let mut head = sample["request"].clone();
    head.as_object_mut().unwrap().remove("snapshot_seq");
    let response = app.oneshot(http(head)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    let live: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(live["snapshot_seq"], 38);
    assert_eq!(live["rows"][0][2], 0.875);
}

#[tokio::test]
async fn sql_unary_wire_matches_http_and_releases_both_owners() {
    let (_dir, db, app) = fixture();
    let payload = json!({"sql":"SELECT count(*) AS n,avg(confidence) AS mean FROM claims", "valid_time":1, "deadline_ms":30000});
    let http = Request::builder()
        .method("POST")
        .uri("/v1/query/sql")
        .header("authorization", "Bearer query-key")
        .header("content-type", "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let resp = app.clone().oneshot(http).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let expected = axum::body::to_bytes(resp.into_body(), 4096)
        .await
        .unwrap()
        .to_vec();
    let before = db.metrics().unwrap().query_wire_memory.used;
    for deliver in [false, true] {
        let resp = app
            .clone()
            .oneshot(request().body(Body::from(frame(&payload))).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()[CONTENT_TYPE], "application/grpc+proto");
        assert_eq!(resp.headers()[CACHE_CONTROL], "no-store");
        let mut body = resp.into_body();
        assert!(db.metrics().unwrap().query_wire_memory.used > before);
        if deliver {
            let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
            assert_eq!(bytes[0], 0);
            assert_eq!(
                u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize,
                bytes.len() - 5
            );
            let out = Envelope::decode(&bytes[5..]).unwrap();
            assert_eq!(out.json, expected);
            let trailers = body
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_trailers()
                .unwrap();
            assert_eq!(trailers["grpc-status"], "0");
            assert!(body.frame().await.is_none());
            assert!(db.metrics().unwrap().query_wire_memory.used > before);
            drop(bytes);
        }
        drop(body);
        assert_eq!(db.metrics().unwrap().query_wire_memory.used, before);
    }
}

#[tokio::test]
async fn sql_unary_refuses_malformed_or_unauthorized_calls_without_reflecting_data() {
    let (_dir, db, app) = fixture();
    let valid = frame(&json!({"sql":"SELECT 1"}));
    let mut compressed = valid.clone();
    compressed[0] = 1;
    let before = db.metrics().unwrap().query_wire_memory.used;
    for (builder, data, code) in [
        (request(), compressed, "3"),
        (request(), [valid.clone(), valid.clone()].concat(), "3"),
        (request(), vec![0; 1025], "8"),
        (request(), vec![0, 0, 0, 0, 1, 255], "3"),
        (
            request().version(axum::http::Version::HTTP_11),
            valid.clone(),
            "12",
        ),
        (
            request().header("grpc-encoding", "gzip"),
            valid.clone(),
            "12",
        ),
        (request().header("grpc-timeout", "0m"), valid.clone(), "4"),
        (request().header("grpc-timeout", "1s"), valid.clone(), "3"),
        (
            request().header(PROTOCOL_VERSION_HEADER, "999"),
            valid,
            "12",
        ),
        (
            request(),
            frame(&json!({"sql":"SELECT private_secret FROM missing"})),
            "3",
        ),
        (
            request(),
            frame(&json!({"sql":"SELECT 1","tenant":"tenant-b"})),
            "3",
        ),
        (
            request(),
            frame(&json!({"sql":"SELECT 1","max_rows":0})),
            "3",
        ),
        (
            request(),
            frame(
                &json!({"sql":"SELECT * FROM graph_edges","graph":{"documents":["private_secret"]}}),
            ),
            "7",
        ),
        (
            request(),
            frame(
                &json!({"sql":"SELECT * FROM retrieval_hits","retrieval":{"query":"private_secret","deadline_ms":30000}}),
            ),
            "7",
        ),
    ] {
        let resp = app
            .clone()
            .oneshot(builder.body(Body::from(data)).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()["grpc-status"], code);
        assert!(resp.headers().get("grpc-message").is_none());
        assert!(
            axum::body::to_bytes(resp.into_body(), 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
    struct Untrusted;
    impl futures_core::Stream for Untrusted {
        type Item = Result<bytes::Bytes, std::io::Error>;
        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            panic!("untrusted body polled")
        }
    }
    let mut unauth = request().body(Body::from_stream(Untrusted)).unwrap();
    unauth.headers_mut().remove("authorization");
    let resp = app.oneshot(unauth).await.unwrap();
    assert_eq!(resp.headers()["grpc-status"], "16");
    assert_eq!(db.metrics().unwrap().query_wire_memory.used, before);
}

#[tokio::test]
async fn sql_unary_interoperates_with_tonic_and_suppresses_error_details() {
    let (_dir, _db, app) = fixture();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    for sql in ["SELECT 17 AS n", "DROP TABLE private_secret"] {
        client.ready().await.unwrap();
        let mut req = tonic::Request::new(Envelope {
            json: serde_json::to_vec(&json!({"sql":sql,"deadline_ms":30000})).unwrap(),
        });
        req.metadata_mut()
            .insert("authorization", "Bearer query-key".parse().unwrap());
        req.set_timeout(Duration::from_secs(15));
        let out: Result<tonic::Response<Envelope>, tonic::Status> = client
            .unary(
                req,
                axum::http::uri::PathAndQuery::from_static(RPC),
                tonic_prost::ProstCodec::default(),
            )
            .await;
        if sql.starts_with("SELECT") {
            let result: Value = serde_json::from_slice(&out.unwrap().into_inner().json).unwrap();
            assert_eq!(result["rows"], json!([[17]]));
        } else {
            let err = out.unwrap_err();
            assert_eq!(err.code(), tonic::Code::InvalidArgument);
            assert!(!err.message().contains("private_secret"));
        }
    }
    server.abort();
    let _ = server.await;
}
