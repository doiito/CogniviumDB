use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

fn hold_object_policy_state_write(
    database: Arc<Database>,
    duration: Duration,
) -> std::thread::JoinHandle<()> {
    let (acquired, wait) = std::sync::mpsc::sync_channel(0);
    let writer = std::thread::spawn(move || {
        database.test_hold_object_policy_state_write(acquired, duration);
    });
    wait.recv().unwrap();
    writer
}

async fn query_audit_history_eventually(
    database: &Database,
    request: &crate::model::QueryAuditHistoryRequest,
) -> crate::model::QueryAuditHistoryPage {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        match database.query_audit_history("tenant-a", request) {
            Ok(history) => return history,
            Err(crate::Error::Backpressure { code, .. })
                if code == "QUERY_AUDIT_READ_BUSY" && std::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(error) => panic!("audited gRPC page history failed: {error}"),
        }
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct GrpcPageRequest {
    #[prost(bytes = "vec", tag = "1")]
    query_json: Vec<u8>,
    #[prost(uint32, tag = "2")]
    page_rows: u32,
    #[prost(enumeration = "GrpcExecution", tag = "3")]
    execution: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
enum GrpcExecution {
    Unspecified = 0,
    Materialized = 1,
    Streaming = 2,
    Auto = 3,
}

#[derive(Clone, PartialEq, prost::Message)]
struct GrpcPage {
    #[prost(bytes = "vec", tag = "1")]
    page_json: Vec<u8>,
}

fn grpc_query_request(
    query: serde_json::Value,
    key: &str,
    execution: GrpcExecution,
) -> Request<Body> {
    use prost::Message;
    let message = GrpcPageRequest {
        query_json: serde_json::to_vec(&query).unwrap(),
        page_rows: 1,
        execution: execution as i32,
    }
    .encode_to_vec();
    let mut framed = vec![0];
    framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
    framed.extend_from_slice(&message);
    Request::builder()
        .method("POST")
        .version(axum::http::Version::HTTP_2)
        .uri("/cognivium.query.v1.QueryService/StreamPages")
        .header("content-type", "application/grpc+proto")
        .header("te", "trailers")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .header("authorization", format!("Bearer {key}"))
        .body(Body::from(framed))
        .unwrap()
}

#[tokio::test]
async fn governed_http_atomic_query_counts_handoff_after_body_poll() {
    let fixture = fixture();
    let before = fixture.db.metrics().unwrap();
    let response = app(&fixture)
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            paged_query().to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let encoded = fixture.db.metrics().unwrap();
    assert_eq!(
        encoded.query_wire_encoded_responses_total,
        before.query_wire_encoded_responses_total + 1
    );
    assert_eq!(
        encoded.query_egress_handoffs_total,
        before.query_egress_handoffs_total
    );
    let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_egress_handoffs_total,
        before.query_egress_handoffs_total + 1
    );
    assert_eq!(
        after.query_egress_handoff_bytes_total,
        before.query_egress_handoff_bytes_total + bytes.len() as u64
    );
    assert_eq!(
        after.query_egress_continuations_total,
        before.query_egress_continuations_total
    );
}

#[tokio::test]
async fn governed_http_query_page_counts_only_polled_egress() {
    let fixture = fixture();
    let app = app(&fixture);
    let request = |page_rows| {
        query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({
                "query": paged_query(),
                "page_rows": page_rows,
                "execution": "materialized"
            })
            .to_string(),
        )
    };

    let before = fixture.db.metrics().unwrap();
    let dropped = app.clone().oneshot(request(1)).await.unwrap();
    assert_eq!(dropped.status(), StatusCode::OK);
    let encoded = fixture.db.metrics().unwrap();
    assert_eq!(
        encoded.query_wire_encoded_responses_total,
        before.query_wire_encoded_responses_total + 1
    );
    assert_eq!(
        encoded.query_egress_handoffs_total,
        before.query_egress_handoffs_total
    );
    assert_eq!(
        encoded.query_page_issued_tokens_total,
        before.query_page_issued_tokens_total + 1
    );
    assert_eq!(
        encoded.query_egress_continuations_total,
        before.query_egress_continuations_total
    );
    drop(dropped);
    let dropped = fixture.db.metrics().unwrap();
    assert_eq!(dropped.query_page_active_sessions, 0);
    assert_eq!(dropped.query_page_active_tokens, 0);
    assert_eq!(
        dropped.query_egress_handoffs_total,
        before.query_egress_handoffs_total
    );
    assert_eq!(
        dropped.query_egress_continuations_total,
        before.query_egress_continuations_total
    );

    let response = app.oneshot(request(4)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_egress_handoffs_total,
        before.query_egress_handoffs_total + 1
    );
    assert_eq!(
        after.query_egress_handoff_bytes_total,
        before.query_egress_handoff_bytes_total + bytes.len() as u64
    );
    assert_eq!(
        after.query_egress_continuations_total,
        before.query_egress_continuations_total
    );
    assert_eq!(after.query_page_active_sessions, 0);
    drop(bytes);
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn governed_grpc_sql_rechecks_revocation_before_its_only_frame() {
    use http_body_util::BodyExt;
    use prost::Message;
    let fixture = fixture();
    let service = app(&fixture);
    let before = fixture.db.metrics().unwrap().query_wire_memory.used;
    let make = |sql: &str| {
        // The unary SQL envelope and page response both have bytes at tag 1.
        let message = GrpcPage {
            page_json: serde_json::json!({"sql":sql,"deadline_ms":30000})
                .to_string()
                .into_bytes(),
        }
        .encode_to_vec();
        let mut bytes = vec![0];
        bytes.extend_from_slice(&(message.len() as u32).to_be_bytes());
        bytes.extend(message);
        Request::builder()
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri("/cognivium.query.v1.SqlService/Execute")
            .header("authorization", "Bearer http-reader-key")
            .header(PURPOSE_HEADER, "research")
            .header(WORKSPACE_HEADER, "space-a")
            .header("content-type", "application/grpc+proto")
            .body(Body::from(bytes))
            .unwrap()
    };
    let denied = service
        .clone()
        .oneshot(make("EXPLAIN ANALYZE SELECT id FROM resources"))
        .await
        .unwrap();
    assert_eq!(denied.headers()["grpc-status"], "3");
    let response = service
        .oneshot(make("SELECT id FROM resources"))
        .await
        .unwrap();
    assert!(
        response.headers().get("grpc-status").is_none(),
        "{:?}",
        response.headers()
    );
    let mut body = response.into_body();
    assert!(fixture.db.metrics().unwrap().query_wire_memory.used > before);
    publish(&fixture, "deny", true);
    let status = body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_trailers()
        .unwrap();
    assert!(matches!(status["grpc-status"].to_str().unwrap(), "7" | "9"));
    assert!(body.frame().await.is_none());
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, before);
}

#[tokio::test]
async fn governed_grpc_streams_pages_with_a_final_status_trailer() {
    use http_body_util::BodyExt;
    use prost::Message;
    let fixture = fixture();
    let app = app(&fixture);
    for (execution, query) in [
        (GrpcExecution::Materialized, paged_query()),
        (GrpcExecution::Streaming, streaming_query()),
    ] {
        let before = fixture.db.metrics().unwrap();
        let response = app
            .clone()
            .oneshot(grpc_query_request(query, "http-reader-key", execution))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/grpc+proto");
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if fixture
                    .db
                    .metrics()
                    .unwrap()
                    .query_wire_encoded_responses_total
                    > before.query_wire_encoded_responses_total
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("gRPC producer did not encode its first page");
        assert_eq!(
            fixture.db.metrics().unwrap().query_egress_handoffs_total,
            before.query_egress_handoffs_total
        );
        assert_eq!(
            fixture
                .db
                .metrics()
                .unwrap()
                .query_egress_continuations_total,
            before.query_egress_continuations_total
        );
        let mut body = response.into_body();
        let mut rows = Vec::new();
        let mut pages = 0;
        let mut json_bytes = 0u64;
        let mut status = None;
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            match frame.into_data() {
                Ok(bytes) => {
                    assert_eq!(bytes[0], 0);
                    assert_eq!(
                        u32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize,
                        bytes.len() - 5
                    );
                    let page = GrpcPage::decode(&bytes[5..]).unwrap();
                    json_bytes += page.page_json.len() as u64;
                    let value: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
                    rows.extend(value["rows"].as_array().unwrap().iter().cloned());
                    pages += 1;
                }
                Err(frame) => {
                    let trailers = frame.into_trailers().unwrap();
                    status = Some(trailers["grpc-status"].clone());
                }
            }
        }
        assert_eq!(status.unwrap(), "0");
        assert_eq!(rows.len(), 4);
        assert!((4..=5).contains(&pages));
        let after = fixture.db.metrics().unwrap();
        assert_eq!(
            after.query_egress_handoffs_total - before.query_egress_handoffs_total,
            pages
        );
        assert_eq!(
            after.query_egress_handoff_bytes_total - before.query_egress_handoff_bytes_total,
            json_bytes
        );
        assert_eq!(
            after.query_egress_continuations_total - before.query_egress_continuations_total,
            pages - 1
        );
        assert!(
            after.query_wire_encoded_responses_total - before.query_wire_encoded_responses_total
                >= pages
        );
    }
}

#[tokio::test]
async fn governed_grpc_recovers_transient_authority_contention_without_losing_pages() {
    use http_body_util::BodyExt;
    use prost::Message;

    let fixture = fixture();
    let app = app(&fixture);
    let writer = hold_object_policy_state_write(fixture.db.clone(), Duration::from_millis(20));
    let response = app
        .clone()
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    let first_frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
    writer.join().unwrap();
    let first = GrpcPage::decode(&first_frame[5..]).unwrap();
    drop(first_frame);
    let first: serde_json::Value = serde_json::from_slice(&first.page_json).unwrap();
    assert_eq!(first["rows"].as_array().unwrap().len(), 1);

    let writer = hold_object_policy_state_write(fixture.db.clone(), Duration::from_millis(20));
    let second_frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
    writer.join().unwrap();
    let second = GrpcPage::decode(&second_frame[5..]).unwrap();
    drop(second_frame);
    let second: serde_json::Value = serde_json::from_slice(&second.page_json).unwrap();
    assert_eq!(second["rows"].as_array().unwrap().len(), 1);

    let mut pages = 2;
    let mut rows = 2;
    let status = loop {
        let frame = body.frame().await.unwrap().unwrap();
        match frame.into_data() {
            Ok(bytes) => {
                let page = GrpcPage::decode(&bytes[5..]).unwrap();
                let page: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
                rows += page["rows"].as_array().unwrap().len();
                pages += 1;
            }
            Err(frame) => break frame.into_trailers().unwrap()["grpc-status"].clone(),
        }
    };
    assert_eq!(status, "0");
    assert_eq!(rows, 4);
    assert!((4..=5).contains(&pages));
    assert!(body.frame().await.is_none());
    drop(body);
    let cleanup = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let metrics = fixture.db.metrics().unwrap();
            if metrics.query_page_active_sessions == 0
                && metrics.query_page_active_tokens == 0
                && metrics.query_result_memory.used == 0
                && metrics.query_wire_memory.used == 0
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    if cleanup.is_err() {
        let metrics = fixture.db.metrics().unwrap();
        panic!(
            "gRPC contention cleanup timed out: sessions={}, tokens={}, result={}, wire={}",
            metrics.query_page_active_sessions,
            metrics.query_page_active_tokens,
            metrics.query_result_memory.used,
            metrics.query_wire_memory.used
        );
    }
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_grpc_audits_each_page_before_its_data_frame() {
    use cognivium_hook_ir::{Action, TrustedKey, TrustedKeys};
    use http_body_util::BodyExt;
    use prost::Message;
    use ring::signature::{Ed25519KeyPair, KeyPair};

    let key = Ed25519KeyPair::from_seed_unchecked(&[118; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let admin = crate::engine::ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let (rule, stamp) = super::query_hook::signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "grpc-page-audit", &rule)
        .unwrap();
    let app = app(&fixture);
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 32,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    for (execution, publication) in [
        (
            GrpcExecution::Materialized,
            crate::model::QueryAuditPublication::MaterializedPage,
        ),
        (
            GrpcExecution::Streaming,
            crate::model::QueryAuditPublication::StreamingPage,
        ),
        (
            GrpcExecution::Auto,
            crate::model::QueryAuditPublication::StreamingPage,
        ),
    ] {
        let before = query_audit_history_eventually(&fixture.db, &history_request)
            .await
            .entries
            .len();
        let response = app
            .clone()
            .oneshot(grpc_query_request(
                serde_json::json!({
                    "cypher":"MATCH (r:Resource) RETURN r.id LIMIT 5",
                    "max_rows":5,
                    "max_scan_rows":8
                }),
                "http-reader-key",
                execution,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut pages = 0;
        let mut rows = 0;
        let mut execution_id = None;
        let mut final_status = None;
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            match frame.into_data() {
                Ok(bytes) => {
                    assert_eq!(bytes[0], 0);
                    let wire_page = GrpcPage::decode(&bytes[5..]).unwrap();
                    let page: serde_json::Value =
                        serde_json::from_slice(&wire_page.page_json).unwrap();
                    let page_rows = page["rows"].as_array().unwrap().len();
                    let history =
                        query_audit_history_eventually(&fixture.db, &history_request).await;
                    assert!(history.entries.len() > before + pages);
                    let audit = &history.entries[before + pages].page;
                    assert_eq!(audit.publication, publication);
                    assert_eq!(audit.rule_stamp, stamp);
                    assert_eq!(audit.page_ordinal, pages as u32);
                    assert_eq!(audit.row_count, page_rows as u32);
                    if let Some(first) = execution_id.as_ref() {
                        assert_eq!(&audit.execution_id, first);
                    } else {
                        execution_id = Some(audit.execution_id.clone());
                    }
                    pages += 1;
                    rows += page_rows;
                }
                Err(frame) => {
                    final_status = Some(frame.into_trailers().unwrap()["grpc-status"].clone());
                }
            }
        }
        assert_eq!(final_status.unwrap(), "0");
        assert_eq!(rows, 4);
        assert!((4..=5).contains(&pages));
        assert_eq!(
            query_audit_history_eventually(&fixture.db, &history_request)
                .await
                .entries
                .len(),
            before + pages
        );
    }
}

#[tokio::test]
async fn governed_grpc_rejects_before_polling_untrusted_body() {
    use http_body_util::BodyExt;
    struct PanicStream;
    impl Stream for PanicStream {
        type Item = Result<bytes::Bytes, std::io::Error>;
        fn poll_next(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            panic!("unauthorized gRPC body was polled");
        }
    }
    let fixture = fixture();
    for (key, status) in [("invalid-key", "16"), ("http-query-only-key", "7")] {
        let request = Request::builder()
            .method("POST")
            .version(axum::http::Version::HTTP_2)
            .uri("/cognivium.query.v1.QueryService/StreamPages")
            .header("content-type", "application/grpc+proto")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::from_stream(PanicStream))
            .unwrap();
        let response = app(&fixture).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["grpc-status"], status);
        assert!(response.into_body().frame().await.is_none());
    }
    assert!(fixture.identity.mark_unavailable());
    let request = Request::builder()
        .method("POST")
        .version(axum::http::Version::HTTP_2)
        .uri("/cognivium.query.v1.QueryService/StreamPages")
        .header("content-type", "application/grpc+proto")
        .header("authorization", "Bearer http-reader-key")
        .body(Body::from_stream(PanicStream))
        .unwrap();
    let response = app(&fixture).oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["grpc-status"], "14");
    assert!(response.into_body().frame().await.is_none());
}

#[tokio::test]
async fn governed_grpc_rechecks_original_identity_before_later_frames() {
    use http_body_util::BodyExt;
    let fixture = fixture();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().unwrap().is_data());
    assert!(fixture.identity.mark_unavailable());
    let next = body.frame().await.unwrap().unwrap();
    assert_eq!(next.into_trailers().unwrap()["grpc-status"], "7");
    assert!(body.frame().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), async {
        while {
            let metrics = fixture.db.metrics().unwrap();
            metrics.query_page_active_sessions != 0
                || metrics.query_result_memory.used != 0
                || metrics.query_wire_memory.used != 0
        } {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_tokens, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_grpc_stops_inflight_pages_when_security_readiness_is_revoked() {
    use http_body_util::BodyExt;
    let fixture = fixture();
    let readiness = Arc::new(AtomicBool::new(true));
    let app = router_with_runtime_security(
        fixture.db.clone(),
        fixture.identity.clone(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(fixture.control.clone()),
            readiness: Some(readiness.clone()),
            ..Default::default()
        },
    );
    let response = app
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().unwrap().is_data());
    readiness.store(false, Ordering::Release);
    let next = body.frame().await.unwrap().unwrap();
    assert_eq!(next.into_trailers().unwrap()["grpc-status"], "14");
    assert!(body.frame().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), async {
        while {
            let metrics = fixture.db.metrics().unwrap();
            metrics.query_page_active_sessions != 0
                || metrics.query_result_memory.used != 0
                || metrics.query_wire_memory.used != 0
        } {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 0);
}

#[tokio::test]
async fn governed_grpc_rechecks_policy_before_later_frames() {
    use http_body_util::BodyExt;
    use prost::Message;
    let fixture = fixture();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().unwrap().is_data());
    publish(&fixture, "deny", true);
    let next = body.frame().await.unwrap().unwrap();
    let trailers = next.into_trailers().unwrap();
    match trailers["grpc-status"].to_str().unwrap() {
        "9" => assert!(trailers.get("grpc-message").is_none()),
        "8" => assert_eq!(trailers["grpc-message"], "OBJECT_POLICY_READ_BUSY"),
        status => panic!("policy revocation returned unexpected gRPC status {status}"),
    }
    assert!(body.frame().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.db.metrics().unwrap().query_page_active_sessions != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    let next = body.frame().await.unwrap().unwrap();
    let bytes = next
        .into_data()
        .expect("current deny policy emits an empty page");
    let page = GrpcPage::decode(&bytes[5..]).unwrap();
    let value: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
    assert_eq!(value["rows"], serde_json::json!([]));
    let next = body.frame().await.unwrap().unwrap();
    assert_eq!(next.into_trailers().unwrap()["grpc-status"], "0");
    assert!(body.frame().await.is_none());
}

#[tokio::test]
async fn governed_grpc_cancel_releases_continuation_session() {
    use http_body_util::BodyExt;
    let fixture = fixture();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    let mut body = response.into_body();
    assert!(body.frame().await.unwrap().unwrap().is_data());
    drop(body);
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.db.metrics().unwrap().query_page_active_sessions != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn governed_grpc_rejects_invalid_execution_as_grpc_status() {
    let fixture = fixture();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Unspecified,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["grpc-status"], "3");
}

#[tokio::test]
async fn governed_grpc_rejects_malformed_frame_and_protocol_version() {
    let fixture = fixture();
    let app = app(&fixture);
    let malformed = Request::builder()
        .method("POST")
        .version(axum::http::Version::HTTP_2)
        .uri("/cognivium.query.v1.QueryService/StreamPages")
        .header("content-type", "application/grpc+proto")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .header("authorization", "Bearer http-reader-key")
        .body(Body::from(vec![0, 0, 0, 0, 10, 1]))
        .unwrap();
    let response = app.clone().oneshot(malformed).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "3");
    let mut wrong_version = grpc_query_request(
        paged_query(),
        "http-reader-key",
        GrpcExecution::Materialized,
    );
    wrong_version
        .headers_mut()
        .insert(PROTOCOL_VERSION_HEADER, "2".parse().unwrap());
    let response = app.oneshot(wrong_version).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "12");
}

#[tokio::test]
async fn governed_grpc_honors_client_deadline() {
    use http_body_util::BodyExt;
    let fixture = fixture();
    let mut request = grpc_query_request(
        paged_query(),
        "http-reader-key",
        GrpcExecution::Materialized,
    );
    request
        .headers_mut()
        .insert("grpc-timeout", "1n".parse().unwrap());
    let response = app(&fixture).oneshot(request).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "4");
    assert!(response.into_body().frame().await.is_none());
}

#[tokio::test]
async fn governed_grpc_deadline_bounds_stalled_upload() {
    struct PendingStream(bool);
    impl Stream for PendingStream {
        type Item = Result<bytes::Bytes, std::io::Error>;
        fn poll_next(
            mut self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            if self.0 {
                std::task::Poll::Pending
            } else {
                self.0 = true;
                std::task::Poll::Ready(Some(Ok(bytes::Bytes::from_static(&[0, 0]))))
            }
        }
    }
    let fixture = fixture();
    let request = Request::builder()
        .method("POST")
        .version(axum::http::Version::HTTP_2)
        .uri("/cognivium.query.v1.QueryService/StreamPages")
        .header("content-type", "application/grpc+proto")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .header("authorization", "Bearer http-reader-key")
        .header("grpc-timeout", "20m")
        .body(Body::from_stream(PendingStream(false)))
        .unwrap();
    let response = tokio::time::timeout(Duration::from_secs(2), app(&fixture).oneshot(request))
        .await
        .expect("stalled request body exceeded its deadline")
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["grpc-status"], "4");
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_grpc_interoperates_with_tonic_over_real_http2() {
    let fixture = fixture();
    let before = fixture.db.metrics().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = app(&fixture);
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let mut request = tonic::Request::new(GrpcPageRequest {
        query_json: serde_json::to_vec(&paged_query()).unwrap(),
        page_rows: 1,
        execution: GrpcExecution::Materialized as i32,
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer http-reader-key".parse().unwrap());
    request
        .metadata_mut()
        .insert(PURPOSE_HEADER, "research".parse().unwrap());
    request
        .metadata_mut()
        .insert(WORKSPACE_HEADER, "space-a".parse().unwrap());
    let response: tonic::Response<tonic::Streaming<GrpcPage>> = client
        .server_streaming(
            request,
            http::uri::PathAndQuery::from_static("/cognivium.query.v1.QueryService/StreamPages"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap();
    let mut stream = response.into_inner();
    let mut rows = Vec::new();
    let mut pages = 0u64;
    let mut json_bytes = 0u64;
    while let Some(page) = stream.message().await.unwrap() {
        pages += 1;
        json_bytes += page.page_json.len() as u64;
        let page: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
        rows.extend(page["rows"].as_array().unwrap().iter().cloned());
    }
    assert_eq!(rows.len(), 4);
    let after = fixture.db.metrics().unwrap();
    assert_eq!(
        after.query_egress_handoffs_total - before.query_egress_handoffs_total,
        pages
    );
    assert_eq!(
        after.query_egress_handoff_bytes_total - before.query_egress_handoff_bytes_total,
        json_bytes
    );
    assert_eq!(
        after.query_egress_continuations_total - before.query_egress_continuations_total,
        pages - 1
    );
    server.abort();
}

#[tokio::test]
async fn governed_grpc_audited_streaming_interoperates_with_tonic_over_real_http2() {
    use cognivium_hook_ir::{Action, TrustedKey, TrustedKeys};
    use ring::signature::{Ed25519KeyPair, KeyPair};

    let key = Ed25519KeyPair::from_seed_unchecked(&[119; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let admin = crate::engine::ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [37; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let (rule, stamp) = super::query_hook::signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "grpc-http2-page-audit", &rule)
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = app(&fixture);
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let channel = tonic::transport::Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    let mut request = tonic::Request::new(GrpcPageRequest {
        query_json: serde_json::to_vec(&serde_json::json!({
            "cypher":"MATCH (r:Resource) RETURN r.id LIMIT 5",
            "max_rows":5,
            "max_scan_rows":8
        }))
        .unwrap(),
        page_rows: 1,
        execution: GrpcExecution::Streaming as i32,
    });
    request
        .metadata_mut()
        .insert("authorization", "Bearer http-reader-key".parse().unwrap());
    request
        .metadata_mut()
        .insert(PURPOSE_HEADER, "research".parse().unwrap());
    request
        .metadata_mut()
        .insert(WORKSPACE_HEADER, "space-a".parse().unwrap());
    let response: tonic::Response<tonic::Streaming<GrpcPage>> = client
        .server_streaming(
            request,
            http::uri::PathAndQuery::from_static("/cognivium.query.v1.QueryService/StreamPages"),
            tonic_prost::ProstCodec::default(),
        )
        .await
        .unwrap();
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 16,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let mut stream = response.into_inner();
    let mut pages = 0;
    let mut rows = 0;
    let mut execution_id = None;
    while let Some(wire_page) = stream.message().await.unwrap() {
        let page: serde_json::Value = serde_json::from_slice(&wire_page.page_json).unwrap();
        let page_rows = page["rows"].as_array().unwrap().len();
        let history = query_audit_history_eventually(&fixture.db, &history_request).await;
        let audit = &history.entries[pages].page;
        assert_eq!(
            audit.publication,
            crate::model::QueryAuditPublication::StreamingPage
        );
        assert_eq!(audit.rule_stamp, stamp);
        assert_eq!(audit.page_ordinal, pages as u32);
        assert_eq!(audit.row_count, page_rows as u32);
        if let Some(first) = execution_id.as_ref() {
            assert_eq!(&audit.execution_id, first);
        } else {
            execution_id = Some(audit.execution_id.clone());
        }
        pages += 1;
        rows += page_rows;
    }
    let history = query_audit_history_eventually(&fixture.db, &history_request).await;
    assert_eq!(history.entries.len(), pages);
    assert_eq!(rows, 4);
    assert!((4..=5).contains(&pages));
    server.abort();
}

fn query_request(path: &str, key: Option<&str>, body: impl Into<Body>) -> Request<Body> {
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a");
    if let Some(key) = key {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    request.body(body.into()).unwrap()
}

fn valid_query() -> String {
    serde_json::json!({
        "cypher":"MATCH (r:Resource) WHERE r.id = 'resource' RETURN r.id LIMIT 1"
    })
    .to_string()
}

fn paged_query() -> serde_json::Value {
    serde_json::json!({
        "cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4"
    })
}

fn streaming_query() -> serde_json::Value {
    serde_json::json!({"cypher":"MATCH (r:Resource) RETURN r.id LIMIT 5","max_scan_rows":4})
}

fn claim_page_fixture() -> (Fixture, String) {
    let mut allowed_id = None;
    let fixture = fixture_with_pre_anchor(|db| {
        for value in ["alpha", "beta"] {
            let observation: crate::model::ObservationInput =
                serde_json::from_value(serde_json::json!({
                    "subject":"entity:claim-page","predicate":"state",
                    "object":{"type":"string","value":value},
                    "valid_from":0,"confidence":0.99,"text":value,
                    "embedding":[1.0,0.0],
                    "attributes":{"risk":value},
                    "evidence":{"artifact_uri":format!("urn:claim-page:{value}"),
                        "content_hash":format!("sha256:{value}"),"locator":"line:1","trust":0.99}
                }))
                .unwrap();
            let written = db
                .ingest("tenant-a", &format!("http-claim-page-{value}"), observation)
                .unwrap();
            if value != "alpha" {
                continue;
            }
            let id = written.claim_ids[0].clone();
            let admin = ObjectLabelPrincipal::bootstrap(
                "tenant-a",
                "admin",
                7,
                [37; 32],
                ObjectLabelRequestScope {
                    context: ObjectPolicyRequestScope {
                        agent: None,
                        purpose: None,
                        workspace: None,
                    },
                    constraints: ObjectLabelConstraints::default(),
                    expires_at: Deadline::after(Duration::from_secs(30)),
                },
            )
            .unwrap();
            db.update_object_labels(
                &admin,
                "http-claim-page-label",
                &ObjectLabelUpdateRequest {
                    target: ObjectLabelTarget {
                        kind: ObjectKind::Claim,
                        id: id.clone(),
                    },
                    expected_object_version: written.commit_seq,
                    expected_object_commit: written.commit_seq,
                    expected_revision: None,
                    metadata: ObjectLabelMetadata {
                        workspace: Some("space-a".into()),
                        owner: Some("reader".into()),
                        classification: Some("private".into()),
                        source: Some("fixture".into()),
                        labels: BTreeMap::new(),
                        denied: false,
                    },
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
            allowed_id = Some(id);
        }
    });
    (fixture, allowed_id.unwrap())
}

fn publish_claim_id_only_policy(fixture: &Fixture) {
    let path = fixture.root.path().join("claim-id-policy.json");
    private(
        &path,
        serde_json::json!({
            "format":"cognivium.object-policy.v1",
            "tenant":"tenant-a",
            "generation":2,
            "rules":[
                {"id":"manage","effect":"allow","actions":["security.policy.manage","security.labels.manage","security.labels.read"],"selector":{"subjects":["admin"]},"fields":{"all":true,"names":[]}},
                {"id":"claim-id","effect":"allow","actions":["resource.read"],"selector":{"subjects":["reader"],"purposes":["research"],"workspaces":["space-a"],"kinds":["claim"]},"fields":{"all":false,"names":["id"]}}
            ]
        })
        .to_string(),
    );
    fixture
        .control
        .publish_policy_file(
            &fixture.db,
            "tenant-a",
            &path,
            ObjectPolicyFilePublishOptions {
                expected_generation: Some(1),
                idempotency_key: "claim-id-policy",
                bootstrap: false,
            },
            &mut fixture.control.operation_budget(),
        )
        .unwrap();
    fixture
        .control
        .refresh(&fixture.db, &AtomicBool::new(false))
        .unwrap();
}

#[tokio::test]
async fn governed_http_claim_streaming_filters_unlabeled_before_authority_reads() {
    let (fixture, allowed_id) = claim_page_fixture();
    let app = app(&fixture);
    let query = serde_json::json!({
        "cypher":"MATCH (c:Claim) RETURN c.id LIMIT 2",
        "valid_time":1,"max_scan_rows":8
    });
    let atomic = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            query.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(atomic.status(), StatusCode::OK);
    let atomic: serde_json::Value =
        serde_json::from_slice(&to_bytes(atomic.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert_eq!(atomic["rows"], serde_json::json!([{"id":allowed_id}]));

    for execution in ["materialized", "streaming"] {
        let mut request = serde_json::json!({
            "query":query,"page_rows":1,"execution":execution
        });
        let mut rows = Vec::new();
        let mut pages = 0;
        let mut final_reads = 0;
        loop {
            let response = app
                .clone()
                .oneshot(query_request(
                    "/v1/query/pages",
                    Some("http-reader-key"),
                    request.to_string(),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let page: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                    .unwrap();
            assert_eq!(page["snapshot_seq"], atomic["snapshot_seq"]);
            if execution == "streaming" {
                assert_eq!(
                    page["receipt"]["ordered_identity_candidates"]
                        .as_u64()
                        .unwrap_or(0),
                    0
                );
                final_reads = page["receipt"]["authority_point_reads"].as_u64().unwrap();
                assert_eq!(page["receipt"]["source_scanned_rows"], final_reads);
            }
            rows.extend(page["rows"].as_array().unwrap().iter().cloned());
            pages += 1;
            assert!(pages <= 3);
            let Some(token) = page["continuation"].as_str() else {
                assert_eq!(page["complete"], true);
                break;
            };
            request = serde_json::json!({"continuation":token});
        }
        assert_eq!(rows, *atomic["rows"].as_array().unwrap());
        if execution == "streaming" {
            assert_eq!(final_reads, 1);
        }
    }
}

#[tokio::test]
async fn governed_http_claim_confidence_uses_numeric_filter_and_projection() {
    let (fixture, allowed_id) = claim_page_fixture();
    let app = app(&fixture);
    let cypher = "MATCH (c:Claim) WHERE c.confidence >= $minimum RETURN c.id, c.confidence LIMIT 2";
    for (minimum, expected_rows) in [(0.8, 1), (1.0, 0)] {
        let query = serde_json::json!({
            "cypher":cypher,"parameters":{"minimum":minimum},
            "valid_time":1,"max_scan_rows":8
        });
        let atomic = app
            .clone()
            .oneshot(query_request(
                "/v1/query",
                Some("http-reader-key"),
                query.to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(atomic.status(), StatusCode::OK);
        let atomic: serde_json::Value =
            serde_json::from_slice(&to_bytes(atomic.into_body(), 32 * 1024).await.unwrap())
                .unwrap();
        let expected = atomic["rows"].as_array().unwrap();
        assert_eq!(expected.len(), expected_rows);
        if expected_rows == 1 {
            assert_eq!(expected[0]["id"], allowed_id);
            assert!(expected[0]["confidence"].as_f64().unwrap() > 0.98);
        }
        for execution in ["materialized", "streaming"] {
            let mut request = serde_json::json!({
                "query":query,"page_rows":1,"execution":execution
            });
            let mut rows = Vec::new();
            for _ in 0..3 {
                let response = app
                    .clone()
                    .oneshot(query_request(
                        "/v1/query/pages",
                        Some("http-reader-key"),
                        request.to_string(),
                    ))
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let page: serde_json::Value = serde_json::from_slice(
                    &to_bytes(response.into_body(), 32 * 1024).await.unwrap(),
                )
                .unwrap();
                rows.extend(page["rows"].as_array().unwrap().iter().cloned());
                let Some(token) = page["continuation"].as_str() else {
                    assert_eq!(page["complete"], true);
                    break;
                };
                request = serde_json::json!({"continuation":token});
            }
            assert_eq!(&rows, expected, "{execution} minimum={minimum}");
        }
    }
    let invalid = serde_json::json!({
        "cypher":cypher,"parameters":{"minimum":"0.8"},"valid_time":1
    });
    let denied = app
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            invalid.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn governed_http_complete_claim_schema_is_typed_and_field_authorized() {
    let (fixture, allowed_id) = claim_page_fixture();
    let app = app(&fixture);
    let cypher = "MATCH (c:Claim) RETURN c.id, c.tenant_id, c.subject, c.predicate, c.object, c.status, c.valid_from, c.valid_to, c.system_from, c.system_to, c.evidence_ids, c.confidence, c.text, c.embedding, c.observation_id, c.attributes, c.superseded_by, c.attr.risk LIMIT 2";
    let query = serde_json::json!({
        "cypher":cypher,"valid_time":1,"max_scan_rows":8
    });
    let atomic = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            query.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(atomic.status(), StatusCode::OK);
    let atomic: serde_json::Value =
        serde_json::from_slice(&to_bytes(atomic.into_body(), 64 * 1024).await.unwrap()).unwrap();
    let expected = atomic["rows"].as_array().unwrap();
    assert_eq!(expected.len(), 1);
    let row = expected[0].as_object().unwrap();
    assert_eq!(row.len(), 18);
    assert_eq!(row["id"], allowed_id);
    assert_eq!(row["tenant_id"], "tenant-a");
    assert_eq!(row["text"], "alpha");
    assert_eq!(row["embedding"], serde_json::json!([1.0, 0.0]));
    assert_eq!(row["attributes"], serde_json::json!({"risk":"alpha"}));
    assert_eq!(row["attr.risk"], "alpha");
    assert_eq!(row["evidence_ids"].as_array().unwrap().len(), 1);
    assert!(row["valid_to"].is_null());
    assert!(row["system_to"].is_null());
    assert!(row["superseded_by"].is_null());

    for execution in ["materialized", "streaming"] {
        let mut request = serde_json::json!({
            "query":query,"page_rows":1,"execution":execution
        });
        let mut rows = Vec::new();
        for ordinal in 0..4 {
            let response = app
                .clone()
                .oneshot(query_request(
                    "/v1/query/pages",
                    Some("http-reader-key"),
                    request.to_string(),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let page: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap())
                    .unwrap();
            rows.extend(page["rows"].as_array().unwrap().iter().cloned());
            let Some(token) = page["continuation"].as_str() else {
                assert_eq!(page["complete"], true);
                break;
            };
            assert!(
                ordinal < 3,
                "{execution} did not complete within four pages"
            );
            request = serde_json::json!({"continuation":token});
        }
        assert_eq!(rows, *atomic["rows"].as_array().unwrap(), "{execution}");
    }

    let invalid = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            serde_json::json!({
                "cypher":"MATCH (c:Claim) WHERE c.embedding > $value RETURN c.id LIMIT 2",
                "parameters":{"value":[0.5]},"valid_time":1
            })
            .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

    publish_claim_id_only_policy(&fixture);
    let allowed = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            serde_json::json!({
                "cypher":"MATCH (c:Claim) RETURN c.id LIMIT 2",
                "valid_time":1,"max_scan_rows":8
            })
            .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(allowed.status(), StatusCode::OK);
    let allowed: serde_json::Value =
        serde_json::from_slice(&to_bytes(allowed.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert_eq!(allowed["rows"], serde_json::json!([{"id":allowed_id}]));

    let denied_query = serde_json::json!({
        "cypher":"MATCH (c:Claim) RETURN c.embedding LIMIT 2",
        "valid_time":1,"max_scan_rows":8
    });
    let denied = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            denied_query.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::OK);
    let denied: serde_json::Value =
        serde_json::from_slice(&to_bytes(denied.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert!(denied["rows"].as_array().unwrap().is_empty());

    for execution in ["materialized", "streaming"] {
        let response = app
            .clone()
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                serde_json::json!({
                    "query":denied_query,"page_rows":1,"execution":execution
                })
                .to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                .unwrap();
        assert!(page["rows"].as_array().unwrap().is_empty());
        if execution == "streaming" {
            assert_eq!(
                page["receipt"]["authority_point_reads"]
                    .as_u64()
                    .unwrap_or(0),
                0
            );
        }
    }
}

#[tokio::test]
async fn governed_grpc_complete_claim_schema_is_typed_and_field_authorized() {
    use http_body_util::BodyExt;
    use prost::Message;

    let (fixture, allowed_id) = claim_page_fixture();
    let app = app(&fixture);
    let full_query = serde_json::json!({
        "cypher":"MATCH (c:Claim) RETURN c.id, c.tenant_id, c.subject, c.predicate, c.object, c.status, c.valid_from, c.valid_to, c.system_from, c.system_to, c.evidence_ids, c.confidence, c.text, c.embedding, c.observation_id, c.attributes, c.superseded_by, c.attr.risk LIMIT 2",
        "valid_time":1,"max_scan_rows":8
    });
    for execution in [GrpcExecution::Materialized, GrpcExecution::Streaming] {
        let response = app
            .clone()
            .oneshot(grpc_query_request(
                full_query.clone(),
                "http-reader-key",
                execution,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut rows = Vec::new();
        let mut status = None;
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            match frame.into_data() {
                Ok(bytes) => {
                    let page = GrpcPage::decode(&bytes[5..]).unwrap();
                    let page: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
                    rows.extend(page["rows"].as_array().unwrap().iter().cloned());
                }
                Err(frame) => {
                    status = Some(frame.into_trailers().unwrap()["grpc-status"].clone());
                }
            }
        }
        assert_eq!(status.unwrap(), "0");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], allowed_id);
        assert_eq!(rows[0]["embedding"], serde_json::json!([1.0, 0.0]));
        assert_eq!(rows[0]["attr.risk"], "alpha");
        assert!(rows[0]["valid_to"].is_null());
    }

    publish_claim_id_only_policy(&fixture);
    let denied_query = serde_json::json!({
        "cypher":"MATCH (c:Claim) RETURN c.embedding LIMIT 2",
        "valid_time":1,"max_scan_rows":8
    });
    for execution in [GrpcExecution::Materialized, GrpcExecution::Streaming] {
        let response = app
            .clone()
            .oneshot(grpc_query_request(
                denied_query.clone(),
                "http-reader-key",
                execution,
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut rows = Vec::new();
        let mut status = None;
        while let Some(frame) = body.frame().await {
            let frame = frame.unwrap();
            match frame.into_data() {
                Ok(bytes) => {
                    let page = GrpcPage::decode(&bytes[5..]).unwrap();
                    let page: serde_json::Value = serde_json::from_slice(&page.page_json).unwrap();
                    rows.extend(page["rows"].as_array().unwrap().iter().cloned());
                }
                Err(frame) => {
                    status = Some(frame.into_trailers().unwrap()["grpc-status"].clone());
                }
            }
        }
        assert_eq!(status.unwrap(), "0");
        assert!(rows.is_empty());
    }
}

#[tokio::test]
async fn governed_streaming_pages_filter_denied_candidates_before_authority_reads() {
    let fixture = fixture();
    let app = app(&fixture);
    let materialized = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":streaming_query(),"page_rows":4,"execution":"materialized"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(materialized.status(), StatusCode::OK);
    let materialized: serde_json::Value =
        serde_json::from_slice(&to_bytes(materialized.into_body(), 32 * 1024).await.unwrap())
            .unwrap();
    let mut rows = Vec::new();
    let mut next =
        Some(serde_json::json!({"query":streaming_query(),"page_rows":1,"execution":"streaming"}));
    let mut ordinal = 0;
    let mut final_authority_reads = 0;
    while let Some(request) = next {
        let response = app
            .clone()
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                request.to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(page["receipt"]["execution"], "streaming");
        assert_eq!(page["receipt"]["ordinal"], ordinal);
        assert_eq!(
            page["receipt"]["ordered_identity_candidates"]
                .as_u64()
                .unwrap_or(0),
            0
        );
        assert_eq!(page["snapshot_seq"], materialized["snapshot_seq"]);
        final_authority_reads = page["receipt"]["authority_point_reads"].as_u64().unwrap();
        rows.extend(page["rows"].as_array().unwrap().iter().cloned());
        next = page["continuation"]
            .as_str()
            .map(|token| serde_json::json!({"continuation":token}));
        ordinal += 1;
        assert!(ordinal <= 5);
    }
    let mut expected = materialized["rows"].as_array().unwrap().clone();
    expected.sort_by_key(|row| row["id"].as_str().unwrap().to_owned());
    rows.sort_by_key(|row| row["id"].as_str().unwrap().to_owned());
    assert_eq!(rows, expected);
    assert!(rows.iter().all(|row| row["id"] != "unlabeled"));
    assert_eq!(final_authority_reads, 4);
}

#[tokio::test]
async fn governed_streaming_session_fences_other_credentials_and_policy_changes() {
    let fixture = fixture();
    let app = app(&fixture);
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":streaming_query(),"page_rows":1,"execution":"streaming"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 32 * 1024).await.unwrap()).unwrap();
    let token = first["continuation"].as_str().unwrap();
    let wrong = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key-2"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::CONFLICT);
    let second = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let second: serde_json::Value =
        serde_json::from_slice(&to_bytes(second.into_body(), 32 * 1024).await.unwrap()).unwrap();
    let replay = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let replay: serde_json::Value =
        serde_json::from_slice(&to_bytes(replay.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert_eq!(replay["rows"], second["rows"]);
    assert_eq!(replay["continuation"], second["continuation"]);
    publish(&fixture, "deny", true);
    let revoked = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":second["continuation"]}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(revoked.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn governed_streaming_skip_counts_only_authorized_rows() {
    let fixture = fixture();
    let app = app(&fixture);
    let query = serde_json::json!({
        "cypher":"MATCH (r:Resource) RETURN r.id SKIP 1 LIMIT 3"
    });
    let mut outputs = Vec::new();
    for execution in ["materialized", "streaming"] {
        let mut request = serde_json::json!({
            "query":query,"page_rows":1,"execution":execution
        });
        let mut rows = Vec::new();
        loop {
            let response = app
                .clone()
                .oneshot(query_request(
                    "/v1/query/pages",
                    Some("http-reader-key"),
                    request.to_string(),
                ))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let page: serde_json::Value =
                serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                    .unwrap();
            rows.extend(page["rows"].as_array().unwrap().iter().cloned());
            let Some(token) = page["continuation"].as_str() else {
                break;
            };
            request = serde_json::json!({"continuation":token});
        }
        outputs.push(rows);
    }
    assert_eq!(outputs[1], outputs[0]);
    assert_eq!(outputs[1].len(), 3);
    assert!(outputs[1].iter().all(|row| row["id"] != "unlabeled"));
}

#[tokio::test]
async fn governed_streaming_cancelled_successor_can_be_retried() {
    let fixture = fixture();
    let app = app(&fixture);
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":streaming_query(),"page_rows":1,"execution":"streaming"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 32 * 1024).await.unwrap()).unwrap();
    let token = first["continuation"].as_str().unwrap();
    let second = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 2);
    drop(second);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 1);
    let retry = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    let retry: serde_json::Value =
        serde_json::from_slice(&to_bytes(retry.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert_eq!(retry["receipt"]["ordinal"], 1);
    assert!(retry["continuation"].as_str().is_some());
}

#[tokio::test]
async fn governed_streaming_rejects_continuation_after_new_security_write() {
    let fixture = fixture();
    super::creation::activate_creation_policy(&fixture);
    let app = app(&fixture);
    let query = serde_json::json!({
        "cypher":"MATCH (r:Resource) RETURN r.id LIMIT 6",
        "max_scan_rows":8
    });
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":query,"page_rows":1,"execution":"streaming"}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 32 * 1024).await.unwrap()).unwrap();
    let id = "zz-added-after-query";
    let writer = ApiKeys::parse(
        "resource-writer=tenant-a|subject=creator|allow=resource.write|workspaces=space-a|purposes=research|policy_generation=7",
    )
    .unwrap();
    let write_app = router_with_runtime_security(
        fixture.db.clone(),
        writer.authorizer(),
        2 * 1024 * 1024,
        RouterRuntimeSecurity {
            object_security: Some(fixture.control.clone()),
            ..Default::default()
        },
    );
    let write = Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer resource-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", "later-resource")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "id":id,"payload":{"kind":"resource","iri":"urn:later","scope":"test"}
            })
            .to_string(),
        ))
        .unwrap();
    assert_eq!(
        write_app.oneshot(write).await.unwrap().status(),
        StatusCode::CREATED
    );

    let response = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":first["continuation"]}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let error: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap()).unwrap();
    assert_eq!(error["code"], "OBJECT_SECURITY_GENERATION_CHANGED");
}

#[tokio::test]
async fn governed_streaming_page_rechecks_policy_before_frame_and_rolls_back() {
    let fixture = fixture();
    let response = app(&fixture)
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":streaming_query(),"page_rows":1,"execution":"streaming"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    publish(&fixture, "deny", true);
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_streaming_continuation_uses_new_page_deadline_with_original_witness() {
    let fixture = fixture();
    let app = app(&fixture);
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":streaming_query(),"page_rows":1,"execution":"streaming"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 32 * 1024).await.unwrap()).unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let next = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":first["continuation"]}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(next.status(), StatusCode::OK);
}

#[tokio::test]
async fn governed_streaming_scan_budget_is_cumulative_across_pages() {
    let fixture = fixture();
    let app = app(&fixture);
    let mut request = serde_json::json!({
        "query":{"cypher":"MATCH (r:Resource) RETURN r.id LIMIT 5","max_scan_rows":3},
        "page_rows":1,"execution":"streaming"
    });
    for _ in 0..3 {
        let response = app
            .clone()
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                request.to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                .unwrap();
        request = serde_json::json!({"continuation":page["continuation"]});
    }
    let exhausted = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            request.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(exhausted.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn governed_auto_pages_report_actual_streaming_or_materialized_execution() {
    let fixture = fixture();
    let app = app(&fixture);
    for (query, expected) in [
        (streaming_query(), "streaming"),
        (paged_query(), "materialized"),
    ] {
        let response = app
            .clone()
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                serde_json::json!({"query":query,"page_rows":1,"execution":"auto"}).to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let page: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 32 * 1024).await.unwrap())
                .unwrap();
        assert_eq!(
            page["receipt"]["execution"]
                .as_str()
                .unwrap_or("materialized"),
            expected
        );
    }
}

#[tokio::test]
async fn governed_pages_keep_snapshot_and_reject_other_credential_without_consuming_token() {
    let fixture = fixture();
    let app = app(&fixture);
    let query = paged_query();
    let atomic = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            query.to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(atomic.status(), StatusCode::OK);
    let expected: serde_json::Value =
        serde_json::from_slice(&to_bytes(atomic.into_body(), 32 * 1024).await.unwrap()).unwrap();
    let before_pages = fixture.db.metrics().unwrap();
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":query,"page_rows":1}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(first.headers()[CACHE_CONTROL], "no-store");
    let length: usize = first.headers()[CONTENT_LENGTH]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    let first_body = to_bytes(first.into_body(), 32 * 1024).await.unwrap();
    assert_eq!(length, first_body.len());
    let first: serde_json::Value = serde_json::from_slice(&first_body).unwrap();
    assert_eq!(first["rows"], serde_json::json!([expected["rows"][0]]));
    let mut token = first["continuation"].as_str().unwrap().to_owned();
    let legacy_request: QueryPageRequest =
        serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    assert!(fixture.db.query_page("tenant-a", &legacy_request).is_err());
    let wrong = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key-2"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::CONFLICT);
    let mut rows = first["rows"].as_array().unwrap().clone();
    for ordinal in 1..4 {
        let page = app
            .clone()
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                serde_json::json!({"continuation":token}).to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(page.status(), StatusCode::OK);
        let page: serde_json::Value =
            serde_json::from_slice(&to_bytes(page.into_body(), 32 * 1024).await.unwrap()).unwrap();
        assert_eq!(page["receipt"]["ordinal"], ordinal);
        assert_eq!(page["snapshot_seq"], first["snapshot_seq"]);
        rows.extend(page["rows"].as_array().unwrap().iter().cloned());
        if ordinal < 3 {
            token = page["continuation"].as_str().unwrap().to_owned();
        } else {
            assert_eq!(page["complete"], true);
            assert!(page["continuation"].is_null());
        }
    }
    assert_eq!(rows, *expected["rows"].as_array().unwrap());
    let after_pages = fixture.db.metrics().unwrap();
    assert_eq!(
        after_pages.query_egress_handoffs_total - before_pages.query_egress_handoffs_total,
        4
    );
    assert_eq!(
        after_pages.query_egress_continuations_total
            - before_pages.query_egress_continuations_total,
        3
    );
}

#[tokio::test]
async fn governed_page_continuation_survives_initial_execution_deadline() {
    let fixture = fixture();
    let app = app(&fixture);
    let first = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":paged_query(),"page_rows":1}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first: serde_json::Value =
        serde_json::from_slice(&to_bytes(first.into_body(), 32 * 1024).await.unwrap()).unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let second = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":first["continuation"]}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::OK);
}

#[tokio::test]
async fn governed_page_rejects_legacy_token_and_unavailable_streaming() {
    let fixture = fixture();
    let app = app(&fixture);
    let legacy_request: QueryPageRequest = serde_json::from_value(serde_json::json!({
        "query":paged_query(), "page_rows":1
    }))
    .unwrap();
    let legacy = fixture.db.query_page("tenant-a", &legacy_request).unwrap();
    let token = legacy.continuation.unwrap();
    let response = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"continuation":token}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":paged_query(),"page_rows":1,"execution":"streaming"})
                .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn governed_page_policy_change_before_frame_revokes_page_and_session() {
    let fixture = fixture();
    let app = app(&fixture);
    let response = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            serde_json::json!({"query":paged_query(),"page_rows":1}).to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    publish(&fixture, "deny", true);
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_page_cancel_and_identity_revocation_rollback_unpublished_tokens() {
    let fixture = fixture();
    let app = app(&fixture);
    let body = serde_json::json!({"query":paged_query(),"page_rows":1}).to_string();
    let response = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            body.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 1);
    drop(response);
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_sessions, 0);

    let response = app
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            body,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(fixture.identity.mark_unavailable());
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_page_active_tokens, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_page_wire_capacity_failure_releases_new_session() {
    let fixture = fixture_with_config(|config| config.resources.query_wire_memory_hard_bytes = 1);
    for (query, execution) in [
        (paged_query(), "materialized"),
        (streaming_query(), "streaming"),
    ] {
        let response = app(&fixture)
            .oneshot(query_request(
                "/v1/query/pages",
                Some("http-reader-key"),
                serde_json::json!({"query":query,"page_rows":1,"execution":execution}).to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let metrics = fixture.db.metrics().unwrap();
        assert_eq!(metrics.query_page_active_sessions, 0);
        assert_eq!(metrics.query_page_active_tokens, 0);
        assert_eq!(metrics.query_result_memory.used, 0);
        assert_eq!(metrics.query_wire_memory.used, 0);
    }
}

#[tokio::test]
async fn governed_grpc_resource_backpressure_reports_only_stable_wire_code() {
    use http_body_util::BodyExt;
    let fixture = fixture_with_config(|config| config.resources.query_wire_memory_hard_bytes = 1);
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("grpc-message").is_none());
    let mut body = response.into_body();
    let frame = body.frame().await.unwrap().unwrap();
    let trailers = frame
        .into_trailers()
        .expect("capacity rejection has no data page");
    assert_eq!(trailers["grpc-status"], "8");
    assert_eq!(trailers["grpc-message"], "QUERY_WIRE_MEMORY");
    assert!(body.frame().await.is_none());
    tokio::time::timeout(Duration::from_secs(2), async {
        while {
            let metrics = fixture.db.metrics().unwrap();
            metrics.query_page_active_sessions != 0
                || metrics.query_result_memory.used != 0
                || metrics.query_wire_memory.used != 0
        } {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.db.metrics().unwrap().query_page_active_tokens, 0);
}

#[tokio::test]
async fn governed_grpc_admission_backpressure_reports_stable_budget_code() {
    use http_body_util::BodyExt;
    let fixture =
        fixture_with_config(|config| config.resources.query_result_memory_hard_bytes = 64 * 1024);
    let held = fixture.db.retain_query_identity().unwrap();
    let response = app(&fixture)
        .oneshot(grpc_query_request(
            paged_query(),
            "http-reader-key",
            GrpcExecution::Materialized,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["grpc-status"], "8");
    assert_eq!(response.headers()["grpc-message"], "SECURITY_QUERY_BUDGET");
    assert!(response.into_body().frame().await.is_none());
    drop(held);
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_page_active_sessions, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
    assert_eq!(metrics.query_wire_memory.used, 0);
}

#[tokio::test]
async fn governed_atomic_query_publishes_only_with_both_capabilities_and_live_witness() {
    let fixture = fixture();
    let app = app(&fixture);
    let before = fixture.db.metrics().unwrap();
    let authorization_before = fixture.identity.metrics();

    let query_only = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-query-only-key"),
            valid_query(),
        ))
        .await
        .unwrap();
    assert_eq!(
        query_only.status(),
        StatusCode::FORBIDDEN,
        "{}",
        String::from_utf8_lossy(&to_bytes(query_only.into_body(), 4096).await.unwrap())
    );
    let authorization_after = fixture.identity.metrics();
    assert_eq!(
        authorization_after.attempts,
        authorization_before.attempts + 1
    );
    assert_eq!(
        authorization_after.authorized,
        authorization_before.authorized
    );
    assert_eq!(
        authorization_after.constraint_denied,
        authorization_before.constraint_denied + 1
    );

    let response = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            valid_query(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let body = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["rows"], serde_json::json!([{"id":"resource"}]));
    drop(body);
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, 0);

    let cancelled = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            valid_query(),
        ))
        .await
        .unwrap();
    assert_eq!(cancelled.status(), StatusCode::OK);
    assert!(fixture.db.metrics().unwrap().query_wire_memory.used > 0);
    drop(cancelled);
    assert_eq!(fixture.db.metrics().unwrap().query_wire_memory.used, 0);

    let response = app
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            valid_query(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(fixture.db.metrics().unwrap().query_wire_memory.used > 0);
    assert!(fixture.identity.mark_unavailable());
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    let after = fixture.db.metrics().unwrap();
    assert_eq!(after.query_wire_memory.used, before.query_wire_memory.used);
    assert_eq!(
        after.query_result_memory.used,
        before.query_result_memory.used
    );
    assert_eq!(after.commit_seq, before.commit_seq);
}

#[tokio::test]
async fn governed_query_page_and_atomic_auth_precede_body() {
    let fixture = fixture();
    let app = app(&fixture);
    let before = fixture.db.metrics().unwrap();
    let authorization_before = fixture.identity.metrics();
    let oversized = serde_json::json!({"cypher":"x".repeat(2 * 1024 * 1024 + 1)}).to_string();

    let page = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-reader-key"),
            oversized.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(page.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let query_only = app
        .clone()
        .oneshot(query_request(
            "/v1/query/pages",
            Some("http-query-only-key"),
            oversized.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(query_only.status(), StatusCode::FORBIDDEN);

    let atomic = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            oversized.clone(),
        ))
        .await
        .unwrap();
    assert_eq!(
        atomic.status(),
        StatusCode::PAYLOAD_TOO_LARGE,
        "{}",
        String::from_utf8_lossy(&to_bytes(atomic.into_body(), 4096).await.unwrap())
    );

    let malformed = app
        .clone()
        .oneshot(query_request("/v1/query", Some("http-reader-key"), "{"))
        .await
        .unwrap();
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);

    let unauthorized = app
        .clone()
        .oneshot(query_request("/v1/query", None, oversized.clone()))
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let authorization_after = fixture.identity.metrics();
    assert_eq!(
        authorization_after.attempts,
        authorization_before.attempts + 5
    );
    assert_eq!(
        authorization_after.authenticated,
        authorization_before.authenticated + 4
    );
    assert_eq!(
        authorization_after.authorized,
        authorization_before.authorized + 3
    );
    assert_eq!(
        authorization_after.unauthorized,
        authorization_before.unauthorized + 1
    );
    assert_eq!(
        authorization_after.forbidden,
        authorization_before.forbidden + 1
    );
    assert_eq!(
        authorization_after.constraint_denied,
        authorization_before.constraint_denied + 1
    );

    assert!(fixture.identity.mark_unavailable());
    let unavailable = app
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            oversized,
        ))
        .await
        .unwrap();
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    let authorization_unavailable = fixture.identity.metrics();
    assert_eq!(
        authorization_unavailable.attempts,
        authorization_after.attempts + 1
    );
    assert_eq!(
        authorization_unavailable.unavailable,
        authorization_after.unavailable + 1
    );
    assert_eq!(
        authorization_unavailable.constraint_denied,
        authorization_after.constraint_denied
    );

    let after = fixture.db.metrics().unwrap();
    assert_eq!(after.commit_seq, before.commit_seq);
    assert_eq!(
        after.query_result_memory.used,
        before.query_result_memory.used
    );
    assert_eq!(
        after.query_page_active_sessions,
        before.query_page_active_sessions
    );
    assert_eq!(
        after.query_page_active_tokens,
        before.query_page_active_tokens
    );
}

#[tokio::test]
async fn governed_query_rechecks_policy_before_first_frame_and_rejects_unbound_history() {
    let fixture = fixture();
    let app = app(&fixture);
    let historical = app
        .clone()
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            serde_json::json!({
                "cypher":"MATCH (r:Resource) AS OF SYSTEM TIME 1 RETURN r.id LIMIT 1"
            })
            .to_string(),
        ))
        .await
        .unwrap();
    assert_eq!(historical.status(), StatusCode::BAD_REQUEST);

    let response = app
        .oneshot(query_request(
            "/v1/query",
            Some("http-reader-key"),
            valid_query(),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    publish(&fixture, "deny", true);
    assert!(to_bytes(response.into_body(), 32 * 1024).await.is_err());
    let metrics = fixture.db.metrics().unwrap();
    assert_eq!(metrics.query_wire_memory.used, 0);
    assert_eq!(metrics.query_result_memory.used, 0);
}
