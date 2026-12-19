use super::*;
use crate::model::QueryAuditPublication;

fn signed_audit_fixture() -> (
    Fixture,
    ObjectPolicyPrincipal,
    HookRulePublishRequest,
    RuleStamp,
) {
    let key = Ed25519KeyPair::from_seed_unchecked(&[123; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let admin = ObjectPolicyPrincipal::authenticated(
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
    let (rule, stamp) = signed_rule(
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
        .publish_hook_rule(&admin, "query-audit-page-race-rule", &rule)
        .unwrap();
    let (revoke, _) = signed_rule(&key, 2, Some(stamp), Action::Revoke);
    (fixture, admin, revoke, stamp)
}

// A signed rule can be revoked between HTTP headers and the only page frame.
// Distinguish that transport failure from a 403 returned before headers.
async fn read_first_page(
    response: axum::response::Response,
) -> Option<(StatusCode, serde_json::Value)> {
    let status = response.status();
    let mut stream = response.into_body().into_data_stream();
    let first = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
        .await
        .unwrap();
    let next = std::future::poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
    assert!(next.is_none(), "unexpected second page frame");
    match first {
        Ok(bytes) => {
            assert!(bytes.len() <= 32 * 1024);
            Some((status, serde_json::from_slice(&bytes).unwrap()))
        }
        Err(error) => {
            assert_eq!(status, StatusCode::OK);
            let mut source: &(dyn std::error::Error + 'static) = &error;
            while let Some(inner) = source.source() {
                source = inner;
            }
            assert!(
                matches!(
                    source.downcast_ref::<crate::Error>(),
                    Some(crate::Error::Forbidden)
                ),
                "{error:?}"
            );
            None
        }
    }
}

fn first_page_request(execution: &str) -> serde_json::Value {
    serde_json::json!({"query":query(),"page_rows":1,"execution":execution})
}

#[tokio::test]
async fn revocation_between_headers_and_body_exposes_no_page_frame() {
    let (fixture, admin, revoke, _) = signed_audit_fixture();
    let response = post_query(
        &app(&fixture),
        "/v1/query/pages",
        first_page_request("auto"),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    fixture
        .db
        .publish_hook_rule(&admin, "query-audit-page-revoke-before-body", &revoke)
        .unwrap();
    assert!(read_first_page(response).await.is_none());
    let counters = fixture.db.metrics().unwrap();
    assert_eq!(counters.query_egress_handoffs_total, 0);
    assert_eq!(counters.query_egress_handoff_bytes_total, 0);
    assert_eq!(counters.query_egress_continuations_total, 0);
}

async fn assert_first_page_revoke_order(execution: &'static str) {
    let (fixture, admin, revoke, stamp) = signed_audit_fixture();
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 16,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let (entered, release) = fixture.db.arm_integration_storage_prepared_pause();
    let pending_app = app(&fixture);
    let query_started = std::time::Instant::now();
    let pending = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let response = post_query(
                    &pending_app,
                    "/v1/query/pages",
                    first_page_request(execution),
                )
                .await;
                read_first_page(response).await
            })
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    let revoker_db = std::sync::Arc::clone(&fixture.db);
    let (attempting, attempted) = std::sync::mpsc::sync_channel(0);
    let revoker = std::thread::spawn(move || {
        attempting.send(()).unwrap();
        revoker_db.publish_hook_rule(&admin, "query-audit-page-race-revoke", &revoke)
    });
    attempted.recv_timeout(Duration::from_secs(30)).unwrap();
    release.send(()).unwrap();
    let delivered = pending.join().unwrap();
    let query_elapsed = query_started.elapsed();
    let revoked = revoker.join().unwrap().unwrap();
    let history = fixture
        .db
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(history.entries.len(), 1, "{execution}");
    let audit = &history.entries[0];
    assert_eq!(audit.page.rule_stamp, stamp);
    assert_eq!(audit.page.page_ordinal, 0);
    assert_ne!(audit.page.publication, QueryAuditPublication::Atomic);
    assert!(audit.audit.commit_seq < revoked.commit_seq);
    match execution {
        "materialized" => assert_eq!(
            audit.page.publication,
            QueryAuditPublication::MaterializedPage
        ),
        "streaming" => assert_eq!(audit.page.publication, QueryAuditPublication::StreamingPage),
        _ => {}
    }
    if let Some((status, response)) = delivered {
        if status == StatusCode::OK {
            let rows = response["rows"].as_array().unwrap();
            assert_eq!(audit.page.row_count, u32::try_from(rows.len()).unwrap());
            assert_eq!(
                audit.page.snapshot_seq,
                response["snapshot_seq"].as_u64().unwrap()
            );
            assert_eq!(response["receipt"]["ordinal"], 0);
            let token = response["continuation"].as_str().unwrap();
            let (retry_status, retry) = execute(
                &app(&fixture),
                "/v1/query/pages",
                serde_json::json!({"continuation":token}),
            )
            .await;
            assert_ne!(retry_status, StatusCode::OK, "{execution}: {retry}");
            assert!(retry.get("rows").is_none());
            assert!(retry.get("continuation").is_none());
        } else {
            match status {
                StatusCode::FORBIDDEN => assert_eq!(response["code"], "FORBIDDEN"),
                StatusCode::REQUEST_TIMEOUT => {
                    assert_eq!(response["code"], "DEADLINE_EXCEEDED");
                    assert!(query_elapsed >= Duration::from_millis(1_000));
                }
                StatusCode::SERVICE_UNAVAILABLE => {
                    assert_eq!(response["code"], "OBJECT_POLICY_READ_BUSY");
                    assert_eq!(response["retryable"], true);
                }
                _ => panic!("unexpected {execution} status {status}: {response}"),
            }
            assert!(response.get("rows").is_none());
            assert!(response.get("continuation").is_none());
        }
    } else {
        let counters = fixture.db.metrics().unwrap();
        assert_eq!(counters.query_egress_handoffs_total, 0);
        assert_eq!(counters.query_egress_handoff_bytes_total, 0);
        assert_eq!(counters.query_egress_continuations_total, 0);
    }

    let (status, after_revocation) = execute(&app(&fixture), "/v1/query", query()).await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "{execution}: {after_revocation}"
    );
    assert!(after_revocation.get("rows").is_none());
    assert_eq!(read_resource(&app(&fixture)).await, StatusCode::OK);
    assert_eq!(
        fixture
            .db
            .query_audit_history("tenant-a", &history_request)
            .unwrap()
            .entries
            .len(),
        1
    );
}

#[tokio::test]
async fn materialized_first_page_serializes_signed_rule_revocation() {
    assert_first_page_revoke_order("materialized").await;
}

#[tokio::test]
async fn streaming_first_page_serializes_signed_rule_revocation() {
    assert_first_page_revoke_order("streaming").await;
}

#[tokio::test]
async fn auto_first_page_serializes_signed_rule_revocation() {
    assert_first_page_revoke_order("auto").await;
}
