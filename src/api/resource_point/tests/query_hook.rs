use super::*;
use crate::{
    DatabaseAccessMode, ManagedReplicaInstallRequest, ManagedReplicaSeedRequest,
    QueryIdentityAuthority, QueryIdentityGrant, ReplicationExportRequest,
    ReplicationSourceEnableRequest, SecurityQueryOptions,
    engine::{ObjectPolicyPrincipal, ReplicationExportEncoding},
    model::{HookRuleChange, HookRulePublishRequest},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::LocalPackageStore;
use cognivium_resource_governor::DeviceIoGovernor;
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};
use tower::ServiceExt;

mod revocation_pages;

fn native_query_context(fixture: &Fixture) -> crate::SecurityQueryContext {
    let issuer = QueryIdentityAuthority::trusted_host();
    let principal = issuer
        .issue(
            "tenant-a",
            "reader",
            7,
            [61; 32],
            QueryIdentityGrant {
                capabilities: std::collections::BTreeSet::from(["resource.read".into()]),
                agent: None,
                purpose: Some("research".into()),
                workspace: Some("space-a".into()),
                sources: None,
                classifications: None,
                targets: None,
                expires_at: Deadline::after(Duration::from_secs(30)),
            },
        )
        .unwrap();
    fixture
        .db
        .security_query_context_with_control(
            principal,
            fixture.control.clone(),
            SecurityQueryOptions::bounded(Deadline::after(Duration::from_secs(30))),
        )
        .unwrap()
}

fn pending_query(fixture: &Fixture) -> crate::AuthorizedQueryResponse {
    let mut context = native_query_context(fixture);
    fixture
        .db
        .query_with_security_context(&mut context, &serde_json::from_value(query()).unwrap())
        .unwrap()
}

pub(super) fn signed_rule(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let clauses = if matches!(action, Action::Revoke) {
        Vec::new()
    } else {
        vec![Clause {
            field: Field::Subject,
            equals: "reader".into(),
        }]
    };
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::Query,
        expires_at_unix_ms: u64::try_from(crate::engine::now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses,
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                key_id: "query-key".into(),
                stage: Stage::Query,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

async fn post_query(
    app: &axum::Router,
    path: &str,
    body: serde_json::Value,
) -> axum::response::Response {
    let request = Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", "Bearer http-reader-key")
        .header("content-type", "application/json")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(body.to_string()))
        .unwrap();
    app.clone().oneshot(request).await.unwrap()
}

async fn execute(
    app: &axum::Router,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = post_query(app, path, body).await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

async fn read_resource(app: &axum::Router) -> StatusCode {
    let request = Request::builder()
        .method("GET")
        .uri("/v1/resources/resource")
        .header("authorization", "Bearer http-reader-key")
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::empty())
        .unwrap();
    app.clone().oneshot(request).await.unwrap().status()
}

fn query() -> serde_json::Value {
    serde_json::json!({
        "cypher":"MATCH (r:Resource) RETURN r.id LIMIT 5",
        "max_rows":5,
        "max_scan_rows":8
    })
}

#[tokio::test]
async fn signed_query_hook_tightens_http_rows_and_fences_page_tokens() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[103; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
    let app = app(&f);
    let (status, baseline) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(read_resource(&app).await, StatusCode::OK);
    assert!(baseline["rows"].as_array().unwrap().len() >= 2);
    let (status, old_page) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":query(), "page_rows":1, "execution":"materialized"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let old_token = old_page["continuation"].as_str().unwrap();
    let pending = pending_query(&f);
    assert!(pending.value(&f.db).is_ok());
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
    let (first, stamp1) = signed_rule(&key, 1, None, Action::TightenQueryRows { maximum: 2 });
    f.db.publish_hook_rule(&admin, "query-hook-1", &first)
        .unwrap();
    assert_eq!(read_resource(&app).await, StatusCode::OK);
    assert!(matches!(pending.value(&f.db), Err(crate::Error::Forbidden)));
    let (status, capped) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(capped["rows"].as_array().unwrap().len(), 2);
    assert_ne!(
        capped["plan"]["plan_digest"],
        baseline["plan"]["plan_digest"]
    );
    let (status, _) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"continuation":old_token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    for execution in ["materialized", "streaming"] {
        let (status, first_page) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({
                "query":query(), "page_rows":1, "execution":execution
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{execution}");
        assert_eq!(first_page["rows"].as_array().unwrap().len(), 1);
        let token = first_page["continuation"].as_str().unwrap();
        let (status, next) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(next["rows"].as_array().unwrap().len(), 1);
        assert!(next["continuation"].is_null());
    }
    let (status, first_page) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":query(), "page_rows":1, "execution":"streaming"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let active_token = first_page["continuation"].as_str().unwrap();
    let (second, stamp2) = signed_rule(
        &key,
        2,
        Some(stamp1),
        Action::TightenQueryRows { maximum: 2 },
    );
    f.db.publish_hook_rule(&admin, "query-hook-2", &second)
        .unwrap();
    let (status, same_cap) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(same_cap["rows"].as_array().unwrap().len(), 2);
    assert_ne!(
        same_cap["plan"]["plan_digest"],
        capped["plan"]["plan_digest"]
    );
    let (status, _) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"continuation":active_token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, before_rewrite) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":query(), "page_rows":1, "execution":"streaming"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let before_rewrite_token = before_rewrite["continuation"].as_str().unwrap();
    let (rewrite, stamp3) = signed_rule(
        &key,
        3,
        Some(stamp2),
        Action::ConstrainQuery {
            maximum: 5,
            primary_id_prefix: "res".into(),
        },
    );
    f.db.publish_hook_rule(&admin, "query-hook-rewrite", &rewrite)
        .unwrap();
    let (status, rewritten) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rewritten["rows"], serde_json::json!([{"id":"resource"}]));
    assert_ne!(
        rewritten["plan"]["plan_digest"],
        same_cap["plan"]["plan_digest"]
    );
    let (status, _) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"continuation":before_rewrite_token}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    for execution in ["materialized", "streaming"] {
        let (status, mut page) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({
                "query":query(), "page_rows":1, "execution":execution
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{execution}");
        let mut rows = page["rows"].as_array().unwrap().clone();
        for _ in 0..8 {
            let Some(token) = page["continuation"].as_str() else {
                break;
            };
            let (status, next) = execute(
                &app,
                "/v1/query/pages",
                serde_json::json!({"continuation":token}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{execution}");
            rows.extend(next["rows"].as_array().unwrap().iter().cloned());
            page = next;
        }
        assert!(page["continuation"].is_null(), "{execution}");
        assert_eq!(rows, *rewritten["rows"].as_array().unwrap(), "{execution}");
    }
    let (audit_required, stamp4) = signed_rule(
        &key,
        4,
        Some(stamp3),
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: Some("res".into()),
        },
    );
    f.db.publish_hook_rule(&admin, "query-hook-audit-required", &audit_required)
        .unwrap();
    let audit_count = f.db.audit("tenant-a", 0, 10_000).unwrap().len();
    let (status, audited) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(audited["rows"], rewritten["rows"]);
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 10,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(history.entries.len(), 1);
    assert_eq!(history.entries[0].audit.action, "query_page_prepared");
    assert_eq!(history.entries[0].audit.object_ids, Vec::<String>::new());
    assert_eq!(history.entries[0].page.rule_stamp, stamp4);
    assert_eq!(history.entries[0].page.row_count, 1);
    assert_eq!(
        history.entries[0].page.snapshot_seq,
        audited["snapshot_seq"].as_u64().unwrap()
    );
    let (status, empty) = execute(
        &app,
        "/v1/query",
        serde_json::json!({
            "cypher":"MATCH (r:Resource) WHERE r.id = 'absent' RETURN r.id LIMIT 5",
            "max_rows":5,
            "max_scan_rows":8
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty["rows"], serde_json::json!([]));
    let (status, count) = execute(
        &app,
        "/v1/query",
        serde_json::json!({
            "cypher":"MATCH (r:Resource) RETURN COUNT(*) LIMIT 1",
            "max_rows":1,
            "max_scan_rows":8
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(count["rows"].as_array().unwrap().len(), 1);
    let recorded =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(recorded.entries.len(), 3);
    assert_eq!(recorded.entries[1].page.row_count, 0);
    assert_eq!(recorded.entries[2].page.row_count, 1);
    let (status, materialized) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":query(), "page_rows":1, "execution":"materialized"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(materialized["rows"], audited["rows"]);
    assert!(materialized["continuation"].is_null());
    let paged_history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(paged_history.entries.len(), 4);
    assert_eq!(
        paged_history.entries[3].page.publication,
        crate::model::QueryAuditPublication::MaterializedPage
    );
    assert_ne!(
        paged_history.entries[3].page.request_digest,
        history.entries[0].page.request_digest
    );
    for execution in ["streaming", "auto"] {
        let (status, mut page) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({
                "query":query(), "page_rows":1, "execution":execution
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{execution}: {page}");
        let mut rows = page["rows"].as_array().unwrap().clone();
        for _ in 0..8 {
            let Some(token) = page["continuation"].as_str() else {
                break;
            };
            let (status, next) = execute(
                &app,
                "/v1/query/pages",
                serde_json::json!({"continuation":token}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{execution}: {next}");
            let (retry_status, retry) = execute(
                &app,
                "/v1/query/pages",
                serde_json::json!({"continuation":token}),
            )
            .await;
            assert_eq!(retry_status, StatusCode::OK);
            assert_eq!(retry["rows"], next["rows"]);
            assert_eq!(retry["continuation"], next["continuation"]);
            rows.extend(next["rows"].as_array().unwrap().iter().cloned());
            page = next;
        }
        assert_eq!(rows, *audited["rows"].as_array().unwrap());
        assert!(page["continuation"].is_null());
    }
    let all_modes =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(all_modes.entries.len(), 8);
    for entry in &all_modes.entries[4..] {
        assert_eq!(
            entry.page.publication,
            crate::model::QueryAuditPublication::StreamingPage
        );
    }
    let (status, fallback) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":{
                "cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 5",
                "max_rows":5,
                "max_scan_rows":8
            },
            "page_rows":1,
            "execution":"auto"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fallback}");
    assert_eq!(fallback["rows"], audited["rows"]);
    let all_modes =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(all_modes.entries.len(), 9);
    assert_eq!(
        all_modes.entries[8].page.publication,
        crate::model::QueryAuditPublication::MaterializedPage
    );
    assert_eq!(
        f.db.audit("tenant-a", 0, 10_000).unwrap().len(),
        audit_count
    );
    assert_eq!(read_resource(&app).await, StatusCode::OK);
    let backup = f.root.path().join("query-hook-backup");
    f.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots.clone();
    let recovered = Database::open(backup_config).unwrap();
    recovered.verify().unwrap();
    let recovered_history = recovered
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(recovered_history.entries.len(), 9);
    assert_eq!(
        recovered_history.entries[0].page.result_digest,
        history.entries[0].page.result_digest
    );
    drop(recovered);
    let mut replica_config = fixture_database_config(&backup);
    replica_config.hook_trust_roots = roots;
    replica_config.access_mode = crate::DatabaseAccessMode::ReadOnlyReplica;
    let replica = Database::open(replica_config).unwrap();
    let authority =
        crate::engine::ObjectSecurityAnchorAuthority::trusted_host("http-resource-a").unwrap();
    let source = replica
        .open_object_security_anchor_source(
            &f.root.path().join("source"),
            &authority,
            Duration::from_secs(30),
            &mut f.control.operation_budget(),
        )
        .unwrap();
    source
        .refresh_tenant("tenant-a", &mut f.control.operation_budget())
        .unwrap();
    let principal = QueryIdentityAuthority::trusted_host()
        .issue(
            "tenant-a",
            "reader",
            7,
            [61; 32],
            QueryIdentityGrant {
                capabilities: std::collections::BTreeSet::from(["resource.read".into()]),
                agent: None,
                purpose: Some("research".into()),
                workspace: Some("space-a".into()),
                sources: None,
                classifications: None,
                targets: None,
                expires_at: Deadline::after(Duration::from_secs(30)),
            },
        )
        .unwrap();
    let mut replica_context = replica
        .security_query_context(
            principal,
            authority,
            source,
            SecurityQueryOptions::bounded(Deadline::after(Duration::from_secs(30))),
        )
        .unwrap();
    let replica_head = replica.metrics().unwrap().commit_seq;
    let rejection = replica.query_with_security_context(
        &mut replica_context,
        &serde_json::from_value(query()).unwrap(),
    );
    assert!(matches!(
        rejection,
        Err(crate::Error::CodedConflict { code, .. }) if code == "READ_ONLY_REPLICA"
    ));
    assert_eq!(replica.metrics().unwrap().commit_seq, replica_head);
    drop(replica);
    let (revoke, stamp5) = signed_rule(&key, 5, Some(stamp4), Action::Revoke);
    f.db.publish_hook_rule(&admin, "query-hook-revoke", &revoke)
        .unwrap();
    let (status, rejection) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{rejection}");
    assert_eq!(read_resource(&app).await, StatusCode::OK);
    f.db.verify().unwrap();
    #[cfg(feature = "fault-injection")]
    {
        use cognivium_wal::{FaultAction, FaultPoint};
        let (audit_again, _) = signed_rule(
            &key,
            6,
            Some(stamp5),
            Action::AuditQuery {
                maximum: 5,
                primary_id_prefix: Some("res".into()),
            },
        );
        f.db.publish_hook_rule(&admin, "query-hook-audit-fault", &audit_again)
            .unwrap();
        let head = f.db.metrics().unwrap().commit_seq;
        let faults = f.db.wal_faults().unwrap();
        faults
            .arm(FaultPoint::HeaderPartial, 1, FaultAction::Error)
            .unwrap();
        let (status, rejected) = execute(&app, "/v1/query", query()).await;
        assert_ne!(status, StatusCode::OK, "{rejected}");
        assert!(rejected.get("rows").is_none());
        assert!(faults.was_triggered());
        assert_eq!(f.db.metrics().unwrap().commit_seq, head);
        assert!(!f.db.is_ready());
    }
    #[cfg(not(feature = "fault-injection"))]
    let _ = stamp5;
}

#[tokio::test]
async fn audited_http_query_and_pages_recheck_identity_after_storage_prepare() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[113; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: Some("res".into()),
        },
    );
    f.db.publish_hook_rule(&admin, "query-hook-audit-race", &rule)
        .unwrap();
    let original_head = f.db.metrics().unwrap().commit_seq;
    for execution in [None, Some("materialized"), Some("streaming"), Some("auto")] {
        let (path, request) = match execution {
            Some(execution) => (
                "/v1/query/pages",
                serde_json::json!({
                    "query":query(), "page_rows":1, "execution":execution
                }),
            ),
            None => ("/v1/query", query()),
        };
        let (entered, release) = f.db.arm_integration_storage_prepared_pause();
        let pending_app = app(&f);
        let pending = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(execute(&pending_app, path, request))
        });
        entered.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(f.identity.mark_unavailable());
        assert!(f.identity.recover_same_snapshot());
        release.send(()).unwrap();
        let (status, rejection) = pending.join().unwrap();
        assert_ne!(status, StatusCode::OK, "{execution:?}: {rejection}");
        assert!(rejection.get("rows").is_none(), "{execution:?}");
        assert!(rejection.get("continuation").is_none(), "{execution:?}");
        assert_eq!(f.db.metrics().unwrap().commit_seq, original_head);
        assert!(f.db.is_ready());
        let history =
            f.db.query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    through_seq: None,
                    after_seq: 0,
                    max_rows: 10,
                    max_materialized_bytes: 64 * 1024,
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        assert!(history.entries.is_empty(), "{execution:?}");
    }
}

#[tokio::test]
async fn audited_http_query_serializes_concurrent_signed_rule_revocation() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[122; 32]).unwrap();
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
        .publish_hook_rule(&admin, "query-audit-concurrent-rule", &rule)
        .unwrap();
    let (revoke, _) = signed_rule(&key, 2, Some(stamp), Action::Revoke);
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
    let pending_query = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(execute(&pending_app, "/v1/query", query()))
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    let revoker_db = Arc::clone(&fixture.db);
    let (attempting, attempted) = std::sync::mpsc::sync_channel(0);
    let revoker = std::thread::spawn(move || {
        attempting.send(()).unwrap();
        revoker_db.publish_hook_rule(&admin, "query-audit-concurrent-revoke", &revoke)
    });
    attempted.recv_timeout(Duration::from_secs(30)).unwrap();
    release.send(()).unwrap();
    let (status, response) = pending_query.join().unwrap();
    let query_elapsed = query_started.elapsed();
    let revoked = revoker.join().unwrap().unwrap();
    let history = fixture
        .db
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(history.entries.len(), 1);
    assert_eq!(history.entries[0].page.rule_stamp, stamp);
    assert!(history.entries[0].audit.commit_seq < revoked.commit_seq);
    if status == StatusCode::OK {
        assert!(!response["rows"].as_array().unwrap().is_empty());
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
            _ => panic!("unexpected query status {status}: {response}"),
        }
        assert!(response.get("rows").is_none(), "{status}: {response}");
        assert!(response.get("continuation").is_none());
    }

    let (status, after_revocation) = execute(&app(&fixture), "/v1/query", query()).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{after_revocation}");
    assert!(after_revocation.get("rows").is_none());
    assert!(after_revocation.get("continuation").is_none());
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

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn audited_http_query_fences_post_wal_storage_recovery_and_reopens_receipt() {
    use cognivium_storage_local::{FaultAction, FaultPoint};

    let key = Ed25519KeyPair::from_seed_unchecked(&[114; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| {
        config.hook_trust_roots = configured_roots;
        config.storage.freeze_rows = 1;
    });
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: Some("res".into()),
        },
    );
    f.db.publish_hook_rule(&admin, "query-hook-audit-storage", &rule)
        .unwrap();
    let original_head = f.db.metrics().unwrap().commit_seq;
    let faults = f.db.publication_faults();
    faults
        .arm(FaultPoint::BeforeReplace, 1, FaultAction::Error)
        .unwrap();
    let app = app(&f);
    let (status, rejection) = execute(&app, "/v1/query", query()).await;
    assert_ne!(status, StatusCode::OK, "{rejection}");
    assert!(rejection.get("rows").is_none());
    assert!(faults.was_triggered());
    assert_eq!(f.db.metrics().unwrap().commit_seq, original_head + 1);
    assert!(!f.db.is_ready());
    drop(app);
    let Fixture {
        root,
        db,
        control,
        identity,
    } = f;
    drop(control);
    drop(identity);
    drop(db);
    let mut config = fixture_database_config(&root.path().join("db"));
    config.hook_trust_roots = roots;
    config.storage.freeze_rows = 1;
    let recovered = Database::open(config).unwrap();
    recovered.verify().unwrap();
    let history = recovered
        .query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                through_seq: None,
                after_seq: 0,
                max_rows: 10,
                max_materialized_bytes: 64 * 1024,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert_eq!(history.entries.len(), 1);
    assert_eq!(history.entries[0].audit.action, "query_page_prepared");
    assert_eq!(history.entries[0].page.row_count, 1);
    assert_eq!(history.entries[0].page.snapshot_seq, original_head);
}

#[tokio::test]
async fn audited_materialized_pages_commit_once_per_token_and_recover() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[115; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
    let app = app(&f);
    let (status, baseline) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK, "{baseline}");
    assert!(baseline["rows"].as_array().unwrap().len() >= 2);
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
    f.db.publish_hook_rule(&admin, "query-hook-audit-pages", &rule)
        .unwrap();
    let resident_audits = f.db.audit("tenant-a", 0, 10_000).unwrap().len();
    let (status, mut page) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":1, "execution":"materialized"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let snapshot = page["snapshot_seq"].as_u64().unwrap();
    let mut rows = page["rows"].as_array().unwrap().clone();
    let mut pages = 1;
    while let Some(token) = page["continuation"].as_str() {
        assert!(pages < 8);
        let (status, next) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let (retry_status, retry) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(retry_status, StatusCode::OK);
        assert_eq!(retry["rows"], next["rows"]);
        assert_eq!(retry["continuation"], next["continuation"]);
        assert_eq!(next["snapshot_seq"], snapshot);
        rows.extend(next["rows"].as_array().unwrap().iter().cloned());
        page = next;
        pages += 1;
    }
    assert_eq!(rows, *baseline["rows"].as_array().unwrap());
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 10,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(history.entries.len(), pages);
    let first = &history.entries[0].page;
    for (ordinal, entry) in history.entries.iter().enumerate() {
        assert_eq!(
            entry.page.publication,
            crate::model::QueryAuditPublication::MaterializedPage
        );
        assert_eq!(entry.page.page_ordinal, ordinal as u32);
        assert_eq!(entry.page.execution_id, first.execution_id);
        assert_eq!(entry.page.rule_stamp, stamp);
        assert_eq!(entry.page.snapshot_seq, snapshot);
        assert_eq!(entry.page.authorization_digest, first.authorization_digest);
        assert_eq!(entry.page.plan_digest, first.plan_digest);
        assert_eq!(entry.page.request_digest, first.request_digest);
        assert_eq!(entry.page.row_count, 1);
    }
    assert_eq!(
        f.db.audit("tenant-a", 0, 10_000).unwrap().len(),
        resident_audits
    );
    let backup = f.root.path().join("audited-pages-backup");
    f.db.backup(&backup).unwrap();
    let mut config = fixture_database_config(&backup);
    config.hook_trust_roots = roots;
    let recovered = Database::open(config).unwrap();
    recovered.verify().unwrap();
    let recovered_history = recovered
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(recovered_history.entries.len(), pages);
    for (left, right) in history.entries.iter().zip(recovered_history.entries.iter()) {
        assert_eq!(left.page, right.page);
    }
    let (status, empty) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({
            "query":{
                "cypher":"MATCH (r:Resource) WHERE r.id = 'absent' RETURN r.id LIMIT 5",
                "max_rows":5,
                "max_scan_rows":8
            },
            "page_rows":1,
            "execution":"materialized"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{empty}");
    assert_eq!(empty["rows"], serde_json::json!([]));
    assert!(empty["continuation"].is_null());
    let after_empty =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(after_empty.entries.len(), pages + 1);
    assert_eq!(after_empty.entries[pages].page.row_count, 0);
    let (status, wider) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":2, "execution":"materialized"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{wider}");
    assert_eq!(wider["rows"].as_array().unwrap().len(), 2);
    let after_wider =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(after_wider.entries.len(), pages + 2);
    assert_ne!(
        after_wider.entries[pages + 1].page.request_digest,
        history.entries[0].page.request_digest
    );
    let (status, pending) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":1, "execution":"materialized"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let pending_token = pending["continuation"].as_str().unwrap();
    let before_revoke =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap()
            .entries
            .len();
    assert_eq!(before_revoke, pages + 3);
    let (revoke, _) = signed_rule(&key, 2, Some(stamp), Action::Revoke);
    f.db.publish_hook_rule(&admin, "query-hook-audit-pages-revoke", &revoke)
        .unwrap();
    let (status, rejection) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"continuation":pending_token}),
    )
    .await;
    assert_ne!(status, StatusCode::OK, "{rejection}");
    assert!(rejection.get("rows").is_none());
    assert_eq!(
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap()
            .entries
            .len(),
        before_revoke
    );
}

#[tokio::test]
async fn audited_streaming_pages_commit_once_and_revoke_continuation() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[117; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
    let app = app(&f);
    let (status, baseline) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK);
    assert!(baseline["rows"].as_array().unwrap().len() >= 2);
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
    f.db.publish_hook_rule(&admin, "query-hook-stream-pages", &rule)
        .unwrap();
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 10,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let (status, mut page) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":1, "execution":"streaming"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let snapshot = page["snapshot_seq"].as_u64().unwrap();
    let mut rows = page["rows"].as_array().unwrap().clone();
    let mut pages = 1;
    while let Some(token) = page["continuation"].as_str() {
        assert!(pages < 8);
        let (status, next) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{next}");
        let (retry_status, retry) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(retry_status, StatusCode::OK, "{retry}");
        assert_eq!(retry["rows"], next["rows"]);
        assert_eq!(retry["continuation"], next["continuation"]);
        assert_eq!(next["snapshot_seq"], snapshot);
        rows.extend(next["rows"].as_array().unwrap().iter().cloned());
        page = next;
        pages += 1;
    }
    assert_eq!(rows, *baseline["rows"].as_array().unwrap());
    let history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(history.entries.len(), pages);
    let first = &history.entries[0].page;
    for (ordinal, entry) in history.entries.iter().enumerate() {
        assert_eq!(
            entry.page.publication,
            crate::model::QueryAuditPublication::StreamingPage
        );
        assert_eq!(entry.page.page_ordinal, ordinal as u32);
        assert_eq!(entry.page.execution_id, first.execution_id);
        assert_eq!(entry.page.rule_stamp, stamp);
        assert_eq!(entry.page.snapshot_seq, snapshot);
        assert_eq!(entry.page.authorization_digest, first.authorization_digest);
        assert_eq!(entry.page.plan_digest, first.plan_digest);
        assert_eq!(entry.page.request_digest, first.request_digest);
    }
    let backup = f.root.path().join("stream-pages-backup");
    f.db.backup(&backup).unwrap();
    let mut config = fixture_database_config(&backup);
    config.hook_trust_roots = roots;
    let recovered = Database::open(config).unwrap();
    recovered.verify().unwrap();
    let recovered_history = recovered
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(recovered_history.entries.len(), pages);
    for (left, right) in history.entries.iter().zip(&recovered_history.entries) {
        assert_eq!(left.page, right.page);
    }
    let (status, pending) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":1, "execution":"streaming"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{pending}");
    let pending_token = pending["continuation"].as_str().unwrap();
    let before_revoke =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap()
            .entries
            .len();
    let (revoke, _) = signed_rule(&key, 2, Some(stamp), Action::Revoke);
    f.db.publish_hook_rule(&admin, "query-hook-stream-revoke", &revoke)
        .unwrap();
    let (status, rejection) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"continuation":pending_token}),
    )
    .await;
    assert_ne!(status, StatusCode::OK, "{rejection}");
    assert!(rejection.get("rows").is_none());
    assert_eq!(
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap()
            .entries
            .len(),
        before_revoke
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_audited_page_retries_share_one_durable_page_and_successor() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[122; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    f.db.publish_hook_rule(&admin, "concurrent-query-page-audit", &rule)
        .unwrap();
    let app = app(&f);
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 16,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    for (execution, publication) in [
        (
            "materialized",
            crate::model::QueryAuditPublication::MaterializedPage,
        ),
        (
            "streaming",
            crate::model::QueryAuditPublication::StreamingPage,
        ),
    ] {
        let (status, first) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({
                "query":query(), "page_rows":1, "execution":execution
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        let token = first["continuation"].as_str().unwrap().to_owned();
        let before =
            f.db.query_audit_history("tenant-a", &history_request)
                .unwrap();
        let head = f.db.metrics().unwrap().commit_seq;
        let start = std::sync::Arc::new(tokio::sync::Barrier::new(3));
        let mut retries: Vec<_> = (0..2)
            .map(|_| {
                let app = app.clone();
                let start = std::sync::Arc::clone(&start);
                let token = token.clone();
                tokio::spawn(async move {
                    start.wait().await;
                    execute(
                        &app,
                        "/v1/query/pages",
                        serde_json::json!({"continuation":token}),
                    )
                    .await
                })
            })
            .collect();
        start.wait().await;
        let (left_result, right_result) =
            tokio::join!(retries.pop().unwrap(), retries.pop().unwrap());
        let (left_status, left) = left_result.unwrap();
        let (right_status, right) = right_result.unwrap();
        assert_eq!(left_status, StatusCode::OK, "{left}");
        assert_eq!(right_status, StatusCode::OK, "{right}");
        assert_eq!(left["rows"], right["rows"]);
        assert_eq!(left["snapshot_seq"], right["snapshot_seq"]);
        assert_eq!(left["continuation"], right["continuation"]);
        let after =
            f.db.query_audit_history("tenant-a", &history_request)
                .unwrap();
        assert_eq!(after.entries.len(), before.entries.len() + 1);
        assert_eq!(f.db.metrics().unwrap().commit_seq, head + 1);
        let audit = &after.entries[before.entries.len()].page;
        assert_eq!(
            audit.execution_id,
            before.entries.last().unwrap().page.execution_id
        );
        assert_eq!(audit.page_ordinal, 1);
        assert_eq!(audit.rule_stamp, stamp);
        assert_eq!(audit.publication, publication);
        assert_eq!(
            audit.row_count,
            left["rows"].as_array().unwrap().len() as u32
        );
        assert_eq!(audit.snapshot_seq, left["snapshot_seq"].as_u64().unwrap());
        let successor = left["continuation"].as_str().unwrap();
        let (status, next) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":successor}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{next}");
        assert_eq!(next["rows"].as_array().unwrap().len(), 1);
        assert_eq!(next["snapshot_seq"], left["snapshot_seq"]);
    }
}

#[tokio::test]
async fn audited_native_streaming_pages_are_durable_before_value_access() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[120; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let app = app(&f);
    let (status, baseline) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK, "{baseline}");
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
    f.db.publish_hook_rule(&admin, "native-stream-page-audit", &rule)
        .unwrap();
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 16,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let mut request: crate::model::QueryPageRequest = serde_json::from_value(serde_json::json!({
        "query":query(), "page_rows":1, "execution":"streaming"
    }))
    .unwrap();
    let mut pages = 0;
    let mut rows = Vec::new();
    let mut execution_id = None;
    let mut snapshot = None;
    loop {
        assert!(pages < 8);
        let owned =
            f.db.query_page_with_security_context(native_query_context(&f), &request)
                .unwrap();
        let history =
            f.db.query_audit_history("tenant-a", &history_request)
                .unwrap();
        assert_eq!(history.entries.len(), pages + 1);
        let audit = &history.entries[pages].page;
        let page = owned.value(&f.db).unwrap();
        assert_eq!(
            audit.publication,
            crate::model::QueryAuditPublication::StreamingPage
        );
        assert_eq!(audit.rule_stamp, stamp);
        assert_eq!(audit.page_ordinal, pages as u32);
        assert_eq!(audit.row_count, page.rows.len() as u32);
        assert_eq!(audit.snapshot_seq, page.snapshot_seq);
        if let Some(first) = execution_id.as_ref() {
            assert_eq!(&audit.execution_id, first);
            assert_eq!(Some(page.snapshot_seq), snapshot);
        } else {
            execution_id = Some(audit.execution_id.clone());
            snapshot = Some(page.snapshot_seq);
        }
        rows.extend(page.rows.iter().cloned());
        pages += 1;
        let Some(token) = page.continuation.clone() else {
            break;
        };
        request = serde_json::from_value(serde_json::json!({"continuation":token})).unwrap();
    }
    assert_eq!(rows, *baseline["rows"].as_array().unwrap());
    assert!(pages >= rows.len());
}

#[tokio::test]
async fn audited_query_pages_survive_managed_replica_seed_and_tail_install() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[121; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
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
    f.db.publish_hook_rule(&admin, "replicated-query-audit", &rule)
        .unwrap();
    let app = app(&f);
    let (status, atomic) = execute(&app, "/v1/query", query()).await;
    assert_eq!(status, StatusCode::OK, "{atomic}");
    let history_request = crate::model::QueryAuditHistoryRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 16,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let seeded_history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(seeded_history.entries.len(), 1);
    assert_eq!(seeded_history.entries[0].page.rule_stamp, stamp);
    let backup = f.root.path().join("audited-replica-seed");
    f.db.backup(&backup).unwrap();
    let seed_head = f.db.metrics().unwrap().commit_seq;
    let lineage = LineageId::parse("query-audit-lineage").unwrap();
    let source = SourceId::parse("query-audit-writer").unwrap();
    f.db.enable_replication_source(ReplicationSourceEnableRequest {
        backup_directory: backup.clone(),
        lineage_id: lineage.clone(),
        source_id: source.clone(),
        term: 1,
    })
    .unwrap();
    let mut replica_config = fixture_database_config(&f.root.path().join("audited-replica"));
    replica_config.hook_trust_roots = roots;
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let seed = Database::initialize_managed_replica(
        replica_config.clone(),
        ManagedReplicaSeedRequest {
            backup_directory: backup,
            lineage_id: lineage,
            source_id: source,
            term: 1,
        },
    )
    .unwrap();
    assert_eq!(seed.installed_head, seed_head);
    let replica = Database::open_managed_replica(replica_config.clone()).unwrap();
    replica.verify().unwrap();
    let replica_seed = replica
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(replica_seed.entries.len(), 1);
    assert_eq!(replica_seed.entries[0].page, seeded_history.entries[0].page);
    assert_eq!(
        replica_seed.entries[0].audit.commit_seq,
        seeded_history.entries[0].audit.commit_seq
    );
    drop(replica);

    let (status, mut page) = execute(
        &app,
        "/v1/query/pages",
        serde_json::json!({"query":query(), "page_rows":1, "execution":"streaming"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let mut pages = 1;
    while let Some(token) = page["continuation"].as_str() {
        assert!(pages < 8);
        let (status, next) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"continuation":token}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{next}");
        page = next;
        pages += 1;
    }
    let writer_history =
        f.db.query_audit_history("tenant-a", &history_request)
            .unwrap();
    assert_eq!(writer_history.entries.len(), pages + 1);
    let target_head = f.db.metrics().unwrap().commit_seq;
    let package =
        f.db.export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    assert_eq!(package.last_commit_seq, target_head);
    let packages = LocalPackageStore::open(
        f.root.path().join("db/replication"),
        DeviceIoGovernor::new(replica_config.resources.io.clone()).unwrap(),
        replica_config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        replica_config.clone(),
        ManagedReplicaInstallRequest {
            source: &packages,
            target_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, target_head);
    let replica = Database::open_managed_replica(replica_config).unwrap();
    replica.verify().unwrap();
    let replica_head = replica.metrics().unwrap().commit_seq;
    assert_eq!(replica_head, target_head);
    let replica_history = replica
        .query_audit_history("tenant-a", &history_request)
        .unwrap();
    assert_eq!(replica_history.entries.len(), writer_history.entries.len());
    for (writer, copy) in writer_history.entries.iter().zip(&replica_history.entries) {
        assert_eq!(writer.page, copy.page);
        assert_eq!(writer.audit.commit_seq, copy.audit.commit_seq);
        assert_eq!(writer.audit.action, copy.audit.action);
    }
    assert!(
        replica
            .query_audit_history("tenant-b", &history_request)
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(replica.metrics().unwrap().commit_seq, replica_head);
}

#[cfg(feature = "fault-injection")]
#[tokio::test]
async fn audited_first_page_wal_failure_publishes_no_rows_or_token() {
    use cognivium_wal::{FaultAction, FaultPoint};

    for execution in ["materialized", "streaming", "auto"] {
        let key = Ed25519KeyPair::from_seed_unchecked(&[116; 32]).unwrap();
        let roots = TrustedKeys::from_operator_roots([TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "query-key".into(),
            public_key: key.public_key().as_ref().try_into().unwrap(),
        }])
        .unwrap();
        let configured_roots = roots.clone();
        let f = fixture_with_config(move |config| config.hook_trust_roots = configured_roots);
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
        let (rule, _) = signed_rule(
            &key,
            1,
            None,
            Action::AuditQuery {
                maximum: 5,
                primary_id_prefix: None,
            },
        );
        f.db.publish_hook_rule(&admin, "query-hook-page-wal-failure", &rule)
            .unwrap();
        let head = f.db.metrics().unwrap().commit_seq;
        let faults = f.db.wal_faults().unwrap();
        faults
            .arm(FaultPoint::HeaderPartial, 1, FaultAction::Error)
            .unwrap();
        let app = app(&f);
        let (status, rejection) = execute(
            &app,
            "/v1/query/pages",
            serde_json::json!({"query":query(), "page_rows":1, "execution":execution}),
        )
        .await;
        assert_ne!(status, StatusCode::OK, "{rejection}");
        assert!(rejection.get("rows").is_none());
        assert!(rejection.get("continuation").is_none());
        assert!(faults.was_triggered());
        assert_eq!(f.db.metrics().unwrap().commit_seq, head);
        assert!(!f.db.is_ready());
        drop(app);
        let Fixture {
            root,
            db,
            control,
            identity,
        } = f;
        drop(control);
        drop(identity);
        drop(db);
        let mut config = fixture_database_config(&root.path().join("db"));
        config.hook_trust_roots = roots;
        let recovered = Database::open(config).unwrap();
        recovered.verify().unwrap();
        let history = recovered
            .query_audit_history(
                "tenant-a",
                &crate::model::QueryAuditHistoryRequest {
                    through_seq: None,
                    after_seq: 0,
                    max_rows: 10,
                    max_materialized_bytes: 64 * 1024,
                    deadline_ms: 30_000,
                },
            )
            .unwrap();
        assert!(history.entries.is_empty());
    }
}

#[tokio::test]
async fn query_audit_http_read_is_tenant_bound_and_bounded() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[120; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    f.db.publish_hook_rule(&admin, "query-audit-http", &rule)
        .unwrap();
    let query_app = app(&f);
    assert_eq!(
        execute(&query_app, "/v1/query", query()).await.0,
        StatusCode::OK
    );
    let first_head = f.db.metrics().unwrap().commit_seq;
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let uri = "/v1/audit/query-pages?after_seq=0&max_rows=1&max_materialized_bytes=65536&deadline_ms=30000";
    for (credential, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some("query-only"), StatusCode::FORBIDDEN),
    ] {
        let mut builder = Request::builder().uri(uri);
        if let Some(credential) = credential {
            builder = builder.header("authorization", format!("Bearer {credential}"));
        }
        let response = audit_app
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
    }
    let malformed_without_auth = Request::builder()
        .uri("/v1/audit/query-pages?after_seq=not-a-number")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        audit_app
            .clone()
            .oneshot(malformed_without_auth)
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let read = |uri: &str, credential: &str| {
        Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {credential}"))
            .body(Body::empty())
            .unwrap()
    };
    let response = audit_app
        .clone()
        .oneshot(read(uri, "auditor-a"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CACHE_CONTROL], "no-store");
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let first: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(first["through_seq"], first_head);
    assert_eq!(first["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        first["entries"][0]["page"]["rule_stamp"],
        serde_json::to_value(stamp).unwrap()
    );
    let direct =
        f.db.query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                through_seq: Some(first_head),
                after_seq: 0,
                max_rows: 1,
                max_materialized_bytes: 64 * 1024,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert_eq!(first, serde_json::to_value(direct).unwrap());
    let foreign = audit_app
        .clone()
        .oneshot(read(uri, "auditor-b"))
        .await
        .unwrap();
    assert_eq!(foreign.status(), StatusCode::OK);
    let foreign: serde_json::Value =
        serde_json::from_slice(&to_bytes(foreign.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert!(foreign["entries"].as_array().unwrap().is_empty());

    assert_eq!(
        execute(&query_app, "/v1/query", query()).await.0,
        StatusCode::OK
    );
    let fixed = format!("{uri}&through_seq={first_head}");
    let response = audit_app
        .clone()
        .oneshot(read(&fixed, "auditor-a"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let fixed: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 64 * 1024).await.unwrap()).unwrap();
    assert_eq!(fixed, first);
    for invalid in [
        "/v1/audit/query-pages?after_seq=0&max_rows=0&max_materialized_bytes=65536&deadline_ms=30000",
        "/v1/audit/query-pages?after_seq=0&max_rows=1&max_materialized_bytes=16777217&deadline_ms=30000",
        "/v1/audit/query-pages?after_seq=999999&max_rows=1&max_materialized_bytes=65536&deadline_ms=30000",
    ] {
        let response = audit_app
            .clone()
            .oneshot(read(invalid, "auditor-a"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn rust_client_reads_fixed_query_audit_pages_over_loopback() {
    use cognivium_audit_archive::{ArchiveError, ArchiveStore, ExportLimits, export_once};
    use cognivium_client::{Client, ClientConfig, ClientError, QueryAuditReadRequest};

    let key = Ed25519KeyPair::from_seed_unchecked(&[121; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    f.db.publish_hook_rule(&admin, "query-audit-client", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let build_client = |credential| {
        Client::new(
            ClientConfig::builder(format!("http://{address}"), credential)
                .allow_insecure_loopback(true)
                .build()
                .unwrap(),
        )
        .unwrap()
    };
    let auditor = build_client("auditor-a");
    let first_request = QueryAuditReadRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 1,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let first = auditor
        .query_audit_history(&first_request, "tenant-a")
        .await
        .unwrap();
    assert_eq!(first.entries.len(), 1);
    assert_eq!(
        first.entries[0].page.rule_stamp.generation,
        stamp.generation
    );
    assert_eq!(first.entries[0].page.rule_stamp.digest, stamp.digest);
    let fixed_head = first.through_seq;
    let after_first = first.next_after_seq.unwrap();
    assert_eq!(
        execute(&query_app, "/v1/query", query()).await.0,
        StatusCode::OK
    );
    let second = auditor
        .query_audit_history(
            &QueryAuditReadRequest {
                through_seq: Some(fixed_head),
                after_seq: after_first,
                ..first_request
            },
            "tenant-a",
        )
        .await
        .unwrap();
    assert_eq!(second.through_seq, fixed_head);
    assert_eq!(second.entries.len(), 1);
    let after_second = second.next_after_seq.unwrap();
    assert_eq!(after_second, second.entries[0].audit.commit_seq);
    assert_eq!(
        second.entries[0].page.rule_stamp,
        first.entries[0].page.rule_stamp
    );
    assert_ne!(
        second.entries[0].page.execution_id,
        first.entries[0].page.execution_id
    );
    let terminal = auditor
        .query_audit_history(
            &QueryAuditReadRequest {
                through_seq: Some(fixed_head),
                after_seq: after_second,
                ..first_request
            },
            "tenant-a",
        )
        .await
        .unwrap();
    assert!(terminal.entries.is_empty());
    assert!(terminal.next_after_seq.is_none());
    let foreign = build_client("auditor-b")
        .query_audit_history(&first_request, "tenant-b")
        .await
        .unwrap();
    assert!(foreign.entries.is_empty());
    let error = build_client("query-only")
        .query_audit_history(&first_request, "tenant-a")
        .await
        .unwrap_err();
    assert_eq!(error.server().unwrap().status, 403);
    let invalid = QueryAuditReadRequest {
        max_rows: 0,
        ..first_request
    };
    assert!(matches!(
        auditor.query_audit_history(&invalid, "tenant-a").await,
        Err(ClientError::InvalidRequest(_))
    ));

    let archive_temp = tempfile::tempdir().unwrap();
    let archive_path = archive_temp.path().join("query-audit-archive");
    let mut archive = ArchiveStore::open(&archive_path, "db-fixture", "tenant-a").unwrap();
    let first_limits = ExportLimits {
        max_pages: 2,
        max_rows: 1,
        max_materialized_bytes: 64 * 1024,
        deadline_ms: 30_000,
    };
    let first_export = export_once(&auditor, &mut archive, first_limits)
        .await
        .unwrap();
    assert_eq!((first_export.batches, first_export.entries), (2, 2));
    assert!(first_export.has_more);
    assert_eq!(archive.head().archive_seq, 2);
    assert_eq!(
        execute(&query_app, "/v1/query", query()).await.0,
        StatusCode::OK
    );
    drop(archive);
    let mut archive = ArchiveStore::open(&archive_path, "db-fixture", "tenant-a").unwrap();
    let denied = export_once(&build_client("query-only"), &mut archive, first_limits).await;
    assert!(matches!(denied, Err(ArchiveError::Source(_))));
    assert_eq!(archive.head().archive_seq, 2);
    let second_export = export_once(
        &auditor,
        &mut archive,
        ExportLimits {
            max_pages: 4,
            ..first_limits
        },
    )
    .await
    .unwrap();
    assert_eq!((second_export.batches, second_export.entries), (2, 2));
    assert!(!second_export.has_more);
    assert_eq!(archive.head().archive_seq, 4);
    let terminal_export = export_once(&auditor, &mut archive, first_limits)
        .await
        .unwrap();
    assert_eq!((terminal_export.batches, terminal_export.entries), (0, 0));
    assert_eq!(archive.head().archive_seq, 4);
    server.abort();
}

#[tokio::test]
#[ignore = "requires the Go toolchain and explicit loopback consumer execution"]
async fn go_client_reads_signed_query_audit_from_actual_router() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[123; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "go-query-audit", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("go")
            .arg("test")
            .arg("./cogniviumdb")
            .arg("-run")
            .arg("^TestLiveSignedQueryAudit$")
            .arg("-count=1")
            .arg("-timeout=60s")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/sdk/go"))
            .env(
                "COGNIVIUM_GO_QUERY_AUDIT_BASE_URL",
                format!("http://{address}"),
            )
            .env("COGNIVIUM_GO_QUERY_AUDIT_TOKEN", "auditor-a")
            .env("COGNIVIUM_GO_QUERY_AUDIT_FOREIGN_TOKEN", "auditor-b")
            .env("COGNIVIUM_GO_QUERY_AUDIT_READER_TOKEN", "query-only")
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "Go Query audit consumer failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    f.db.verify().unwrap();
}

#[tokio::test]
#[ignore = "requires Python SDK dependencies and explicit loopback consumer execution"]
async fn python_clients_read_signed_query_audit_from_actual_router() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[124; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "python-query-audit", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("timeout")
            .arg("90s")
            .arg("python3")
            .arg("-m")
            .arg("pytest")
            .arg("-q")
            .arg("tests/test_query_audit_live.py")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/sdk/python"))
            .env("PYTHONPATH", "src")
            .env(
                "COGNIVIUM_PY_QUERY_AUDIT_BASE_URL",
                format!("http://{address}"),
            )
            .env("COGNIVIUM_PY_QUERY_AUDIT_TOKEN", "auditor-a")
            .env("COGNIVIUM_PY_QUERY_AUDIT_FOREIGN_TOKEN", "auditor-b")
            .env("COGNIVIUM_PY_QUERY_AUDIT_READER_TOKEN", "query-only")
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "Python Query audit consumer failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    f.db.verify().unwrap();
}

#[tokio::test]
#[ignore = "requires built TypeScript SDK and explicit loopback consumer execution"]
async fn typescript_client_reads_signed_query_audit_from_actual_router() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[125; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "typescript-query-audit", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("timeout")
            .arg("90s")
            .arg("node")
            .arg("--test")
            .arg("dist-tests/tests/query-audit-live.test.js")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/sdk/typescript"))
            .env(
                "COGNIVIUM_TS_QUERY_AUDIT_BASE_URL",
                format!("http://{address}"),
            )
            .env("COGNIVIUM_TS_QUERY_AUDIT_TOKEN", "auditor-a")
            .env("COGNIVIUM_TS_QUERY_AUDIT_FOREIGN_TOKEN", "auditor-b")
            .env("COGNIVIUM_TS_QUERY_AUDIT_READER_TOKEN", "query-only")
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "TypeScript Query audit consumer failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    f.db.verify().unwrap();
}

#[tokio::test]
#[ignore = "requires built Java SDK classes and explicit loopback consumer execution"]
async fn java_client_reads_signed_query_audit_from_actual_router() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[126; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "java-query-audit", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new("timeout")
            .arg("90s")
            .arg("java")
            .arg("-cp")
            .arg("target/client-sdk/java-query-audit-0594")
            .arg("io.cogniviumdb.QueryAuditLiveTest")
            .arg(format!("http://{address}"))
            .arg("auditor-a")
            .arg("auditor-b")
            .arg("query-only")
            .current_dir(env!("CARGO_MANIFEST_DIR"))
            .output()
    })
    .await
    .unwrap()
    .unwrap();
    server.abort();
    assert!(
        output.status.success(),
        "Java Query audit consumer failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    f.db.verify().unwrap();
}

#[tokio::test]
#[ignore = "requires an explicitly built MCP binary and loopback process access"]
async fn mcp_process_reads_signed_query_audit_from_actual_router() {
    use cognivium_client::{Client, ClientConfig, QueryAuditReadRequest};
    use std::io::Write;
    use std::net::SocketAddr;
    use std::process::Stdio;

    async fn consume(
        executable: String,
        address: SocketAddr,
        credential: &str,
        calls: Vec<serde_json::Value>,
    ) -> Vec<serde_json::Value> {
        let credential = credential.to_owned();
        tokio::task::spawn_blocking(move || {
            let mut child = std::process::Command::new("timeout")
                .arg("90s")
                .arg(executable)
                .arg("--base-url")
                .arg(format!("http://{address}"))
                .arg("--allow-insecure-loopback")
                .arg("--tools")
                .arg("cognivium_query_audit_history")
                .env("COGNIVIUM_API_TOKEN", credential)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let mut input = child.stdin.take().unwrap();
            for call in &calls {
                serde_json::to_writer(&mut input, call).unwrap();
                input.write_all(b"\n").unwrap();
            }
            drop(input);
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "MCP consumer failed: {} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let mut values = output
                .stdout
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .map(|line| serde_json::from_slice(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(values.len(), calls.len());
            values.sort_by_key(|value: &serde_json::Value| value["id"].as_u64().unwrap());
            for (value, call) in values.iter().zip(&calls) {
                assert_eq!(value["id"], call["id"]);
            }
            values
        })
        .await
        .unwrap()
    }

    let executable = std::env::var("COGNIVIUM_MCP_BIN").expect("explicit MCP executable");
    let key = Ed25519KeyPair::from_seed_unchecked(&[127; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "mcp-query-audit", &rule)
        .unwrap();
    let query_app = app(&f);
    for _ in 0..2 {
        assert_eq!(
            execute(&query_app, "/v1/query", query()).await.0,
            StatusCode::OK
        );
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let audit_app = crate::api::router(
        f.db.clone(),
        ApiKeys::parse(
            "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
        )
        .unwrap(),
        2 * 1024 * 1024,
    );
    let server = tokio::spawn(async move { axum::serve(listener, audit_app).await.unwrap() });
    let auditor = Client::new(
        ClientConfig::builder(format!("http://{address}"), "auditor-a")
            .allow_insecure_loopback(true)
            .build()
            .unwrap(),
    )
    .unwrap();
    let request = QueryAuditReadRequest {
        through_seq: None,
        after_seq: 0,
        max_rows: 1,
        max_materialized_bytes: 65_536,
        deadline_ms: 30_000,
    };
    let first = auditor
        .query_audit_history(&request, "tenant-a")
        .await
        .unwrap();
    let second = auditor
        .query_audit_history(
            &QueryAuditReadRequest {
                through_seq: Some(first.through_seq),
                after_seq: first.next_after_seq.unwrap(),
                ..request
            },
            "tenant-a",
        )
        .await
        .unwrap();
    let meta = serde_json::json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name":"query-audit-process", "version":"1"},
    });
    let call = |id, arguments| {
        serde_json::json!({
            "jsonrpc":"2.0", "id":id, "method":"tools/call",
            "params":{"_meta":meta, "name":"cognivium_query_audit_history", "arguments":arguments},
        })
    };
    let head = first.through_seq.to_string();
    let pages = consume(
        executable.clone(),
        address,
        "auditor-a",
        vec![
            call(
                1,
                serde_json::json!({"expected_tenant":"tenant-a", "max_rows":1}),
            ),
            call(
                2,
                serde_json::json!({"expected_tenant":"tenant-a", "through_seq":head,
            "after_seq":first.next_after_seq.unwrap().to_string(), "max_rows":1}),
            ),
            call(
                3,
                serde_json::json!({"expected_tenant":"tenant-a", "through_seq":head,
            "after_seq":second.next_after_seq.unwrap().to_string(), "max_rows":1}),
            ),
            call(
                4,
                serde_json::json!({"expected_tenant":"tenant-b", "max_rows":1}),
            ),
        ],
    )
    .await;
    for (index, page) in pages[..3].iter().enumerate() {
        assert_eq!(page["result"]["isError"], false, "page {index}: {page}");
    }
    assert_eq!(pages[0]["result"]["structuredContent"]["through_seq"], head);
    assert_eq!(
        pages[0]["result"]["structuredContent"]["entries"][0]["audit"]["commit_seq"],
        first.entries[0].audit.commit_seq.to_string()
    );
    assert_eq!(
        pages[1]["result"]["structuredContent"]["entries"][0]["page"]["rule_stamp"]["generation"],
        "1"
    );
    assert_eq!(
        pages[2]["result"]["structuredContent"]["entries"],
        serde_json::json!([])
    );
    assert_eq!(
        pages[2]["result"]["structuredContent"]["next_after_seq"],
        serde_json::Value::Null
    );
    assert_eq!(
        pages[3]["result"]["structuredContent"]["error"]["code"],
        "UPSTREAM_PROTOCOL"
    );
    let foreign = consume(
        executable.clone(),
        address,
        "auditor-b",
        vec![call(
            5,
            serde_json::json!({"expected_tenant":"tenant-b", "max_rows":1}),
        )],
    )
    .await;
    assert_eq!(
        foreign[0]["result"]["structuredContent"]["entries"],
        serde_json::json!([])
    );
    let denied = consume(
        executable,
        address,
        "query-only",
        vec![call(
            6,
            serde_json::json!({"expected_tenant":"tenant-a", "max_rows":1}),
        )],
    )
    .await;
    assert_eq!(denied[0]["result"]["isError"], true);
    assert!(denied[0]["result"]["structuredContent"]["error"]["code"].is_string());
    server.abort();
    f.db.verify().unwrap();
}

async fn daemon_export_fixture(mcp_bin: Option<std::ffi::OsString>) {
    use std::fs::{File, OpenOptions};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::os::unix::fs::OpenOptionsExt;
    use std::path::Path;
    use std::process::{Child, Command, Stdio};
    use std::time::Instant;

    use cognivium_audit_archive::ArchiveStore;

    struct ChildGuard(Child);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    fn bounded_log(path: &Path) -> String {
        let mut bytes = Vec::new();
        File::open(path)
            .unwrap()
            .take(64 * 1024)
            .read_to_end(&mut bytes)
            .unwrap();
        String::from_utf8_lossy(&bytes).into_owned()
    }
    fn private_log(path: &Path) -> File {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap()
    }

    let daemon_bin = std::env::var_os("COGNIVIUM_AUDIT_DAEMON_BIN").unwrap();
    let export_bin = std::env::var_os("COGNIVIUM_AUDIT_EXPORT_BIN").unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[123; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "query-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let f = fixture_with_config(move |config| config.hook_trust_roots = roots);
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
    let (rule, _) = signed_rule(
        &key,
        1,
        None,
        Action::AuditQuery {
            maximum: 5,
            primary_id_prefix: None,
        },
    );
    f.db.publish_hook_rule(&admin, "query-audit-process", &rule)
        .unwrap();
    let query_app = app(&f);
    assert_eq!(
        execute(&query_app, "/v1/query", query()).await.0,
        StatusCode::OK
    );
    let history =
        f.db.query_audit_history(
            "tenant-a",
            &crate::model::QueryAuditHistoryRequest {
                through_seq: None,
                after_seq: 0,
                max_rows: 4,
                max_materialized_bytes: 64 * 1024,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert_eq!(history.entries.len(), 1);
    let committed = history.entries[0].audit.commit_seq;
    drop(query_app);
    let Fixture {
        root,
        db,
        control,
        identity,
    } = f;
    drop(db);
    drop(control);
    drop(identity);

    let trust_file = root.path().join("hook-trust.json");
    private(
        &trust_file,
        serde_json::json!({
            "format":"cognivium.hook-trust.v1",
            "roots":[{"tenant":"tenant-a","key_id":"query-key",
                "public_key_base64":STANDARD_NO_PAD.encode(key.public_key().as_ref())}]
        })
        .to_string(),
    );
    let keys_file = root.path().join("api-keys");
    private(
        &keys_file,
        "auditor-a=tenant-a|roles=auditor,auditor-b=tenant-b|roles=auditor,query-only=tenant-a|allow=query.execute",
    );
    let auditor_file = root.path().join("auditor-token");
    private(&auditor_file, "auditor-a\n");
    let denied_file = root.path().join("query-token");
    private(&denied_file, "query-only\n");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let daemon_log = root.path().join("daemon.log");
    let daemon_output = private_log(&daemon_log);
    let mut daemon = ChildGuard(
        Command::new(daemon_bin)
            .args(["serve", "--data-dir"])
            .arg(root.path().join("db"))
            .arg("--listen")
            .arg(address.to_string())
            .arg("--api-keys-file")
            .arg(&keys_file)
            .arg("--hook-trust-file")
            .arg(&trust_file)
            .arg("--security-anchor-control-file")
            .arg(root.path().join("control.json"))
            .args(["--index-maintenance-interval-ms", "0"])
            .env_remove("COGNIVIUM_API_KEYS")
            .env_remove("COGNIVIUM_API_KEYS_FILE")
            .stdin(Stdio::null())
            .stdout(daemon_output.try_clone().unwrap())
            .stderr(daemon_output)
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    loop {
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "daemon exited: {}",
            bounded_log(&daemon_log)
        );
        if http
            .get(format!("http://{address}/health/ready"))
            .bearer_auth("auditor-a")
            .send()
            .await
            .is_ok_and(|response| response.status().is_success())
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "daemon readiness: {}",
            bounded_log(&daemon_log)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    if let Some(mcp_bin) = mcp_bin {
        let run_mcp = |token: &str, id: u64, arguments: serde_json::Value| {
            let mut child = Command::new("timeout")
                .arg("90s")
                .arg(&mcp_bin)
                .arg("--base-url")
                .arg(format!("http://{address}"))
                .arg("--allow-insecure-loopback")
                .arg("--tools")
                .arg("cognivium_query_audit_history")
                .env("COGNIVIUM_API_TOKEN", token)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let request = serde_json::json!({
                "jsonrpc":"2.0", "id":id, "method":"tools/call",
                "params":{
                    "_meta":{
                        "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                        "io.modelcontextprotocol/clientCapabilities":{},
                        "io.modelcontextprotocol/clientInfo":{"name":"audit-production","version":"1"},
                    },
                    "name":"cognivium_query_audit_history", "arguments":arguments,
                },
            });
            let mut input = child.stdin.take().unwrap();
            serde_json::to_writer(&mut input, &request).unwrap();
            input.write_all(b"\n").unwrap();
            drop(input);
            let output = child.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "MCP process failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let lines = output
                .stdout
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .collect::<Vec<_>>();
            assert_eq!(lines.len(), 1, "{:?}", output.stdout);
            let response: serde_json::Value = serde_json::from_slice(lines[0]).unwrap();
            assert_eq!(response["id"], id);
            response
        };
        let first = run_mcp(
            "auditor-a",
            1,
            serde_json::json!({"expected_tenant":"tenant-a", "max_rows":1}),
        );
        assert_eq!(first["result"]["isError"], false, "{first}");
        let page = &first["result"]["structuredContent"];
        assert_eq!(page["entries"].as_array().unwrap().len(), 1);
        assert_eq!(
            page["entries"][0]["audit"]["commit_seq"],
            committed.to_string()
        );
        let head = page["through_seq"].as_str().unwrap();
        let cursor = page["next_after_seq"].as_str().unwrap();
        let terminal = run_mcp(
            "auditor-a",
            2,
            serde_json::json!({"expected_tenant":"tenant-a", "through_seq":head,
                "after_seq":cursor, "max_rows":1}),
        );
        assert_eq!(terminal["result"]["isError"], false, "{terminal}");
        assert_eq!(terminal["result"]["structuredContent"]["through_seq"], head);
        assert_eq!(
            terminal["result"]["structuredContent"]["entries"],
            serde_json::json!([])
        );
        assert!(terminal["result"]["structuredContent"]["next_after_seq"].is_null());
        let mismatch = run_mcp(
            "auditor-a",
            3,
            serde_json::json!({"expected_tenant":"tenant-b", "max_rows":1}),
        );
        assert_eq!(
            mismatch["result"]["structuredContent"]["error"]["code"],
            "UPSTREAM_PROTOCOL"
        );
        let foreign = run_mcp(
            "auditor-b",
            4,
            serde_json::json!({"expected_tenant":"tenant-b", "max_rows":1}),
        );
        assert_eq!(foreign["result"]["isError"], false, "{foreign}");
        assert_eq!(
            foreign["result"]["structuredContent"]["entries"],
            serde_json::json!([])
        );
        let denied = run_mcp(
            "query-only",
            5,
            serde_json::json!({"expected_tenant":"tenant-a", "max_rows":1}),
        );
        assert_eq!(
            denied["result"]["structuredContent"]["error"]["code"],
            "FORBIDDEN"
        );
    }

    let archive_dir = root.path().join("audit-archive");
    let run_export = |token: &Path, label: &str| {
        let stdout_path = root.path().join(format!("export-{label}.out"));
        let stderr_path = root.path().join(format!("export-{label}.err"));
        let stdout = private_log(&stdout_path);
        let stderr = private_log(&stderr_path);
        let mut process = ChildGuard(
            Command::new(&export_bin)
                .args(["--base-url", &format!("http://{address}")])
                .arg("--bearer-file")
                .arg(token)
                .args(["--source", "db-process", "--tenant", "tenant-a"])
                .arg("--archive-dir")
                .arg(&archive_dir)
                .args([
                    "--max-pages",
                    "2",
                    "--max-rows",
                    "1",
                    "--deadline-ms",
                    "15000",
                    "--allow-insecure-loopback",
                ])
                .stdin(Stdio::null())
                .stdout(stdout)
                .stderr(stderr)
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        let status = loop {
            if let Some(status) = process.0.try_wait().unwrap() {
                break status;
            }
            assert!(
                Instant::now() < deadline,
                "export timed out: {}",
                bounded_log(&stderr_path)
            );
            std::thread::sleep(Duration::from_millis(20));
        };
        (status, bounded_log(&stdout_path), bounded_log(&stderr_path))
    };
    let (status, output, error) = run_export(&auditor_file, "first");
    assert!(status.success(), "{error}");
    let report: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["batches"], 1);
    assert_eq!(report["last_source_seq"], committed);
    let (status, output, error) = run_export(&auditor_file, "restart");
    assert!(status.success(), "{error}");
    let report: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert_eq!(report["batches"], 0);
    let (status, _, error) = run_export(&denied_file, "denied");
    assert!(!status.success());
    assert!(error.contains("403"), "unexpected export denial: {error}");
    let archive = ArchiveStore::open(&archive_dir, "db-process", "tenant-a").unwrap();
    assert_eq!(archive.head().archive_seq, 1);
    assert_eq!(archive.last_source_seq(), committed);
}

#[tokio::test]
#[ignore = "requires explicitly built daemon/export binaries and loopback process access"]
async fn real_daemon_and_export_process_resume_durable_query_audit() {
    daemon_export_fixture(None).await;
}

#[tokio::test]
#[ignore = "requires sealed production daemon/MCP, export binary and loopback process access"]
async fn production_daemon_and_mcp_read_signed_query_audit() {
    let mcp_bin = std::env::var_os("COGNIVIUM_AUDIT_MCP_BIN").expect("explicit MCP executable");
    daemon_export_fixture(Some(mcp_bin)).await;
}
