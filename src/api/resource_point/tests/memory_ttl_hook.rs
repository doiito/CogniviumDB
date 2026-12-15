use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{AuditHookTag, DurableRecord, OutboxHookRoute};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn memory_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "memory-writer=tenant-a|subject=writer|allow=memory.write|policy_generation=7,memory-manager=tenant-a|subject=manager|allow=memory.manage|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn upsert(key: &str, id: &str, expires_at: i64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/memories")
        .header("authorization", "Bearer memory-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "id": id,
                "kind": "working",
                "agent_id": "memory-event-agent",
                "content": {"id": id},
                "text": format!("temporary memory {id}"),
                "provenance_ids": [],
                "expires_at": expires_at
            })
            .to_string(),
        ))
        .unwrap()
}

fn reap(key: &str, cutoff: i64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/memories/maintenance/reap-expired")
        .header("authorization", "Bearer memory-manager")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "cutoff": cutoff,
                "max_items": 16,
                "deadline_ms": 30_000
            })
            .to_string(),
        ))
        .unwrap()
}

async fn create(app: &Router, key: &str, id: &str, expires_at: i64) {
    let response = app
        .clone()
        .oneshot(upsert(key, id, expires_at))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected Memory create response: {}",
        String::from_utf8_lossy(&bytes)
    );
    let _: cognivium_resource_api::ManagedWriteResponse = serde_json::from_slice(&bytes).unwrap();
}

async fn reap_ok(app: &Router, key: &str, cutoff: i64) -> MemoryTtlReapResponse {
    let response = app.clone().oneshot(reap(key, cutoff)).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected Memory TTL response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn wait_until(timestamp: i64) {
    while now_millis() < timestamp {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn authenticated_memory_ttl_routes_signed_nonempty_and_empty_batches() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[82; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    let app = memory_app(db.clone());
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

    let (route_rule, route_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "memory.expiry_batch_committed".into(),
        }],
        Action::RouteOutbox {
            route: "memory-expiry-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "memory-expiry-event", &route_rule)
        .unwrap();
    let first_expiry = now_millis() + 1_000;
    create(&app, "memory-route-create", "memory-route", first_expiry).await;
    wait_until(first_expiry).await;
    let first = reap_ok(&app, "memory-route-reap", first_expiry).await;
    assert_eq!((first.scanned, first.reaped), (1, 1));
    let first_record = db.test_integration_record(first.commit_seq).unwrap();
    assert_eq!(first_record.format_version, 7);
    assert_eq!(
        first_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("memory-expiry-index".into()),
        })
    );
    db.test_validate_event_hook_record(&first_record).unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(first_record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = first_record.clone();
    wrong_route
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("forged".into());
    let mut wrong_stamp = first_record.clone();
    wrong_stamp
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .stamp
        .digest[0] ^= 1;
    let mut wrong_event = first_record.clone();
    wrong_event.outbox.as_mut().unwrap().event_type = "memory.expired".into();
    let mut wrong_tenant = first_record.clone();
    wrong_tenant.outbox.as_mut().unwrap().tenant_id = "tenant-b".into();
    let mut wrong_time = first_record.clone();
    wrong_time.outbox.as_mut().unwrap().created_at += 1;
    let mut wrong_sequence = first_record.clone();
    wrong_sequence.outbox.as_mut().unwrap().commit_seq += 1;
    for invalid in [
        wrong_route,
        wrong_stamp,
        wrong_event,
        wrong_tenant,
        wrong_time,
        wrong_sequence,
    ] {
        assert!(db.test_validate_event_hook_record(&invalid).is_err());
    }
    let mut missing = first_record.clone();
    missing.outbox.as_mut().unwrap().hook = None;
    assert!(!missing.supported_format_pair());
    let encoded = serde_json::to_vec(&DurableRecord::Integration(Box::new(missing))).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err());
    for format_version in [1, 2, 3, 4, 5, 6, 8] {
        let mut wrong_format = first_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut top_level_hook = first_record.clone();
    top_level_hook.hook_stamp = Some(route_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = first_record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: route_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = first_record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-seven-operation".into(),
        acknowledged_seq: 0,
    };
    assert!(!wrong_operation.supported_format_pair());
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(wrong_operation))).unwrap();
    assert!(crate::security_wire::preflight(&encoded).is_err());

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        2,
        Some(route_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "memory-ttl-reaper".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-memory-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "memory-expiry-subject", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = reap_ok(&app, "memory-route-reap", first_expiry).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, first.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let second_expiry = now_millis() + 1_000;
    create(
        &app,
        "memory-no-match-create",
        "memory-no-match",
        second_expiry,
    )
    .await;
    wait_until(second_expiry).await;
    let second = reap_ok(&app, "memory-no-match-reap", second_expiry).await;
    assert_eq!((second.scanned, second.reaped), (1, 1));
    let second_record = db.test_integration_record(second.commit_seq).unwrap();
    assert_eq!(
        second_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let empty = reap_ok(&app, "memory-empty-reap", second_expiry).await;
    assert_eq!((empty.scanned, empty.reaped), (0, 0));
    let empty_record = db.test_integration_record(empty.commit_seq).unwrap();
    assert_eq!(empty_record.format_version, 7);
    assert_eq!(
        empty_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );
    let empty_head = db.metrics().unwrap().commit_seq;
    let empty_replay = reap_ok(&app, "memory-empty-reap", second_expiry).await;
    assert!(empty_replay.idempotent_replay);
    assert_eq!(empty_replay.commit_seq, empty.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, empty_head);

    let third_expiry = now_millis() + 1_000;
    create(&app, "memory-revoke-create", "memory-revoke", third_expiry).await;
    wait_until(third_expiry).await;
    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "memory-expiry-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let rejected = app
        .clone()
        .oneshot(reap("memory-revoke-reap", third_expiry))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    let after_revoke = db.metrics().unwrap();
    assert_eq!(after_revoke.commit_seq, before_revoke.commit_seq);
    assert_eq!(
        after_revoke.memory_expiration_entries,
        before_revoke.memory_expiration_entries
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "memory-expiry-reader",
            Some(publication.commit_seq),
            64,
        )
        .unwrap();
    for commit_seq in [first.commit_seq, second.commit_seq, empty.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == commit_seq
                        && event.event_type == "memory.expiry_batch_committed"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("memory-expiry-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
