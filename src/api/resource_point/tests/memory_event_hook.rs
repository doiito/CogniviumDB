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
            "memory-writer=tenant-a|subject=writer|allow=memory.write|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn write_memory(key: &str, id: &str, expected_version: Option<u64>, text: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/memories")
        .header("authorization", "Bearer memory-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "id": id,
                "kind": "episodic",
                "agent_id": "memory-event-agent",
                "content": {"text": text},
                "text": text,
                "source_digest": "sha256:memory-event-test",
                "provenance_ids": [],
                "expected_version": expected_version
            })
            .to_string(),
        ))
        .unwrap()
}

fn delete_memory(key: &str, id: &str, expected_version: u64) -> Request<Body> {
    Request::builder()
        .method("DELETE")
        .uri(format!("/v1/memories/{id}"))
        .header("authorization", "Bearer memory-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "expected_version": expected_version,
                "reason": "memory-event-test"
            })
            .to_string(),
        ))
        .unwrap()
}

async fn managed(app: &Router, request: Request<Body>, status: StatusCode) -> ManagedWriteResponse {
    let response = app.clone().oneshot(request).await.unwrap();
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        actual,
        status,
        "unexpected Memory response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_memory_mutations_route_signed_changed_and_deleted_events() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[84; 32]).unwrap();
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
        [38; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();

    let legacy = managed(
        &app,
        write_memory("memory-legacy-create", "memory-legacy", None, "legacy"),
        StatusCode::CREATED,
    )
    .await;
    let legacy_record = db.test_integration_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());
    assert!(legacy_record.supported_format_pair());

    let (changed_rule, changed_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "memory.changed".into(),
        }],
        Action::RouteOutbox {
            route: "memory-change-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "memory-change-event", &changed_rule)
        .unwrap();
    let created = managed(
        &app,
        write_memory("memory-event-create", "memory-event", None, "created"),
        StatusCode::CREATED,
    )
    .await;
    let record = db.test_integration_record(created.commit_seq).unwrap();
    assert_eq!(record.format_version, 8);
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: changed_stamp,
            route: Some("memory-change-index".into()),
        })
    );
    db.test_validate_event_hook_record(&record).unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = record.clone();
    wrong_route
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("forged".into());
    let mut wrong_stamp = record.clone();
    wrong_stamp
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .stamp
        .digest[0] ^= 1;
    let mut wrong_event = record.clone();
    wrong_event.outbox.as_mut().unwrap().event_type = "memory.deleted".into();
    let mut wrong_tenant = record.clone();
    wrong_tenant.outbox.as_mut().unwrap().tenant_id = "tenant-b".into();
    let mut wrong_time = record.clone();
    wrong_time.outbox.as_mut().unwrap().created_at += 1;
    let mut wrong_sequence = record.clone();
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
    let mut missing = record.clone();
    missing.outbox.as_mut().unwrap().hook = None;
    assert!(!missing.supported_format_pair());
    let encoded = serde_json::to_vec(&DurableRecord::Integration(Box::new(missing))).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err());
    for format_version in [1, 2, 3, 4, 5, 6, 7, 9] {
        let mut wrong_format = record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut top_level_hook = record.clone();
    top_level_hook.hook_stamp = Some(changed_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: changed_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-eight-operation".into(),
        acknowledged_seq: 0,
    };
    assert!(!wrong_operation.supported_format_pair());
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(wrong_operation))).unwrap();
    assert!(crate::security_wire::preflight(&encoded).is_err());

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        2,
        Some(changed_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "tenant-a".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-memory-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "memory-subject-event", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = managed(
        &app,
        write_memory("memory-event-create", "memory-event", None, "drift"),
        StatusCode::CREATED,
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, created.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let updated = managed(
        &app,
        write_memory("memory-event-update", "memory-event", Some(1), "updated"),
        StatusCode::CREATED,
    )
    .await;
    let update_record = db.test_integration_record(updated.commit_seq).unwrap();
    assert_eq!(update_record.format_version, 8);
    assert_eq!(
        update_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (deleted_rule, deleted_stamp) = signed_event_rule(
        &key,
        3,
        Some(subject_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "memory.deleted".into(),
        }],
        Action::RouteOutbox {
            route: "memory-delete-index".into(),
        },
    );
    db.publish_hook_rule(&admin, "memory-delete-event", &deleted_rule)
        .unwrap();
    let deleted = managed(
        &app,
        delete_memory("memory-event-delete", "memory-event", 2),
        StatusCode::OK,
    )
    .await;
    let delete_record = db.test_integration_record(deleted.commit_seq).unwrap();
    assert_eq!(delete_record.format_version, 8);
    assert_eq!(
        delete_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: deleted_stamp,
            route: Some("memory-delete-index".into()),
        })
    );
    let encoded = serde_json::to_vec(&DurableRecord::Integration(Box::new(delete_record))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();

    let revoke_target = managed(
        &app,
        write_memory(
            "memory-revoke-create",
            "memory-revoke",
            None,
            "before revoke",
        ),
        StatusCode::CREATED,
    )
    .await;
    let (revoke, _) = signed_event_rule(&key, 4, Some(deleted_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "memory-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_memory = db
        .memories("tenant-a", None)
        .unwrap()
        .into_iter()
        .find(|memory| memory.id == "memory-revoke")
        .unwrap();
    let rejected = app
        .clone()
        .oneshot(write_memory(
            "memory-revoke-update",
            "memory-revoke",
            Some(1),
            "must not commit",
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    let after_revoke = db.metrics().unwrap();
    assert_eq!(after_revoke.commit_seq, before_revoke.commit_seq);
    assert_eq!(
        after_revoke.memory_expiration_entries,
        before_revoke.memory_expiration_entries
    );
    assert_eq!(
        db.memories("tenant-a", None)
            .unwrap()
            .into_iter()
            .find(|memory| memory.id == "memory-revoke")
            .unwrap(),
        before_memory
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "memory-event-reader",
            Some(publication.commit_seq),
            64,
        )
        .unwrap();
    for (commit_seq, event_type) in [
        (created.commit_seq, "memory.changed"),
        (updated.commit_seq, "memory.changed"),
        (deleted.commit_seq, "memory.deleted"),
        (revoke_target.commit_seq, "memory.changed"),
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == commit_seq && event.event_type == event_type
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("memory-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
