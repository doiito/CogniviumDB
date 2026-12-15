use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::{MemoryFeedbackPrincipal, ObjectPolicyPrincipal};
use crate::model::{
    AuditHookTag, DurableRecord, IntegrationOperation, MemoryFeedbackActorKind,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind,
    MemoryWriteRequest, OutboxHookRoute,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn consolidation_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "memory-manager=tenant-a|subject=manager|allow=memory.manage|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn source(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "consolidation-event-agent".into(),
        content: serde_json::json!({"source": id}),
        text: format!("source {id}"),
        source_digest: Some("sha256:consolidation-event-source".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn consolidation_body(id: &str) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "mode": "derive_lesson",
        "source_memories": [
            {"memory_id": "consolidation-source-two", "version": 1},
            {"memory_id": "consolidation-source-one", "version": 1}
        ],
        "agent_id": "consolidation-event-agent",
        "content": {"lesson": id},
        "text": format!("derived {id}"),
        "event_time": 200,
        "deadline_ms": 5_000
    })
}

fn consolidate_request(key: &str, body: &serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/memory-consolidations")
        .header("authorization", "Bearer memory-manager")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn consolidate(
    app: &Router,
    key: &str,
    body: &serde_json::Value,
    status: StatusCode,
) -> Option<ManagedWriteResponse> {
    let response = app
        .clone()
        .oneshot(consolidate_request(key, body))
        .await
        .unwrap();
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        actual,
        status,
        "unexpected consolidation response: {}",
        String::from_utf8_lossy(&bytes)
    );
    (status == StatusCode::CREATED).then(|| serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn authenticated_consolidation_routes_one_signed_event_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[86; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    for (key, id) in [
        ("consolidation-source-one", "consolidation-source-one"),
        ("consolidation-source-two", "consolidation-source-two"),
    ] {
        db.upsert_memory("tenant-a", key, &source(id)).unwrap();
    }
    let ordinary = MemoryFeedbackPrincipal::authenticated("reviewer", 3, [41; 32]).unwrap();
    db.record_memory_feedback(
        "tenant-a",
        "consolidation-event-feedback",
        &MemoryFeedbackWriteRequest {
            target: MemoryFeedbackTarget::Memory {
                memory_id: "consolidation-source-one".into(),
                version: 1,
            },
            actor_kind: MemoryFeedbackActorKind::User,
            signal: MemoryFeedbackSignal::Helpful,
            reason: "independent validation".into(),
            evidence_ids: Vec::new(),
            execution_receipt_id: None,
        },
        &ordinary,
    )
    .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager", 7, [42; 32]).unwrap();
    let legacy_request: crate::model::MemoryConsolidationRequest =
        serde_json::from_value(consolidation_body("legacy-consolidation-target")).unwrap();
    let legacy = db
        .consolidate_memory(
            "tenant-a",
            "legacy-consolidation",
            &legacy_request,
            &manager,
        )
        .unwrap();
    let legacy_record = db.test_integration_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());

    let app = consolidation_app(db.clone());
    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [43; 32],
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
            equals: "memory.consolidated".into(),
        }],
        Action::RouteOutbox {
            route: "memory-consolidation-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "consolidation-event-rule", &route_rule)
        .unwrap();
    let body = consolidation_body("routed-consolidation-target");
    let routed = consolidate(&app, "routed-consolidation", &body, StatusCode::CREATED)
        .await
        .unwrap();
    let record = db.test_integration_record(routed.commit_seq).unwrap();
    assert_eq!(record.format_version, 9);
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("memory-consolidation-index".into()),
        })
    );
    db.test_validate_consolidation_envelope(&record).unwrap();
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
    wrong_event.outbox.as_mut().unwrap().event_type = "memory.changed".into();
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
    for format_version in [1, 2, 3, 4, 5, 6, 7, 8, 10] {
        let mut wrong_format = record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut top_level_hook = record.clone();
    top_level_hook.hook_stamp = Some(route_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: route_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut request_digest = record.clone();
    request_digest.request_digest = Some("11".repeat(32));
    assert!(!request_digest.supported_format_pair());
    assert!(
        db.test_validate_consolidation_envelope(&request_digest)
            .is_err()
    );
    let mut wrong_operation = record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-nine-operation".into(),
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
            equals: "manager".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-consolidation-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "consolidation-subject-rule", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = consolidate(&app, "routed-consolidation", &body, StatusCode::CREATED)
        .await
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let no_match_body = consolidation_body("no-match-consolidation-target");
    let no_match = consolidate(
        &app,
        "no-match-consolidation",
        &no_match_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let no_match_record = db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 9);
    assert_eq!(
        no_match_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "consolidation-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_memories = db.memories("tenant-a", None).unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap();
    let rejected_body = consolidation_body("rejected-consolidation-target");
    assert!(
        consolidate(
            &app,
            "rejected-consolidation",
            &rejected_body,
            StatusCode::FORBIDDEN,
        )
        .await
        .is_none()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(db.memories("tenant-a", None).unwrap(), before_memories);
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "consolidation-event-reader",
            Some(publication.commit_seq),
            128,
        )
        .unwrap();
    for sequence in [routed.commit_seq, no_match.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == sequence && event.event_type == "memory.consolidated"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent
        .path()
        .join("memory-consolidation-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
