use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, DurableRecord, IntegrationOperation, MemoryFeedbackSearchRequest,
    MemoryFeedbackTarget, MemoryKind, MemoryWriteRequest, OutboxHookRoute,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn feedback_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "feedback-writer-a=tenant-a|subject=alice|allow=memory.write|policy_generation=7,feedback-writer-b=tenant-a|subject=carol|allow=memory.write|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn source(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "feedback-event-agent".into(),
        content: serde_json::json!({"source": id}),
        text: format!("feedback source {id}"),
        source_digest: Some("sha256:feedback-event-source".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn feedback_body(memory_id: &str, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "target": {
            "target_type": "memory",
            "memory_id": memory_id,
            "version": 1
        },
        "actor_kind": "user",
        "signal": "helpful",
        "reason": reason,
        "evidence_ids": []
    })
}

fn feedback_request(key: &str, token: &str, body: &serde_json::Value) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/memory-feedback")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn record_feedback(
    app: &Router,
    key: &str,
    token: &str,
    body: &serde_json::Value,
    status: StatusCode,
) -> Option<ManagedWriteResponse> {
    let response = app
        .clone()
        .oneshot(feedback_request(key, token, body))
        .await
        .unwrap();
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        actual,
        status,
        "unexpected feedback response: {}",
        String::from_utf8_lossy(&bytes)
    );
    (status == StatusCode::CREATED).then(|| serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn authenticated_memory_feedback_routes_one_signed_event_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[88; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    for id in [
        "feedback-legacy-target",
        "feedback-routed-target",
        "feedback-no-match-target",
        "feedback-rejected-target",
    ] {
        db.upsert_memory("tenant-a", id, &source(id)).unwrap();
    }
    let app = feedback_app(db.clone());
    let legacy_body = feedback_body("feedback-legacy-target", "legacy feedback");
    let legacy = record_feedback(
        &app,
        "feedback-legacy",
        "feedback-writer-a",
        &legacy_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let legacy_record = db.test_integration_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());
    assert!(legacy_record.supported_format_pair());

    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [44; 32],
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
            equals: "memory.feedback.recorded".into(),
        }],
        Action::RouteOutbox {
            route: "memory-feedback-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "feedback-event-rule", &route_rule)
        .unwrap();
    let routed_body = feedback_body("feedback-routed-target", "routed feedback");
    let routed = record_feedback(
        &app,
        "feedback-routed",
        "feedback-writer-a",
        &routed_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let record = db.test_integration_record(routed.commit_seq).unwrap();
    assert_eq!(record.format_version, 10);
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("memory-feedback-index".into()),
        })
    );
    db.test_validate_memory_feedback_envelope(&record).unwrap();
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
    wrong_event.outbox.as_mut().unwrap().event_type = "memory.consolidated".into();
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
    for format_version in [1, 2, 3, 4, 5, 6, 7, 8, 9, 11] {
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
        db.test_validate_memory_feedback_envelope(&request_digest)
            .is_err()
    );
    let mut wrong_operation = record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-ten-operation".into(),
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
            equals: "alice".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-feedback-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "feedback-subject-rule", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = record_feedback(
        &app,
        "feedback-routed",
        "feedback-writer-a",
        &routed_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let no_match_body = feedback_body("feedback-no-match-target", "no-match feedback");
    let no_match = record_feedback(
        &app,
        "feedback-no-match",
        "feedback-writer-b",
        &no_match_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let no_match_record = db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 10);
    assert_eq!(
        no_match_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "feedback-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap();
    let rejected_target = MemoryFeedbackTarget::Memory {
        memory_id: "feedback-rejected-target".into(),
        version: 1,
    };
    let before_records = db
        .search_memory_feedback(
            "tenant-a",
            &MemoryFeedbackSearchRequest {
                target: rejected_target.clone(),
                after: None,
                limit: 10,
                deadline_ms: 1_000,
            },
        )
        .unwrap()
        .records;
    let rejected_body = feedback_body("feedback-rejected-target", "rejected feedback");
    assert!(
        record_feedback(
            &app,
            "feedback-rejected",
            "feedback-writer-b",
            &rejected_body,
            StatusCode::FORBIDDEN,
        )
        .await
        .is_none()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(
        db.search_memory_feedback(
            "tenant-a",
            &MemoryFeedbackSearchRequest {
                target: rejected_target,
                after: None,
                limit: 10,
                deadline_ms: 1_000,
            },
        )
        .unwrap()
        .records,
        before_records
    );
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "feedback-event-reader",
            Some(publication.commit_seq),
            128,
        )
        .unwrap();
    for sequence in [routed.commit_seq, no_match.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == sequence && event.event_type == "memory.feedback.recorded"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("memory-feedback-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
