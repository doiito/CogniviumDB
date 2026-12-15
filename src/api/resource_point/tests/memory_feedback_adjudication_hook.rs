use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::{MemoryFeedbackPrincipal, ObjectPolicyPrincipal};
use crate::model::{
    AuditHookTag, DurableRecord, IntegrationOperation, MemoryFeedbackActorKind,
    MemoryFeedbackAdjudicationSearchRequest, MemoryFeedbackSignal, MemoryFeedbackTarget,
    MemoryFeedbackWriteRequest, MemoryKind, MemoryWriteRequest, OutboxHookRoute,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn adjudication_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "feedback-manager-a=tenant-a|subject=manager-a|allow=memory.manage|policy_generation=7,feedback-manager-b=tenant-a|subject=manager-b|allow=memory.manage|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn source(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "feedback-adjudication-event-agent".into(),
        content: serde_json::json!({"source": id}),
        text: format!("feedback adjudication source {id}"),
        source_digest: Some("sha256:feedback-adjudication-event-source".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn create_feedback(db: &Database, id: &str) -> ManagedWriteResponse {
    db.upsert_memory("tenant-a", id, &source(id)).unwrap();
    let actor = format!("actor-{id}");
    db.record_memory_feedback(
        "tenant-a",
        &format!("{id}-feedback"),
        &MemoryFeedbackWriteRequest {
            target: MemoryFeedbackTarget::Memory {
                memory_id: id.into(),
                version: 1,
            },
            actor_kind: MemoryFeedbackActorKind::User,
            signal: MemoryFeedbackSignal::Helpful,
            reason: format!("feedback for {id}"),
            evidence_ids: Vec::new(),
            execution_receipt_id: None,
        },
        &MemoryFeedbackPrincipal::authenticated(&actor, 7, [51; 32]).unwrap(),
    )
    .unwrap()
}

fn adjudication_body(feedback: &ManagedWriteResponse, reason: &str) -> serde_json::Value {
    serde_json::json!({
        "disposition": "invalidated",
        "expected_revision": 0,
        "expected_revision_commit_seq": feedback.commit_seq,
        "reason": reason,
        "evidence_ids": [],
        "deadline_ms": 5000
    })
}

fn adjudication_request(
    feedback_id: &str,
    key: &str,
    token: &str,
    body: &serde_json::Value,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!("/v1/memory-feedback/{feedback_id}/adjudications"))
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn adjudicate(
    app: &Router,
    feedback_id: &str,
    key: &str,
    token: &str,
    body: &serde_json::Value,
    status: StatusCode,
) -> Option<ManagedWriteResponse> {
    let response = app
        .clone()
        .oneshot(adjudication_request(feedback_id, key, token, body))
        .await
        .unwrap();
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        actual,
        status,
        "unexpected feedback adjudication response: {}",
        String::from_utf8_lossy(&bytes)
    );
    (status == StatusCode::CREATED).then(|| serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn authenticated_feedback_adjudication_routes_one_signed_event_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[90; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    let legacy_feedback = create_feedback(&db, "adjudication-legacy-target");
    let routed_feedback = create_feedback(&db, "adjudication-routed-target");
    let no_match_feedback = create_feedback(&db, "adjudication-no-match-target");
    let rejected_feedback = create_feedback(&db, "adjudication-rejected-target");
    let app = adjudication_app(db.clone());

    let legacy_body = adjudication_body(&legacy_feedback, "legacy adjudication");
    let legacy = adjudicate(
        &app,
        &legacy_feedback.id,
        "adjudication-legacy",
        "feedback-manager-a",
        &legacy_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let legacy_record = db.test_integration_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.request_digest.is_some());
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());
    assert!(legacy_record.supported_format_pair());
    db.test_validate_memory_feedback_adjudication_envelope(&legacy_record)
        .unwrap();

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
            equals: "memory.feedback.adjudicated".into(),
        }],
        Action::RouteOutbox {
            route: "memory-feedback-review-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "feedback-adjudication-event-rule", &route_rule)
        .unwrap();
    let routed_body = adjudication_body(&routed_feedback, "routed adjudication");
    let routed = adjudicate(
        &app,
        &routed_feedback.id,
        "adjudication-routed",
        "feedback-manager-a",
        &routed_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let record = db.test_integration_record(routed.commit_seq).unwrap();
    assert_eq!(record.format_version, 11);
    assert!(record.request_digest.is_some());
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("memory-feedback-review-index".into()),
        })
    );
    db.test_validate_memory_feedback_adjudication_envelope(&record)
        .unwrap();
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
    wrong_event.outbox.as_mut().unwrap().event_type = "memory.feedback.recorded".into();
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
    let mut missing_proof = record.clone();
    missing_proof.outbox.as_mut().unwrap().hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=10 {
        let mut wrong_format = record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = record.clone();
    future_format.format_version = 12;
    assert!(!future_format.supported_format_pair());
    let mut missing_digest = record.clone();
    missing_digest.request_digest = None;
    assert!(!missing_digest.supported_format_pair());
    let mut invalid_digest = record.clone();
    invalid_digest.request_digest = Some("gg".repeat(32));
    assert!(invalid_digest.supported_format_pair());
    assert!(
        db.test_validate_memory_feedback_adjudication_envelope(&invalid_digest)
            .is_err()
    );
    let mut top_level_hook = record.clone();
    top_level_hook.hook_stamp = Some(route_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: route_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-eleven-operation".into(),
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
            equals: "manager-a".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-adjudication-reviewer".into(),
        },
    );
    db.publish_hook_rule(&admin, "feedback-adjudication-subject-rule", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = adjudicate(
        &app,
        &routed_feedback.id,
        "adjudication-routed",
        "feedback-manager-a",
        &routed_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let no_match_body = adjudication_body(&no_match_feedback, "no-match adjudication");
    let no_match = adjudicate(
        &app,
        &no_match_feedback.id,
        "adjudication-no-match",
        "feedback-manager-b",
        &no_match_body,
        StatusCode::CREATED,
    )
    .await
    .unwrap();
    let no_match_record = db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 11);
    assert_eq!(
        no_match_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "feedback-adjudication-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap();
    let before_state = serde_json::to_vec(
        &db.memory_feedback_adjudication("tenant-a", &rejected_feedback.id)
            .unwrap(),
    )
    .unwrap();
    let before_history = serde_json::to_vec(
        &db.search_memory_feedback_adjudications(
            "tenant-a",
            &rejected_feedback.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 10,
                deadline_ms: 1_000,
            },
        )
        .unwrap(),
    )
    .unwrap();
    let rejected_body = adjudication_body(&rejected_feedback, "rejected adjudication");
    assert!(
        adjudicate(
            &app,
            &rejected_feedback.id,
            "adjudication-rejected",
            "feedback-manager-b",
            &rejected_body,
            StatusCode::FORBIDDEN,
        )
        .await
        .is_none()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(
        serde_json::to_vec(
            &db.memory_feedback_adjudication("tenant-a", &rejected_feedback.id)
                .unwrap()
        )
        .unwrap(),
        before_state
    );
    assert_eq!(
        serde_json::to_vec(
            &db.search_memory_feedback_adjudications(
                "tenant-a",
                &rejected_feedback.id,
                &MemoryFeedbackAdjudicationSearchRequest {
                    after: None,
                    limit: 10,
                    deadline_ms: 1_000,
                },
            )
            .unwrap()
        )
        .unwrap(),
        before_history
    );
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "feedback-adjudication-event-reader",
            Some(publication.commit_seq),
            128,
        )
        .unwrap();
    for sequence in [routed.commit_seq, no_match.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == sequence
                        && event.event_type == "memory.feedback.adjudicated"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent
        .path()
        .join("memory-feedback-adjudication-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
