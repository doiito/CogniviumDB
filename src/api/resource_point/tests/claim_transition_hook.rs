use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest, IngestResponse, ManagementResponse},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};

pub(super) fn signed_event_rule(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    clauses: Vec<Clause>,
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::Event,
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
                key_id: "claim-event-key".into(),
                stage: Stage::Event,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

pub(super) fn knowledge_app(fixture: &Fixture) -> axum::Router {
    router(
        fixture.db.clone(),
        ApiKeys::parse(
            "claim-writer=tenant-a|subject=authenticated-writer|allow=knowledge.write|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

pub(super) fn ingest(key: &str, subject: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/external-observations")
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "subject": subject,
                "predicate": "supports",
                "object": {"type": "string", "value": "durable"},
                "confidence": 0.99,
                "evidence": {
                    "artifact_uri": format!("urn:claim-event:{subject}"),
                    "content_hash": format!("sha256:claim-event:{subject}"),
                    "locator": "line:1",
                    "trust": 0.99
                }
            })
            .to_string(),
        ))
        .unwrap()
}

fn transition(key: &str, claim_id: &str, expected: u64, actor: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!("/v1/knowledge/claims/{claim_id}/transitions"))
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "expected_system_from": expected,
                "new_status": "contested",
                "actor": actor,
                "reason": "manual claim review"
            })
            .to_string(),
        ))
        .unwrap()
}

pub(super) async fn json<T: serde::de::DeserializeOwned>(response: Response) -> T {
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_claim_transition_routes_event_without_trusting_request_actor() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[74; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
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
    let (route, first_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "claim.transitioned".into(),
        }],
        Action::RouteOutbox {
            route: "claim-index".into(),
        },
    );
    let publication = fixture
        .db
        .publish_hook_rule(&admin, "claim-event-route", &route)
        .unwrap();

    let created_response = knowledge_app(&fixture)
        .oneshot(ingest("claim-event-create-a", "entity:claim-a"))
        .await
        .unwrap();
    assert_eq!(created_response.status(), StatusCode::CREATED);
    let created: IngestResponse = json(created_response).await;
    let claim_id = created.claim_ids[0].clone();
    let transitioned_response = knowledge_app(&fixture)
        .oneshot(transition(
            "claim-event-transition-a",
            &claim_id,
            created.commit_seq,
            "request-body-actor",
        ))
        .await
        .unwrap();
    assert_eq!(transitioned_response.status(), StatusCode::OK);
    let transitioned: ManagementResponse = json(transitioned_response).await;
    let record = fixture
        .db
        .test_management_record(transitioned.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 2);
    assert!(record.supported_format_pair());
    assert_eq!(
        record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: first_stamp,
            route: Some("claim-index".into()),
        }
    );
    fixture
        .db
        .test_validate_management_event_record(&record)
        .unwrap();
    let encoded = serde_json::to_vec(&DurableRecord::Management(Box::new(record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );
    let mut wrong_route = record.clone();
    wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged-route".into());
    assert!(
        fixture
            .db
            .test_validate_management_event_record(&wrong_route)
            .is_err()
    );
    let mut wrong_stamp = record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    let mut wrong_event = record.clone();
    wrong_event.outbox.event_type = "claim.tampered".into();
    let mut wrong_tenant = record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    let mut wrong_time = record.clone();
    wrong_time.outbox.created_at += 1;
    for invalid in [wrong_stamp, wrong_event, wrong_tenant, wrong_time] {
        assert!(
            fixture
                .db
                .test_validate_management_event_record(&invalid)
                .is_err()
        );
    }
    let mut missing_hook = record.clone();
    missing_hook.outbox.hook = None;
    assert!(!missing_hook.supported_format_pair());
    let encoded = serde_json::to_vec(&DurableRecord::Management(Box::new(missing_hook))).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err());
    let mut legacy_with_hook = record.clone();
    legacy_with_hook.format_version = 1;
    assert!(!legacy_with_hook.supported_format_pair());

    let events = fixture
        .db
        .outbox_for_consumer(
            "tenant-a",
            "claim-event-reader",
            Some(publication.commit_seq),
            16,
        )
        .unwrap();
    assert!(events.iter().any(|event| {
        event.commit_seq == transitioned.commit_seq
            && event.hook.as_ref().and_then(|hook| hook.route.as_deref()) == Some("claim-index")
    }));

    let (subject_only, second_stamp) = signed_event_rule(
        &key,
        2,
        Some(first_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-body-actor".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-actor-route".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "claim-event-subject", &subject_only)
        .unwrap();
    let replay_response = knowledge_app(&fixture)
        .oneshot(transition(
            "claim-event-transition-a",
            &claim_id,
            created.commit_seq,
            "request-body-actor",
        ))
        .await
        .unwrap();
    assert_eq!(replay_response.status(), StatusCode::OK);
    let replay: ManagementResponse = json(replay_response).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, transitioned.commit_seq);

    let second_created: IngestResponse = json(
        knowledge_app(&fixture)
            .oneshot(ingest("claim-event-create-b", "entity:claim-b"))
            .await
            .unwrap(),
    )
    .await;
    let second_transition: ManagementResponse = json(
        knowledge_app(&fixture)
            .oneshot(transition(
                "claim-event-transition-b",
                &second_created.claim_ids[0],
                second_created.commit_seq,
                "request-body-actor",
            ))
            .await
            .unwrap(),
    )
    .await;
    let second_record = fixture
        .db
        .test_management_record(second_transition.commit_seq)
        .unwrap();
    assert_eq!(
        second_record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: second_stamp,
            route: None,
        }
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(second_stamp), Vec::new(), Action::Revoke);
    fixture
        .db
        .publish_hook_rule(&admin, "claim-event-revoke", &revoke)
        .unwrap();
    let third_created: IngestResponse = json(
        knowledge_app(&fixture)
            .oneshot(ingest("claim-event-create-c", "entity:claim-c"))
            .await
            .unwrap(),
    )
    .await;
    let before = fixture.db.metrics().unwrap().commit_seq;
    let rejected = knowledge_app(&fixture)
        .oneshot(transition(
            "claim-event-transition-c",
            &third_created.claim_ids[0],
            third_created.commit_seq,
            "request-body-actor",
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);

    fixture.db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("claim-event-backup");
    fixture.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        fixture.db.metrics().unwrap().commit_seq
    );
}
