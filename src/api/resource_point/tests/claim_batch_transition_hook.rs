use super::claim_transition_hook::{ingest, json, knowledge_app, signed_event_rule};
use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{IngestResponse, ManagementResponse},
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn batch_transition(key: &str, claims: &[(&str, u64)], actor: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/claims/batch-transitions")
        .header("authorization", "Bearer claim-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "items": claims
                    .iter()
                    .map(|(claim_id, expected_system_from)| serde_json::json!({
                        "claim_id": claim_id,
                        "expected_system_from": expected_system_from
                    }))
                    .collect::<Vec<_>>(),
                "new_status": "rejected",
                "actor": actor,
                "reason": "atomic batch review"
            })
            .to_string(),
        ))
        .unwrap()
}

async fn create_pair(fixture: &Fixture, suffix: &str) -> [IngestResponse; 2] {
    let first: IngestResponse = json(
        knowledge_app(fixture)
            .oneshot(ingest(
                &format!("claim-batch-create-{suffix}-a"),
                &format!("entity:batch-{suffix}-a"),
            ))
            .await
            .unwrap(),
    )
    .await;
    let second: IngestResponse = json(
        knowledge_app(fixture)
            .oneshot(ingest(
                &format!("claim-batch-create-{suffix}-b"),
                &format!("entity:batch-{suffix}-b"),
            ))
            .await
            .unwrap(),
    )
    .await;
    [first, second]
}

fn claims(pair: &[IngestResponse; 2]) -> [(&str, u64); 2] {
    [
        (&pair[0].claim_ids[0], pair[0].commit_seq),
        (&pair[1].claim_ids[0], pair[1].commit_seq),
    ]
}

#[tokio::test]
async fn authenticated_claim_batch_routes_one_event_without_trusting_request_fields() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[76; 32]).unwrap();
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
            equals: "claim.batch_transitioned".into(),
        }],
        Action::RouteOutbox {
            route: "claim-batch-index".into(),
        },
    );
    let publication = fixture
        .db
        .publish_hook_rule(&admin, "claim-batch-event-route", &route)
        .unwrap();

    let first_pair = create_pair(&fixture, "route").await;
    let transitioned_response = knowledge_app(&fixture)
        .oneshot(batch_transition(
            "claim-batch-transition-route",
            &claims(&first_pair),
            "request-batch-actor",
        ))
        .await
        .unwrap();
    assert_eq!(transitioned_response.status(), StatusCode::OK);
    let transitioned: ManagementResponse = json(transitioned_response).await;
    let record = fixture
        .db
        .test_management_record(transitioned.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 3);
    assert!(record.supported_format_pair());
    assert_eq!(record.audit.object_ids.len(), 2);
    assert_eq!(
        record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: first_stamp,
            route: Some("claim-batch-index".into()),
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
    let mut wrong_stamp = record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    let mut wrong_event = record.clone();
    wrong_event.outbox.event_type = "claim.transitioned".into();
    let mut wrong_tenant = record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    let mut wrong_time = record.clone();
    wrong_time.outbox.created_at += 1;
    let mut wrong_sequence = record.clone();
    wrong_sequence.outbox.commit_seq += 1;
    for invalid in [
        wrong_route,
        wrong_stamp,
        wrong_event,
        wrong_tenant,
        wrong_time,
        wrong_sequence,
    ] {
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
    let mut single_version = record.clone();
    single_version.format_version = 2;
    assert!(!single_version.supported_format_pair());

    let events = fixture
        .db
        .outbox_for_consumer(
            "tenant-a",
            "claim-batch-event-reader",
            Some(publication.commit_seq),
            32,
        )
        .unwrap();
    let committed = events
        .iter()
        .filter(|event| event.commit_seq == transitioned.commit_seq)
        .collect::<Vec<_>>();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].event_type, "claim.batch_transitioned");
    assert_eq!(
        committed[0]
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("claim-batch-index")
    );

    let (subject_only, second_stamp) = signed_event_rule(
        &key,
        2,
        Some(first_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-batch-actor".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-batch-route".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "claim-batch-event-subject", &subject_only)
        .unwrap();
    let replay_response = knowledge_app(&fixture)
        .oneshot(batch_transition(
            "claim-batch-transition-route",
            &claims(&first_pair),
            "request-batch-actor",
        ))
        .await
        .unwrap();
    let replay: ManagementResponse = json(replay_response).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, transitioned.commit_seq);

    let second_pair = create_pair(&fixture, "no-match").await;
    let no_match: ManagementResponse = json(
        knowledge_app(&fixture)
            .oneshot(batch_transition(
                "claim-batch-transition-no-match",
                &claims(&second_pair),
                "request-batch-actor",
            ))
            .await
            .unwrap(),
    )
    .await;
    let no_match_record = fixture
        .db
        .test_management_record(no_match.commit_seq)
        .unwrap();
    assert_eq!(
        no_match_record.outbox.hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: second_stamp,
            route: None,
        }
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(second_stamp), Vec::new(), Action::Revoke);
    fixture
        .db
        .publish_hook_rule(&admin, "claim-batch-event-revoke", &revoke)
        .unwrap();
    let third_pair = create_pair(&fixture, "revoke").await;
    let before = fixture.db.metrics().unwrap().commit_seq;
    let rejected = knowledge_app(&fixture)
        .oneshot(batch_transition(
            "claim-batch-transition-revoke",
            &claims(&third_pair),
            "request-batch-actor",
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);

    fixture.db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("claim-batch-event-backup");
    fixture.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        fixture.db.metrics().unwrap().commit_seq
    );
}
