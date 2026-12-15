use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, ContextRegistrationRequest, DurableRecord, IntegrationOperation, OutboxHookRoute,
    SemanticDocumentWriteRequest,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn semantic_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "semantic-a=tenant-a|subject=semantic-a|allow=semantic.write+semantic.read|policy_generation=7,semantic-b=tenant-a|subject=semantic-b|allow=semantic.write+semantic.read|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn register_context(db: &Database) -> String {
    db.register_context(
        "tenant-a",
        "semantic-event-context-register",
        &ContextRegistrationRequest {
            context_id: "urn:cognivium:semantic-event-context:v1".into(),
            document: serde_json::json!({"@context": {"name": "urn:name"}}),
            actor: "schema-admin".into(),
            deadline_ms: 5_000,
        },
    )
    .unwrap()
    .resource_id
}

fn document(id: &str, context_hash: &str) -> SemanticDocumentWriteRequest {
    SemanticDocumentWriteRequest {
        id: Some(id.into()),
        context_hash: context_hash.into(),
        document: serde_json::json!({"@id": format!("urn:semantic-event:{id}"), "name": id}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 5_000,
    }
}

fn post(key: &str, token: &str, body: &SemanticDocumentWriteRequest) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/semantic/documents")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn create(
    app: &Router,
    key: &str,
    token: &str,
    body: &SemanticDocumentWriteRequest,
) -> ManagedWriteResponse {
    let response = app.clone().oneshot(post(key, token, body)).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected semantic response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_semantic_document_routes_one_signed_event_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[94; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    let context_hash = register_context(&db);
    let app = semantic_app(db.clone());

    let legacy_request = document("legacy-semantic", &context_hash);
    let legacy = create(
        &app,
        "legacy-semantic-create",
        "semantic-a",
        &legacy_request,
    )
    .await;
    let legacy_record = db.test_integration_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.request_digest.is_none());
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());
    assert!(legacy_record.supported_format_pair());
    db.test_validate_semantic_document_envelope(&legacy_record)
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
            equals: "semantic_document.changed".into(),
        }],
        Action::RouteOutbox {
            route: "semantic-change-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "semantic-event-rule", &route_rule)
        .unwrap();
    let routed_request = document("routed-semantic", &context_hash);
    let routed = create(
        &app,
        "routed-semantic-create",
        "semantic-a",
        &routed_request,
    )
    .await;
    let routed_record = db.test_integration_record(routed.commit_seq).unwrap();
    assert_eq!(routed_record.format_version, 13);
    assert_eq!(
        routed_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("semantic-change-index".into()),
        })
    );
    assert!(routed_record.supported_format_pair());
    db.test_validate_semantic_document_envelope(&routed_record)
        .unwrap();
    db.test_validate_event_hook_record(&routed_record).unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(routed_record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = routed_record.clone();
    wrong_route
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("forged".into());
    let mut wrong_stamp = routed_record.clone();
    wrong_stamp
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .stamp
        .digest[0] ^= 1;
    let mut wrong_event = routed_record.clone();
    wrong_event.outbox.as_mut().unwrap().event_type = "provenance.registered".into();
    let mut wrong_tenant = routed_record.clone();
    wrong_tenant.outbox.as_mut().unwrap().tenant_id = "tenant-b".into();
    let mut wrong_time = routed_record.clone();
    wrong_time.outbox.as_mut().unwrap().created_at += 1;
    let mut wrong_sequence = routed_record.clone();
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
    let mut wrong_aggregate = routed_record.clone();
    wrong_aggregate.outbox.as_mut().unwrap().aggregate_id = "forged-document".into();
    assert!(
        db.test_validate_semantic_document_envelope(&wrong_aggregate)
            .is_err()
    );
    let mut missing_proof = routed_record.clone();
    missing_proof.outbox.as_mut().unwrap().hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=12 {
        let mut wrong_format = routed_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = routed_record.clone();
    future_format.format_version = 14;
    assert!(!future_format.supported_format_pair());
    let mut digest = routed_record.clone();
    digest.request_digest = Some("11".repeat(32));
    assert!(!digest.supported_format_pair());
    let mut top_level_hook = routed_record.clone();
    top_level_hook.hook_stamp = Some(route_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = routed_record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: route_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = routed_record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-semantic-format-operation".into(),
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
            equals: "semantic-a".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-semantic-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "semantic-subject-rule", &subject_rule)
        .unwrap();
    let replay_head = db.metrics().unwrap().commit_seq;
    let replay = create(
        &app,
        "routed-semantic-create",
        "semantic-b",
        &routed_request,
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, replay_head);

    let no_match_request = document("no-match-semantic", &context_hash);
    let no_match = create(
        &app,
        "no-match-semantic-create",
        "semantic-a",
        &no_match_request,
    )
    .await;
    let no_match_record = db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 13);
    assert_eq!(
        no_match_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "semantic-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap();
    let rejected_request = document("rejected-semantic", &context_hash);
    let response = app
        .clone()
        .oneshot(post(
            "rejected-semantic-create",
            "semantic-b",
            &rejected_request,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert!(matches!(
        db.semantic_document("tenant-a", "rejected-semantic", None),
        Err(crate::Error::NotFound)
    ));
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "semantic-event-reader",
            Some(publication.commit_seq),
            256,
        )
        .unwrap();
    for sequence in [routed.commit_seq, no_match.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == sequence && event.event_type == "semantic_document.changed"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("semantic-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
    assert_eq!(
        recovered
            .semantic_document("tenant-a", "routed-semantic", None)
            .unwrap()
            .version,
        1
    );
}
