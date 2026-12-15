use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, ClaimStatus, DurableRecord, ManagementOperation, ManagementResponse,
    OutboxHookRoute, ShapeSetActivationRequest, ShapeSetRegistrationRequest,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn schema_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "schema-a=tenant-a|subject=schema-a|allow=schema.manage+schema.read|policy_generation=7,schema-b=tenant-a|subject=schema-b|allow=schema.manage+schema.read|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn registration(actor: &str) -> ShapeSetRegistrationRequest {
    ShapeSetRegistrationRequest {
        shape_set_id: "service-contract".into(),
        document: serde_json::json!({
            "shapes": [{
                "shape_id": "service-entity",
                "target": "entity",
                "properties": [{
                    "path": "state",
                    "min_count": 1,
                    "max_count": 1,
                    "datatype": "string"
                }]
            }]
        }),
        actor: actor.into(),
        deadline_ms: 30_000,
    }
}

fn registration_request(
    key: &str,
    token: &str,
    request: &ShapeSetRegistrationRequest,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/schema/shapes")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(request).unwrap()))
        .unwrap()
}

fn activation_request(
    key: &str,
    token: &str,
    request: &ShapeSetActivationRequest,
) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/schema/shapes/service-contract/activate")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(request).unwrap()))
        .unwrap()
}

async fn register(
    app: &Router,
    key: &str,
    token: &str,
    request: &ShapeSetRegistrationRequest,
) -> ManagementResponse {
    let response = app
        .clone()
        .oneshot(registration_request(key, token, request))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected ShapeSet registration response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn activate_shape_set(
    app: &Router,
    key: &str,
    token: &str,
    request: &ShapeSetActivationRequest,
) -> ManagementResponse {
    let response = app
        .clone()
        .oneshot(activation_request(key, token, request))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected ShapeSet activation response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_shape_set_lifecycle_routes_signed_events_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[98; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    let app = schema_app(db.clone());
    let request = registration("request-body-actor");

    let legacy_registration = register(&app, "shape-event-register-1", "schema-a", &request).await;
    let legacy_registration_record = db
        .test_management_record(legacy_registration.commit_seq)
        .unwrap();
    assert_eq!(legacy_registration_record.format_version, 1);
    assert!(legacy_registration_record.outbox.hook.is_none());
    db.test_validate_shape_set_registration_record(&legacy_registration_record)
        .unwrap();
    let legacy_activation = activate_shape_set(
        &app,
        "shape-event-activate-1",
        "schema-a",
        &ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "request-body-actor".into(),
            deadline_ms: 30_000,
        },
    )
    .await;
    let legacy_activation_record = db
        .test_management_record(legacy_activation.commit_seq)
        .unwrap();
    assert_eq!(legacy_activation_record.format_version, 1);
    assert!(legacy_activation_record.outbox.hook.is_none());
    db.test_validate_shape_set_activation_record(&legacy_activation_record)
        .unwrap();

    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [46; 32],
        ObjectPolicyRequestScope {
            agent: None,
            purpose: None,
            workspace: None,
        },
    )
    .unwrap();
    let (registration_rule, registration_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "shape_set.registered".into(),
        }],
        Action::RouteOutbox {
            route: "shape-set-catalog-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "shape-event-register-rule", &registration_rule)
        .unwrap();

    let routed_registration = register(&app, "shape-event-register-2", "schema-a", &request).await;
    let registration_record = db
        .test_management_record(routed_registration.commit_seq)
        .unwrap();
    assert_eq!(registration_record.format_version, 7);
    assert_eq!(
        registration_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: registration_stamp,
            route: Some("shape-set-catalog-index".into()),
        })
    );
    assert!(registration_record.supported_format_pair());
    db.test_validate_shape_set_registration_record(&registration_record)
        .unwrap();
    db.test_validate_management_event_record(&registration_record)
        .unwrap();
    let encoded = serde_json::to_vec(&DurableRecord::Management(Box::new(
        registration_record.clone(),
    )))
    .unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let (activation_rule, activation_stamp) = signed_event_rule(
        &key,
        2,
        Some(registration_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "shape_set.activated".into(),
        }],
        Action::RouteOutbox {
            route: "shape-set-active-index".into(),
        },
    );
    db.publish_hook_rule(&admin, "shape-event-activate-rule", &activation_rule)
        .unwrap();
    let routed_activation = activate_shape_set(
        &app,
        "shape-event-activate-2",
        "schema-a",
        &ShapeSetActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
            actor: "request-body-actor".into(),
            deadline_ms: 30_000,
        },
    )
    .await;
    let activation_record = db
        .test_management_record(routed_activation.commit_seq)
        .unwrap();
    assert_eq!(activation_record.format_version, 7);
    assert_eq!(
        activation_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: activation_stamp,
            route: Some("shape-set-active-index".into()),
        })
    );
    assert!(activation_record.supported_format_pair());
    db.test_validate_shape_set_activation_record(&activation_record)
        .unwrap();
    db.test_validate_management_event_record(&activation_record)
        .unwrap();

    let mut invalid_records = Vec::new();
    let mut wrong_route = registration_record.clone();
    wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged".into());
    invalid_records.push(wrong_route);
    let mut wrong_stamp = registration_record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    invalid_records.push(wrong_stamp);
    let mut wrong_event = registration_record.clone();
    wrong_event.outbox.event_type = "shape_set.activated".into();
    invalid_records.push(wrong_event);
    let mut wrong_tenant = registration_record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    invalid_records.push(wrong_tenant);
    let mut wrong_time = registration_record.clone();
    wrong_time.outbox.created_at += 1;
    invalid_records.push(wrong_time);
    let mut wrong_sequence = registration_record.clone();
    wrong_sequence.outbox.commit_seq += 1;
    invalid_records.push(wrong_sequence);
    for invalid in invalid_records {
        assert!(db.test_validate_management_event_record(&invalid).is_err());
    }
    let mut wrong_registration_aggregate = registration_record.clone();
    wrong_registration_aggregate.outbox.aggregate_id = "forged-shape-set".into();
    assert!(
        db.test_validate_shape_set_registration_record(&wrong_registration_aggregate)
            .is_err()
    );
    let mut wrong_activation_aggregate = activation_record.clone();
    wrong_activation_aggregate.outbox.aggregate_id = "forged-shape-set".into();
    assert!(
        db.test_validate_shape_set_activation_record(&wrong_activation_aggregate)
            .is_err()
    );
    let mut missing_proof = registration_record.clone();
    missing_proof.outbox.hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=6 {
        let mut wrong_format = registration_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = registration_record.clone();
    future_format.format_version = 8;
    assert!(!future_format.supported_format_pair());
    let mut audit_hook = registration_record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: registration_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = registration_record.clone();
    wrong_operation.operation = ManagementOperation::ClaimTransition {
        claim_id: "wrong-format-owner".into(),
        expected_system_from: 1,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        reason: "wrong format owner".into(),
    };
    assert!(!wrong_operation.supported_format_pair());
    let encoded =
        serde_json::to_vec(&DurableRecord::Management(Box::new(wrong_operation))).unwrap();
    assert!(crate::security_wire::preflight(&encoded).is_err());

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        3,
        Some(activation_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-body-actor".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-shape-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "shape-event-subject-rule", &subject_rule)
        .unwrap();
    let replay_head = db.metrics().unwrap().commit_seq;
    let replay = register(&app, "shape-event-register-2", "schema-b", &request).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed_registration.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, replay_head);

    let no_match = register(&app, "shape-event-register-3", "schema-a", &request).await;
    let no_match_record = db.test_management_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 7);
    assert_eq!(
        no_match_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 4, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "shape-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_shapes = serde_json::to_vec(&db.shape_sets("tenant-a").unwrap()).unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap();
    let rejected = app
        .clone()
        .oneshot(activation_request(
            "shape-event-activate-3",
            "schema-a",
            &ShapeSetActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
                actor: "request-body-actor".into(),
                deadline_ms: 30_000,
            },
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(
        serde_json::to_vec(&db.shape_sets("tenant-a").unwrap()).unwrap(),
        before_shapes
    );
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "shape-event-reader",
            Some(publication.commit_seq),
            256,
        )
        .unwrap();
    for (sequence, event_type) in [
        (routed_registration.commit_seq, "shape_set.registered"),
        (routed_activation.commit_seq, "shape_set.activated"),
        (no_match.commit_seq, "shape_set.registered"),
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.commit_seq == sequence && event.event_type == event_type)
                .count(),
            1
        );
    }
    assert_eq!(
        db.shape_sets("tenant-a")
            .unwrap()
            .iter()
            .find(|shape| shape.active)
            .map(|shape| shape.generation),
        Some(2)
    );
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("shape-event-backup");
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
            .shape_sets("tenant-a")
            .unwrap()
            .iter()
            .find(|shape| shape.active)
            .map(|shape| shape.generation),
        Some(2)
    );
}
