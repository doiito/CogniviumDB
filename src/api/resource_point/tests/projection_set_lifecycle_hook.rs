use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, ClaimStatus, DurableRecord, ManagementOperation, ManagementResponse,
    OutboxHookRoute, ProjectionSetActivationRequest, ProjectionSetBuildRequest,
    ProjectionSetRegistrationRequest,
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

fn registration(actor: &str) -> ProjectionSetRegistrationRequest {
    ProjectionSetRegistrationRequest {
        projection_set_id: "people-view".into(),
        document: serde_json::json!({"rules": [{
            "rule_id": "person-v1",
            "target_type": "urn:type:Person",
            "target_kind": "entity",
            "fields": [{
                "source": "@id",
                "target": "id",
                "datatype": "iri",
                "cardinality": "one",
                "required": true
            }]
        }]}),
        actor: actor.into(),
        deadline_ms: 30_000,
    }
}

fn request<T: serde::Serialize>(key: &str, token: &str, path: &str, body: &T) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn commit<T: serde::Serialize>(
    app: &Router,
    key: &str,
    token: &str,
    path: &str,
    body: &T,
    expected: StatusCode,
) -> ManagementResponse {
    let response = app
        .clone()
        .oneshot(request(key, token, path, body))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        expected,
        "unexpected ProjectionSet response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_projection_set_lifecycle_routes_signed_events_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[102; 32]).unwrap();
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
    let registration = registration("request-body-actor");
    let build = |generation| ProjectionSetBuildRequest {
        generation,
        actor: "request-body-actor".into(),
        deadline_ms: 30_000,
    };
    let activation = |generation, expected_active_generation| ProjectionSetActivationRequest {
        generation,
        expected_active_generation,
        actor: "request-body-actor".into(),
        deadline_ms: 30_000,
    };

    let legacy_registration = commit(
        &app,
        "projection-event-register-1",
        "schema-a",
        "/v1/schema/projections",
        &registration,
        StatusCode::CREATED,
    )
    .await;
    let legacy_registration_record = db
        .test_management_record(legacy_registration.commit_seq)
        .unwrap();
    assert_eq!(legacy_registration_record.format_version, 1);
    assert!(legacy_registration_record.outbox.hook.is_none());
    db.test_validate_projection_set_registration_record(&legacy_registration_record)
        .unwrap();
    let legacy_build = commit(
        &app,
        "projection-event-build-1",
        "schema-a",
        "/v1/schema/projections/people-view/build",
        &build(1),
        StatusCode::OK,
    )
    .await;
    let legacy_build_record = db.test_management_record(legacy_build.commit_seq).unwrap();
    assert_eq!(legacy_build_record.format_version, 1);
    assert!(legacy_build_record.outbox.hook.is_none());
    db.test_validate_projection_set_build_record(&legacy_build_record)
        .unwrap();
    let legacy_activation = commit(
        &app,
        "projection-event-activate-1",
        "schema-a",
        "/v1/schema/projections/people-view/activate",
        &activation(1, None),
        StatusCode::OK,
    )
    .await;
    let legacy_activation_record = db
        .test_management_record(legacy_activation.commit_seq)
        .unwrap();
    assert_eq!(legacy_activation_record.format_version, 1);
    assert!(legacy_activation_record.outbox.hook.is_none());
    db.test_validate_projection_set_activation_record(&legacy_activation_record)
        .unwrap();

    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [48; 32],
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
            equals: "projection_set.registered".into(),
        }],
        Action::RouteOutbox {
            route: "projection-catalog-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "projection-register-rule", &registration_rule)
        .unwrap();
    let routed_registration = commit(
        &app,
        "projection-event-register-2",
        "schema-a",
        "/v1/schema/projections",
        &registration,
        StatusCode::CREATED,
    )
    .await;
    let registration_record = db
        .test_management_record(routed_registration.commit_seq)
        .unwrap();
    assert_eq!(registration_record.format_version, 9);
    assert_eq!(
        registration_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: registration_stamp,
            route: Some("projection-catalog-index".into()),
        })
    );
    db.test_validate_projection_set_registration_record(&registration_record)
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

    let (build_rule, build_stamp) = signed_event_rule(
        &key,
        2,
        Some(registration_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "projection_set.built".into(),
        }],
        Action::RouteOutbox {
            route: "projection-build-index".into(),
        },
    );
    db.publish_hook_rule(&admin, "projection-build-rule", &build_rule)
        .unwrap();
    let routed_build = commit(
        &app,
        "projection-event-build-2",
        "schema-a",
        "/v1/schema/projections/people-view/build",
        &build(2),
        StatusCode::OK,
    )
    .await;
    let build_record = db.test_management_record(routed_build.commit_seq).unwrap();
    assert_eq!(
        build_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: build_stamp,
            route: Some("projection-build-index".into()),
        })
    );
    db.test_validate_projection_set_build_record(&build_record)
        .unwrap();
    db.test_validate_management_event_record(&build_record)
        .unwrap();

    let (activation_rule, activation_stamp) = signed_event_rule(
        &key,
        3,
        Some(build_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "projection_set.activated".into(),
        }],
        Action::RouteOutbox {
            route: "projection-active-index".into(),
        },
    );
    db.publish_hook_rule(&admin, "projection-activate-rule", &activation_rule)
        .unwrap();
    let routed_activation = commit(
        &app,
        "projection-event-activate-2",
        "schema-a",
        "/v1/schema/projections/people-view/activate",
        &activation(2, Some(1)),
        StatusCode::OK,
    )
    .await;
    let activation_record = db
        .test_management_record(routed_activation.commit_seq)
        .unwrap();
    assert_eq!(
        activation_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: activation_stamp,
            route: Some("projection-active-index".into()),
        })
    );
    db.test_validate_projection_set_activation_record(&activation_record)
        .unwrap();
    db.test_validate_management_event_record(&activation_record)
        .unwrap();

    for record in [&registration_record, &build_record, &activation_record] {
        assert_eq!(record.format_version, 9);
        assert!(record.supported_format_pair());
        let mut wrong_route = record.clone();
        wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged".into());
        assert!(
            db.test_validate_management_event_record(&wrong_route)
                .is_err()
        );
        let mut wrong_stamp = record.clone();
        wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
        assert!(
            db.test_validate_management_event_record(&wrong_stamp)
                .is_err()
        );
        let mut wrong_tenant = record.clone();
        wrong_tenant.outbox.tenant_id = "tenant-b".into();
        assert!(
            db.test_validate_management_event_record(&wrong_tenant)
                .is_err()
        );
        let mut wrong_time = record.clone();
        wrong_time.outbox.created_at += 1;
        assert!(
            db.test_validate_management_event_record(&wrong_time)
                .is_err()
        );
    }
    let mut missing_proof = registration_record.clone();
    missing_proof.outbox.hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=8 {
        let mut wrong_format = registration_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = registration_record.clone();
    future_format.format_version = 10;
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
    assert!(
        crate::security_wire::preflight(
            &serde_json::to_vec(&DurableRecord::Management(Box::new(wrong_operation))).unwrap()
        )
        .is_err()
    );

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        4,
        Some(activation_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-body-actor".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-projection-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "projection-subject-rule", &subject_rule)
        .unwrap();
    let replay_head = db.metrics().unwrap().commit_seq;
    let replay = commit(
        &app,
        "projection-event-register-2",
        "schema-b",
        "/v1/schema/projections",
        &registration,
        StatusCode::CREATED,
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed_registration.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, replay_head);
    let no_match = commit(
        &app,
        "projection-event-register-3",
        "schema-a",
        "/v1/schema/projections",
        &registration,
        StatusCode::CREATED,
    )
    .await;
    let no_match_record = db.test_management_record(no_match.commit_seq).unwrap();
    assert_eq!(
        no_match_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 5, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "projection-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_sets = serde_json::to_vec(&db.projection_sets("tenant-a").unwrap()).unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap();
    let rejected = app
        .clone()
        .oneshot(request(
            "projection-event-register-4",
            "schema-a",
            "/v1/schema/projections",
            &registration,
        ))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(
        serde_json::to_vec(&db.projection_sets("tenant-a").unwrap()).unwrap(),
        before_sets
    );
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "projection-event-reader",
            Some(publication.commit_seq),
            256,
        )
        .unwrap();
    for (sequence, event_type) in [
        (routed_registration.commit_seq, "projection_set.registered"),
        (routed_build.commit_seq, "projection_set.built"),
        (routed_activation.commit_seq, "projection_set.activated"),
        (no_match.commit_seq, "projection_set.registered"),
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
        db.projection_sets("tenant-a")
            .unwrap()
            .iter()
            .find(|projection| projection.status == ProjectionGenerationStatus::Active)
            .map(|projection| projection.generation),
        Some(2)
    );
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("projection-event-backup");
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
            .projection_sets("tenant-a")
            .unwrap()
            .iter()
            .find(|projection| projection.status == ProjectionGenerationStatus::Active)
            .map(|projection| projection.generation),
        Some(2)
    );
}
