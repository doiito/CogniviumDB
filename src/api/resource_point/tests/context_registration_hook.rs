use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, ClaimStatus, ContextRegistrationRequest, DurableRecord, ManagementOperation,
    ManagementResponse, OutboxHookRoute,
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

fn context(context_id: &str, actor: &str) -> ContextRegistrationRequest {
    ContextRegistrationRequest {
        context_id: context_id.into(),
        document: serde_json::json!({"@context": {"name": format!("{context_id}:name")}}),
        actor: actor.into(),
        deadline_ms: 5_000,
    }
}

fn post(key: &str, token: &str, body: &ContextRegistrationRequest) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/schema/contexts")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn register(
    app: &Router,
    key: &str,
    token: &str,
    body: &ContextRegistrationRequest,
) -> ManagementResponse {
    let response = app.clone().oneshot(post(key, token, body)).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected Context response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_context_registration_routes_one_signed_event_and_recovers() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[96; 32]).unwrap();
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

    let legacy_request = context("urn:cognivium:context-event:legacy", "legacy-actor");
    let legacy = register(&app, "context-event-legacy", "schema-a", &legacy_request).await;
    let legacy_record = db.test_management_record(legacy.commit_seq).unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.outbox.hook.is_none());
    assert!(legacy_record.supported_format_pair());
    db.test_validate_context_registration_record(&legacy_record)
        .unwrap();

    let admin = ObjectPolicyPrincipal::authenticated(
        "tenant-a",
        "admin",
        7,
        [45; 32],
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
            equals: "context.registered".into(),
        }],
        Action::RouteOutbox {
            route: "context-catalog-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "context-event-rule", &route_rule)
        .unwrap();

    let routed_request = context("urn:cognivium:context-event:routed", "request-body-actor");
    let routed = register(&app, "context-event-routed", "schema-a", &routed_request).await;
    let routed_record = db.test_management_record(routed.commit_seq).unwrap();
    assert_eq!(routed_record.format_version, 6);
    assert_eq!(
        routed_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("context-catalog-index".into()),
        })
    );
    assert!(routed_record.supported_format_pair());
    db.test_validate_context_registration_record(&routed_record)
        .unwrap();
    db.test_validate_management_event_record(&routed_record)
        .unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Management(Box::new(routed_record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = routed_record.clone();
    wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged".into());
    let mut wrong_stamp = routed_record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    let mut wrong_event = routed_record.clone();
    wrong_event.outbox.event_type = "shape_set.registered".into();
    let mut wrong_tenant = routed_record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    let mut wrong_time = routed_record.clone();
    wrong_time.outbox.created_at += 1;
    let mut wrong_sequence = routed_record.clone();
    wrong_sequence.outbox.commit_seq += 1;
    for invalid in [
        wrong_route,
        wrong_stamp,
        wrong_event,
        wrong_tenant,
        wrong_time,
        wrong_sequence,
    ] {
        assert!(db.test_validate_management_event_record(&invalid).is_err());
    }
    let mut wrong_aggregate = routed_record.clone();
    wrong_aggregate.outbox.aggregate_id = "forged-context".into();
    assert!(
        db.test_validate_context_registration_record(&wrong_aggregate)
            .is_err()
    );
    let mut missing_proof = routed_record.clone();
    missing_proof.outbox.hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=5 {
        let mut wrong_format = routed_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = routed_record.clone();
    future_format.format_version = 7;
    assert!(!future_format.supported_format_pair());
    let mut audit_hook = routed_record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: route_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = routed_record.clone();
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
        2,
        Some(route_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-body-actor".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-context-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "context-subject-rule", &subject_rule)
        .unwrap();
    let replay_head = db.metrics().unwrap().commit_seq;
    let replay = register(&app, "context-event-routed", "schema-b", &routed_request).await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, replay_head);

    let no_match_request = context("urn:cognivium:context-event:no-match", "request-body-actor");
    let no_match = register(
        &app,
        "context-event-no-match",
        "schema-a",
        &no_match_request,
    )
    .await;
    let no_match_record = db.test_management_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 6);
    assert_eq!(
        no_match_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "context-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_contexts = serde_json::to_vec(&db.contexts("tenant-a").unwrap()).unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap();
    let rejected_request = context("urn:cognivium:context-event:rejected", "schema-a");
    let response = app
        .clone()
        .oneshot(post(
            "context-event-rejected",
            "schema-a",
            &rejected_request,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert_eq!(
        serde_json::to_vec(&db.contexts("tenant-a").unwrap()).unwrap(),
        before_contexts
    );
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 256).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "context-event-reader",
            Some(publication.commit_seq),
            256,
        )
        .unwrap();
    for sequence in [routed.commit_seq, no_match.commit_seq] {
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.commit_seq == sequence && event.event_type == "context.registered"
                })
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("context-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
    assert!(
        recovered
            .contexts("tenant-a")
            .unwrap()
            .iter()
            .any(|context| context.context_id == routed_request.context_id)
    );
}
