use super::claim_transition_hook::signed_event_rule;
use super::*;
use crate::engine::ObjectPolicyPrincipal;
use crate::model::{
    AuditHookTag, DurableRecord, ExecutionReceiptWriteRequest, IntegrationOperation,
    OutboxHookRoute, ProvenanceWriteRequest,
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn provenance_app(db: Arc<Database>) -> Router {
    router(
        db,
        ApiKeys::parse(
            "runtime-a=tenant-a|subject=runtime-a|allow=provenance.write+provenance.read+receipt.write+receipt.read|policy_generation=7,runtime-b=tenant-a|subject=runtime-b|allow=provenance.write+provenance.read+receipt.write+receipt.read|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn provenance(id: &str) -> ProvenanceWriteRequest {
    ProvenanceWriteRequest {
        id: Some(id.into()),
        kind: "tool".into(),
        external_id: format!("external-{id}"),
        version: "1".into(),
        digest: "sha256:12345678".into(),
        uri: Some(format!("urn:provenance-event:{id}")),
        producer_system: "provenance-event-runtime".into(),
    }
}

fn receipt(id: &str, provenance_id: &str, snapshot: u64) -> ExecutionReceiptWriteRequest {
    ExecutionReceiptWriteRequest {
        id: Some(id.into()),
        invocation_id: format!("invocation-{id}"),
        producer_system: "provenance-event-runtime".into(),
        started_at: 10,
        finished_at: 20,
        input_digest: "sha256:11111111".into(),
        output_digest: "sha256:22222222".into(),
        external_provenance_ids: vec![provenance_id.into()],
        knowledge_snapshot: Some(snapshot),
        status: "succeeded".into(),
        signature: Some(format!("signature-{id}")),
    }
}

fn post<T: serde::Serialize>(path: &str, key: &str, token: &str, body: &T) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(serde_json::to_vec(body).unwrap()))
        .unwrap()
}

async fn created(app: &Router, request: Request<Body>) -> ManagedWriteResponse {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::CREATED,
        "unexpected provenance response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_provenance_and_execution_route_signed_events_and_recover() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[92; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    let db = fixture.db.clone();
    let app = provenance_app(db.clone());

    let legacy_provenance_request = provenance("legacy-provenance");
    let legacy_provenance = created(
        &app,
        post(
            "/v1/provenance/refs",
            "legacy-provenance-create",
            "runtime-a",
            &legacy_provenance_request,
        ),
    )
    .await;
    let legacy_provenance_record = db
        .test_integration_record(legacy_provenance.commit_seq)
        .unwrap();
    assert_eq!(legacy_provenance_record.format_version, 1);
    assert!(legacy_provenance_record.request_digest.is_some());
    assert!(
        legacy_provenance_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .is_none()
    );
    assert!(legacy_provenance_record.supported_format_pair());
    db.test_validate_provenance_execution_envelope(&legacy_provenance_record)
        .unwrap();
    let legacy_receipt_request = receipt(
        "legacy-receipt",
        &legacy_provenance.id,
        legacy_provenance.commit_seq,
    );
    let legacy_receipt = created(
        &app,
        post(
            "/v1/execution-receipts",
            "legacy-receipt-create",
            "runtime-a",
            &legacy_receipt_request,
        ),
    )
    .await;
    let legacy_receipt_record = db
        .test_integration_record(legacy_receipt.commit_seq)
        .unwrap();
    assert_eq!(legacy_receipt_record.format_version, 1);
    assert!(legacy_receipt_record.request_digest.is_some());
    assert!(
        legacy_receipt_record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .is_none()
    );
    assert!(legacy_receipt_record.supported_format_pair());
    db.test_validate_provenance_execution_envelope(&legacy_receipt_record)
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
    let (provenance_rule, provenance_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "provenance.registered".into(),
        }],
        Action::RouteOutbox {
            route: "provenance-index".into(),
        },
    );
    let publication = db
        .publish_hook_rule(&admin, "provenance-event-rule", &provenance_rule)
        .unwrap();
    let routed_provenance_request = provenance("routed-provenance");
    let routed_provenance = created(
        &app,
        post(
            "/v1/provenance/refs",
            "routed-provenance-create",
            "runtime-a",
            &routed_provenance_request,
        ),
    )
    .await;
    let provenance_record = db
        .test_integration_record(routed_provenance.commit_seq)
        .unwrap();
    assert_eq!(provenance_record.format_version, 12);
    assert_eq!(
        provenance_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: provenance_stamp,
            route: Some("provenance-index".into()),
        })
    );
    db.test_validate_provenance_execution_envelope(&provenance_record)
        .unwrap();
    db.test_validate_event_hook_record(&provenance_record)
        .unwrap();
    let encoded = serde_json::to_vec(&DurableRecord::Integration(Box::new(
        provenance_record.clone(),
    )))
    .unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let (execution_rule, execution_stamp) = signed_event_rule(
        &key,
        2,
        Some(provenance_stamp),
        vec![Clause {
            field: Field::EventType,
            equals: "execution.recorded".into(),
        }],
        Action::RouteOutbox {
            route: "execution-ledger".into(),
        },
    );
    db.publish_hook_rule(&admin, "execution-event-rule", &execution_rule)
        .unwrap();
    let routed_receipt_request = receipt(
        "routed-receipt",
        &routed_provenance.id,
        routed_provenance.commit_seq,
    );
    let routed_receipt = created(
        &app,
        post(
            "/v1/execution-receipts",
            "routed-receipt-create",
            "runtime-b",
            &routed_receipt_request,
        ),
    )
    .await;
    let execution_record = db
        .test_integration_record(routed_receipt.commit_seq)
        .unwrap();
    assert_eq!(execution_record.format_version, 12);
    assert_eq!(
        execution_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: execution_stamp,
            route: Some("execution-ledger".into()),
        })
    );
    db.test_validate_provenance_execution_envelope(&execution_record)
        .unwrap();

    let mut wrong_route = provenance_record.clone();
    wrong_route
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("forged".into());
    let mut wrong_stamp = provenance_record.clone();
    wrong_stamp
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .stamp
        .digest[0] ^= 1;
    let mut wrong_event = provenance_record.clone();
    wrong_event.outbox.as_mut().unwrap().event_type = "execution.recorded".into();
    let mut wrong_tenant = provenance_record.clone();
    wrong_tenant.outbox.as_mut().unwrap().tenant_id = "tenant-b".into();
    let mut wrong_time = provenance_record.clone();
    wrong_time.outbox.as_mut().unwrap().created_at += 1;
    let mut wrong_sequence = provenance_record.clone();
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
    let mut missing_proof = provenance_record.clone();
    missing_proof.outbox.as_mut().unwrap().hook = None;
    assert!(!missing_proof.supported_format_pair());
    for format_version in 1..=11 {
        let mut wrong_format = provenance_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }
    let mut future_format = provenance_record.clone();
    future_format.format_version = 13;
    assert!(!future_format.supported_format_pair());
    let mut missing_digest = provenance_record.clone();
    missing_digest.request_digest = None;
    assert!(!missing_digest.supported_format_pair());
    let mut invalid_digest = provenance_record.clone();
    invalid_digest.request_digest = Some("gg".repeat(32));
    assert!(invalid_digest.supported_format_pair());
    assert!(
        db.test_validate_provenance_execution_envelope(&invalid_digest)
            .is_err()
    );
    let mut top_level_hook = provenance_record.clone();
    top_level_hook.hook_stamp = Some(provenance_stamp);
    assert!(!top_level_hook.supported_format_pair());
    let mut audit_hook = provenance_record.clone();
    audit_hook.audit.hook = Some(AuditHookTag {
        stamp: provenance_stamp,
        tag: None,
    });
    assert!(!audit_hook.supported_format_pair());
    let mut wrong_operation = provenance_record.clone();
    wrong_operation.operation = IntegrationOperation::AckOutbox {
        consumer: "wrong-format-twelve-operation".into(),
        acknowledged_seq: 0,
    };
    assert!(!wrong_operation.supported_format_pair());
    let encoded =
        serde_json::to_vec(&DurableRecord::Integration(Box::new(wrong_operation))).unwrap();
    assert!(crate::security_wire::preflight(&encoded).is_err());

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        3,
        Some(execution_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "runtime-a".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-runtime-subject".into(),
        },
    );
    db.publish_hook_rule(&admin, "provenance-subject-rule", &subject_rule)
        .unwrap();
    let head_after_rule = db.metrics().unwrap().commit_seq;
    let replay = created(
        &app,
        post(
            "/v1/execution-receipts",
            "routed-receipt-create",
            "runtime-b",
            &routed_receipt_request,
        ),
    )
    .await;
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, routed_receipt.commit_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head_after_rule);

    let no_match_request = provenance("no-match-provenance");
    let no_match = created(
        &app,
        post(
            "/v1/provenance/refs",
            "no-match-provenance-create",
            "runtime-a",
            &no_match_request,
        ),
    )
    .await;
    let no_match_record = db.test_integration_record(no_match.commit_seq).unwrap();
    assert_eq!(no_match_record.format_version, 12);
    assert_eq!(
        no_match_record.outbox.as_ref().unwrap().hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );

    let (revoke, _) = signed_event_rule(&key, 4, Some(subject_stamp), Vec::new(), Action::Revoke);
    db.publish_hook_rule(&admin, "provenance-event-revoke", &revoke)
        .unwrap();
    let before_revoke = db.metrics().unwrap();
    let before_outbox = serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap();
    let rejected_request = provenance("rejected-provenance");
    let response = app
        .clone()
        .oneshot(post(
            "/v1/provenance/refs",
            "rejected-provenance-create",
            "runtime-b",
            &rejected_request,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(db.metrics().unwrap().commit_seq, before_revoke.commit_seq);
    assert!(matches!(
        db.provenance_ref("tenant-a", "rejected-provenance"),
        Err(crate::Error::NotFound)
    ));
    assert_eq!(
        serde_json::to_vec(&db.outbox("tenant-a", 0, 128).unwrap()).unwrap(),
        before_outbox
    );

    let events = db
        .outbox_for_consumer(
            "tenant-a",
            "provenance-event-reader",
            Some(publication.commit_seq),
            128,
        )
        .unwrap();
    for (sequence, event_type) in [
        (routed_provenance.commit_seq, "provenance.registered"),
        (routed_receipt.commit_seq, "execution.recorded"),
        (no_match.commit_seq, "provenance.registered"),
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.commit_seq == sequence && event.event_type == event_type)
                .count(),
            1
        );
    }
    db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("provenance-event-backup");
    db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
}
