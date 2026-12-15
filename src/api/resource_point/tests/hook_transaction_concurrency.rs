use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest, IntegrationOperation, ManagedWriteResponse},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, ResourceListField, Rule, RuleStamp, Stage, TrustedKey,
    TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};
use tower::ServiceExt;

struct RuleSet {
    gate: HookRulePublishRequest,
    trigger: HookRulePublishRequest,
    event: HookRulePublishRequest,
    stamps: [RuleStamp; 3],
}

fn signed_rule(
    key: &Ed25519KeyPair,
    stage: Stage,
    generation: u64,
    previous: Option<RuleStamp>,
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let clauses = match (&stage, &action) {
        (_, Action::Revoke) => Vec::new(),
        (Stage::ResourceWrite, _) => vec![Clause {
            field: Field::Subject,
            equals: "creator".into(),
        }],
        (Stage::ResourceTrigger, _) => vec![Clause {
            field: Field::ResourceKind,
            equals: "resource".into(),
        }],
        (Stage::Event, _) => vec![Clause {
            field: Field::EventType,
            equals: "resource.changed".into(),
        }],
        _ => unreachable!("transaction test only signs Resource Hook stages"),
    };
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-transaction".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage,
        expires_at_unix_ms: u64::MAX - 1,
        failure: FailurePolicy::Reject,
        clauses,
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let mut hash = [0; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
                key_id: "key-transaction".into(),
                stage,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

fn rule_set(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<[RuleStamp; 3]>,
    label: &str,
) -> RuleSet {
    let (gate, gate_stamp) = signed_rule(
        key,
        Stage::ResourceWrite,
        generation,
        previous.map(|stamps| stamps[0]),
        Action::CanonicalizeResourceList {
            field: ResourceListField::Types,
        },
    );
    let (trigger, trigger_stamp) = signed_rule(
        key,
        Stage::ResourceTrigger,
        generation,
        previous.map(|stamps| stamps[1]),
        Action::TagAudit { tag: label.into() },
    );
    let (event, event_stamp) = signed_rule(
        key,
        Stage::Event,
        generation,
        previous.map(|stamps| stamps[2]),
        Action::RouteOutbox {
            route: label.into(),
        },
    );
    RuleSet {
        gate,
        trigger,
        event,
        stamps: [gate_stamp, trigger_stamp, event_stamp],
    }
}

fn revocation_set(key: &Ed25519KeyPair, generation: u64, previous: [RuleStamp; 3]) -> RuleSet {
    let (gate, gate_stamp) = signed_rule(
        key,
        Stage::ResourceWrite,
        generation,
        Some(previous[0]),
        Action::Revoke,
    );
    let (trigger, trigger_stamp) = signed_rule(
        key,
        Stage::ResourceTrigger,
        generation,
        Some(previous[1]),
        Action::Revoke,
    );
    let (event, event_stamp) = signed_rule(
        key,
        Stage::Event,
        generation,
        Some(previous[2]),
        Action::Revoke,
    );
    RuleSet {
        gate,
        trigger,
        event,
        stamps: [gate_stamp, trigger_stamp, event_stamp],
    }
}

fn admin() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::authenticated(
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
    .unwrap()
}

fn publish_set(db: &Database, id: &str, rules: &RuleSet) -> [ManagedWriteResponse; 3] {
    let principal = admin();
    [
        db.publish_hook_rule(&principal, &format!("{id}-gate"), &rules.gate)
            .unwrap(),
        db.publish_hook_rule(&principal, &format!("{id}-trigger"), &rules.trigger)
            .unwrap(),
        db.publish_hook_rule(&principal, &format!("{id}-event"), &rules.event)
            .unwrap(),
    ]
}

fn write_request(id: &str, idempotency: &str, iri: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/resources")
        .header("authorization", "Bearer hook-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", idempotency)
        .header(PURPOSE_HEADER, "research")
        .header(WORKSPACE_HEADER, "space-a")
        .body(Body::from(
            serde_json::json!({
                "id":id,
                "payload":{
                    "kind":"resource",
                    "iri":iri,
                    "types":["z"," A","z","a"],
                    "scope":"test"
                }
            })
            .to_string(),
        ))
        .unwrap()
}

async fn execute(app: &axum::Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 32 * 1024)
        .await
        .unwrap()
        .to_vec();
    (status, bytes)
}

fn receipt(status: StatusCode, bytes: &[u8]) -> ManagedWriteResponse {
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(bytes)
    );
    serde_json::from_slice(bytes).unwrap()
}

fn assert_business_record(
    fixture: &Fixture,
    response: &ManagedWriteResponse,
    expected_stamps: [RuleStamp; 3],
    expected_label: &str,
    validate_against_current_catalog: bool,
) {
    let record = fixture
        .db
        .test_integration_record(response.commit_seq)
        .unwrap();
    assert_eq!(record.hook_stamp, Some(expected_stamps[0]));
    assert_eq!(
        record.audit.hook.as_ref().unwrap().stamp,
        expected_stamps[1]
    );
    assert_eq!(
        record.audit.hook.as_ref().unwrap().tag.as_deref(),
        Some(expected_label)
    );
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref().unwrap().stamp,
        expected_stamps[2]
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .unwrap()
            .hook
            .as_ref()
            .unwrap()
            .route
            .as_deref(),
        Some(expected_label)
    );
    let IntegrationOperation::CreateLabeledResource {
        object,
        application,
        ..
    } = &record.operation
    else {
        panic!("transaction fixture must use the governed creation envelope")
    };
    let transformation = application.resource_list_transformation.as_ref().unwrap();
    assert_eq!(transformation.field, ResourceListField::Types);
    assert_eq!(transformation.original_values, ["z", " A", "z", "a"]);
    let ResourcePayload::Resource { types, .. } = &object.payload else {
        panic!("transaction fixture must persist a Resource")
    };
    assert_eq!(types, &[" A", "a", "z"]);
    if validate_against_current_catalog {
        fixture
            .db
            .test_validate_resource_hook_record(&record)
            .unwrap();
        fixture
            .db
            .test_validate_trigger_audit_record(&record)
            .unwrap();
        fixture.db.test_validate_event_hook_record(&record).unwrap();
    }
    assert_eq!(
        fixture
            .db
            .audit("tenant-a", response.commit_seq - 1, 16)
            .unwrap()
            .into_iter()
            .filter(|event| {
                event.commit_seq == response.commit_seq && event.action == "resource.create_labeled"
            })
            .count(),
        1
    );
    assert_eq!(
        fixture
            .db
            .outbox("tenant-a", response.commit_seq - 1, 16)
            .unwrap()
            .into_iter()
            .filter(|event| {
                event.commit_seq == response.commit_seq && event.event_type == "resource.changed"
            })
            .count(),
        1
    );
}

#[tokio::test]
async fn business_and_rule_generations_have_two_deterministic_linearization_orders() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[181; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-transaction".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let fixture = fixture_with_config(move |config| config.hook_trust_roots = roots);
    creation::activate_creation_policy(&fixture);
    let first = rule_set(&key, 1, None, "generation-one");
    publish_set(&fixture.db, "transaction-generation-one", &first);
    let second = rule_set(&key, 2, Some(first.stamps), "generation-two");
    let second_stamps = second.stamps;

    // Order one: the business transaction has completed all admissions while
    // holding the commit guard. A concurrently invoked publication cannot
    // advance any stage until that transaction durably commits generation one.
    let (entered, release) = fixture.db.arm_integration_storage_prepared_pause();
    let pending_app = hook_gate::app(&fixture);
    let pending = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(execute(
                &pending_app,
                write_request(
                    "transaction-generation-one",
                    "transaction-write-one",
                    "urn:hook:transaction:one",
                ),
            ))
    });
    entered.recv_timeout(Duration::from_secs(30)).unwrap();
    let publisher_db = Arc::clone(&fixture.db);
    let (attempting, attempted) = std::sync::mpsc::sync_channel(0);
    let publisher = std::thread::spawn(move || {
        attempting.send(()).unwrap();
        publish_set(&publisher_db, "transaction-generation-two", &second)
    });
    attempted.recv_timeout(Duration::from_secs(30)).unwrap();
    release.send(()).unwrap();
    let (status, bytes) = pending.join().unwrap();
    let old_write = receipt(status, &bytes);
    let second_publications = publisher.join().unwrap();
    assert!(
        second_publications
            .iter()
            .all(|publication| old_write.commit_seq < publication.commit_seq)
    );
    assert_business_record(&fixture, &old_write, first.stamps, "generation-one", false);

    // Order two: after the complete next set is durable, a later business
    // transaction observes generation two for Gate, Trigger and Event together.
    let (status, bytes) = execute(
        &hook_gate::app(&fixture),
        write_request(
            "transaction-generation-two",
            "transaction-write-two",
            "urn:hook:transaction:two",
        ),
    )
    .await;
    let new_write = receipt(status, &bytes);
    assert!(
        second_publications
            .iter()
            .all(|publication| publication.commit_seq < new_write.commit_seq)
    );
    assert_business_record(&fixture, &new_write, second_stamps, "generation-two", true);

    let (status, bytes) = execute(
        &hook_gate::app(&fixture),
        write_request(
            "transaction-generation-one",
            "transaction-write-one",
            "urn:hook:transaction:one",
        ),
    )
    .await;
    let replay = receipt(status, &bytes);
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, old_write.commit_seq);
    let (conflict, _) = execute(
        &hook_gate::app(&fixture),
        write_request(
            "transaction-generation-one",
            "transaction-write-one",
            "urn:hook:transaction:different-body",
        ),
    )
    .await;
    assert_eq!(conflict, StatusCode::CONFLICT);

    let revoked = revocation_set(&key, 3, second_stamps);
    publish_set(&fixture.db, "transaction-generation-three-revoke", &revoked);
    let head = fixture.db.metrics().unwrap().commit_seq;
    let (blocked, _) = execute(
        &hook_gate::app(&fixture),
        write_request(
            "transaction-revoked",
            "transaction-write-revoked",
            "urn:hook:transaction:revoked",
        ),
    )
    .await;
    assert_eq!(blocked, StatusCode::FORBIDDEN);
    let (status, bytes) = execute(
        &hook_gate::app(&fixture),
        write_request(
            "transaction-generation-one",
            "transaction-write-one",
            "urn:hook:transaction:one",
        ),
    )
    .await;
    let replay_after_revoke = receipt(status, &bytes);
    assert!(replay_after_revoke.idempotent_replay);
    assert_eq!(replay_after_revoke.commit_seq, old_write.commit_seq);
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, head);
    fixture.db.verify().unwrap();
}
