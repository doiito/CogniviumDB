use super::claim_transition_hook::{json, signed_event_rule};
use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{DurableRecord, IngestResponse, ObservationStatus, OutboxHookRoute},
};
use cognivium_common::SharedMemoryBudget;
use cognivium_hook_ir::{Action, Clause, Field, TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReapResponse {
    scanned: usize,
    reaped: usize,
    last_commit_seq: Option<u64>,
}

fn observation_app(fixture: &Fixture) -> axum::Router {
    router(
        fixture.db.clone(),
        ApiKeys::parse(
            "expiry-writer=tenant-a|subject=writer|allow=knowledge.write|policy_generation=7,expiry-manager=tenant-a|subject=manager|allow=knowledge.manage|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn ingest(key: &str, subject: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/external-observations")
        .header("authorization", "Bearer expiry-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "subject": subject,
                "predicate": "state",
                "object": {"type": "string", "value": "review"},
                "confidence": 0.7,
                "evidence": {
                    "artifact_uri": format!("urn:observation-expiry:{subject}"),
                    "content_hash": format!("sha256:observation-expiry:{subject}"),
                    "locator": "line:1",
                    "trust": 0.99
                }
            })
            .to_string(),
        ))
        .unwrap()
}

fn reap(cutoff: i64) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/observations/maintenance/reap-expired")
        .header("authorization", "Bearer expiry-manager")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::json!({"cutoff": cutoff, "max_items": 16}).to_string(),
        ))
        .unwrap()
}

async fn create_expired_candidate(fixture: &Fixture, suffix: &str) -> IngestResponse {
    let response = observation_app(fixture)
        .oneshot(ingest(
            &format!("observation-expiry-{suffix}"),
            &format!("entity:observation-expiry-{suffix}"),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let created: IngestResponse = json(response).await;
    let target = crate::engine::now_millis() + 1_100;
    while crate::engine::now_millis() < target {
        tokio::task::yield_now().await;
    }
    created
}

async fn reap_ok(fixture: &Fixture) -> ReapResponse {
    let response = observation_app(fixture)
        .oneshot(reap(crate::engine::now_millis()))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    assert_eq!(
        status,
        StatusCode::OK,
        "unexpected expiry response: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_observation_expiry_routes_one_signed_batch_event() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[80; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let backup_roots = roots.clone();
    let fixture = fixture_with_config(move |config| {
        config.hook_trust_roots = roots;
        config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    });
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

    let (route_rule, route_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "observation.batch_expired".into(),
        }],
        Action::RouteOutbox {
            route: "observation-expiry-index".into(),
        },
    );
    let publication = fixture
        .db
        .publish_hook_rule(&admin, "observation-expiry-event", &route_rule)
        .unwrap();
    let first = create_expired_candidate(&fixture, "route").await;
    let first_reap = reap_ok(&fixture).await;
    assert_eq!((first_reap.scanned, first_reap.reaped), (1, 1));
    let first_seq = first_reap.last_commit_seq.unwrap();
    let first_record = fixture.db.test_management_record(first_seq).unwrap();
    assert_eq!(first_record.format_version, 5);
    assert_eq!(
        first_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: route_stamp,
            route: Some("observation-expiry-index".into()),
        })
    );
    fixture
        .db
        .test_validate_management_event_record(&first_record)
        .unwrap();
    let encoded =
        serde_json::to_vec(&DurableRecord::Management(Box::new(first_record.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );

    let mut wrong_route = first_record.clone();
    wrong_route.outbox.hook.as_mut().unwrap().route = Some("forged".into());
    let mut wrong_stamp = first_record.clone();
    wrong_stamp.outbox.hook.as_mut().unwrap().stamp.digest[0] ^= 1;
    let mut wrong_event = first_record.clone();
    wrong_event.outbox.event_type = "observation.expired".into();
    let mut wrong_tenant = first_record.clone();
    wrong_tenant.outbox.tenant_id = "tenant-b".into();
    let mut wrong_time = first_record.clone();
    wrong_time.outbox.created_at += 1;
    let mut wrong_sequence = first_record.clone();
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
    let mut missing = first_record.clone();
    missing.outbox.hook = None;
    assert!(!missing.supported_format_pair());
    let encoded = serde_json::to_vec(&DurableRecord::Management(Box::new(missing))).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err());
    for format_version in [2, 3, 4] {
        let mut wrong_format = first_record.clone();
        wrong_format.format_version = format_version;
        assert!(!wrong_format.supported_format_pair());
    }

    let (subject_rule, subject_stamp) = signed_event_rule(
        &key,
        2,
        Some(route_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "observation-ttl-reaper".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-reaper-subject".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "observation-expiry-subject", &subject_rule)
        .unwrap();
    let second = create_expired_candidate(&fixture, "no-match").await;
    let second_reap = reap_ok(&fixture).await;
    let second_record = fixture
        .db
        .test_management_record(second_reap.last_commit_seq.unwrap())
        .unwrap();
    assert_eq!(
        second_record.outbox.hook.as_ref(),
        Some(&OutboxHookRoute {
            stamp: subject_stamp,
            route: None,
        })
    );
    let head_after_second = fixture.db.metrics().unwrap().commit_seq;
    let repeat = reap_ok(&fixture).await;
    assert_eq!((repeat.scanned, repeat.reaped), (0, 0));
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, head_after_second);

    let third = create_expired_candidate(&fixture, "revoke").await;
    let (revoke, _) = signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    fixture
        .db
        .publish_hook_rule(&admin, "observation-expiry-revoke", &revoke)
        .unwrap();
    let before = fixture.db.metrics().unwrap().commit_seq;
    let rejected = observation_app(&fixture)
        .oneshot(reap(crate::engine::now_millis()))
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::FORBIDDEN);
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);
    assert_eq!(
        fixture
            .db
            .test_current_observation(&third.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::ReviewRequired
    );

    let events = fixture
        .db
        .outbox_for_consumer(
            "tenant-a",
            "observation-expiry-reader",
            Some(publication.commit_seq),
            64,
        )
        .unwrap();
    for commit_seq in [first_seq, second_reap.last_commit_seq.unwrap()] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.commit_seq == commit_seq)
                .count(),
            1
        );
    }
    assert_eq!(
        fixture
            .db
            .test_current_observation(&first.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Expired
    );
    assert_eq!(
        fixture
            .db
            .test_current_observation(&second.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Expired
    );
    fixture.db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("observation-expiry-event-backup");
    fixture.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = backup_roots;
    backup_config.observation_quarantine.review_ttl = Some(Duration::from_secs(1));
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        fixture.db.metrics().unwrap().commit_seq
    );
}
