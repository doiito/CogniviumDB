use super::*;
use crate::{
    engine::ObjectPolicyPrincipal,
    model::{HookRuleChange, HookRulePublishRequest, IngestResponse},
};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, RuleStamp, Stage, TrustedKey, TrustedKeys,
};
use ring::{
    digest,
    signature::{Ed25519KeyPair, KeyPair},
};

fn signed_rule(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-knowledge".into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::KnowledgePromotion,
        expires_at_unix_ms: u64::try_from(crate::engine::now_millis()).unwrap() + 120_000,
        failure: if action == Action::QuarantineKnowledgePromotion {
            FailurePolicy::Quarantine
        } else {
            FailurePolicy::FailClosed
        },
        clauses: vec![Clause {
            field: Field::KnowledgePredicate,
            equals: "supports".into(),
        }],
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    let signature_base64 = STANDARD_NO_PAD.encode(key.sign(&signed).as_ref());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64,
                key_id: "key-knowledge".into(),
                stage: Stage::KnowledgePromotion,
            },
            deadline_ms: 30_000,
        },
        RuleStamp {
            generation,
            digest: hash,
        },
    )
}

fn signed_event_rule(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    clauses: Vec<Clause>,
    action: Action,
) -> (HookRulePublishRequest, RuleStamp) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-knowledge".into(),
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
    let signature_base64 = STANDARD_NO_PAD.encode(key.sign(&signed).as_ref());
    let mut hash = [0_u8; 32];
    hash.copy_from_slice(digest::digest(&digest::SHA256, &signed).as_ref());
    (
        HookRulePublishRequest {
            change: HookRuleChange {
                document,
                signature_base64,
                key_id: "key-knowledge".into(),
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

fn app(fixture: &Fixture) -> axum::Router {
    router(
        fixture.db.clone(),
        ApiKeys::parse(
            "knowledge-writer=tenant-a|subject=reviewer|allow=knowledge.write|policy_generation=7",
        )
        .unwrap(),
        1024 * 1024,
    )
}

fn ingest(key: &str, subject: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/knowledge/external-observations")
        .header("authorization", "Bearer knowledge-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "subject": subject,
                "predicate": "supports",
                "object": {"type": "string", "value": "durable"},
                "confidence": 0.7,
                "evidence": {
                    "artifact_uri": "urn:http-knowledge-hook",
                    "content_hash": "sha256:http-knowledge-hook",
                    "locator": "line:1",
                    "trust": 0.9
                }
            })
            .to_string(),
        ))
        .unwrap()
}

fn promote(key: &str, observation: &IngestResponse) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri(format!(
            "/v1/knowledge/promotions/{}",
            observation.external_observation_id
        ))
        .header("authorization", "Bearer knowledge-writer")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(
            serde_json::json!({
                "expected_commit_seq": observation.commit_seq,
                "reviewer": "request-body-reviewer",
                "reason": "manual evidence review"
            })
            .to_string(),
        ))
        .unwrap()
}

async fn response_json(response: Response) -> IngestResponse {
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn authenticated_http_knowledge_promotion_is_hook_governed_and_replayable() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[72; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-knowledge".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let configured_roots = roots.clone();
    let fixture = fixture_with_config(move |config| {
        config.hook_trust_roots = configured_roots;
        config.observation_quarantine.review_ttl = Some(Duration::from_secs(3_600));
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
    let (allow, allow_stamp) = signed_rule(&key, 1, None, Action::AllowKnowledgePromotion);
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-allow", &allow)
        .unwrap();
    let (event_route, event_stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "claim.verified".into(),
        }],
        Action::RouteOutbox {
            route: "knowledge-index".into(),
        },
    );
    let event_publication = fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-event", &event_route)
        .unwrap();

    let response = app(&fixture)
        .oneshot(ingest("http-knowledge-stage-allow", "entity:allow"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let staged = response_json(response).await;
    let response = app(&fixture)
        .oneshot(promote("http-knowledge-promote-allow", &staged))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let promoted = response_json(response).await;
    let record = fixture
        .db
        .test_knowledge_record(promoted.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 3);
    assert_eq!(record.knowledge_promotion_hook, Some(allow_stamp));
    assert_eq!(
        record.outbox.as_ref().unwrap().hook.as_ref().unwrap(),
        &crate::model::OutboxHookRoute {
            stamp: event_stamp,
            route: Some("knowledge-index".into()),
        }
    );
    let events = fixture
        .db
        .outbox_for_consumer(
            "tenant-a",
            "knowledge-event-reader",
            Some(event_publication.commit_seq),
            10,
        )
        .unwrap();
    assert!(events.iter().any(|event| {
        event.commit_seq == promoted.commit_seq
            && event.hook.as_ref().and_then(|hook| hook.route.as_deref()) == Some("knowledge-index")
    }));

    let (reject, reject_stamp) = signed_rule(&key, 2, Some(allow_stamp), Action::Reject);
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-reject", &reject)
        .unwrap();
    let (subject_only, subject_stamp) = signed_event_rule(
        &key,
        2,
        Some(event_stamp),
        vec![Clause {
            field: Field::Subject,
            equals: "request-body-reviewer".into(),
        }],
        Action::RouteOutbox {
            route: "untrusted-reviewer-route".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-event-subject", &subject_only)
        .unwrap();
    let replay = app(&fixture)
        .oneshot(promote("http-knowledge-promote-allow", &staged))
        .await
        .unwrap();
    assert_eq!(replay.status(), StatusCode::CREATED);
    assert!(response_json(replay).await.idempotent_replay);
    let response = app(&fixture)
        .oneshot(ingest("http-knowledge-stage-reject", "entity:reject"))
        .await
        .unwrap();
    let rejected = response_json(response).await;
    let before = fixture.db.metrics().unwrap().commit_seq;
    assert_eq!(
        app(&fixture)
            .oneshot(promote("http-knowledge-promote-reject", &rejected))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);

    let (quarantine, quarantine_stamp) = signed_rule(
        &key,
        3,
        Some(reject_stamp),
        Action::QuarantineKnowledgePromotion,
    );
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-quarantine", &quarantine)
        .unwrap();
    let response = app(&fixture)
        .oneshot(ingest(
            "http-knowledge-stage-quarantine",
            "entity:quarantine",
        ))
        .await
        .unwrap();
    let quarantined = response_json(response).await;
    let before = fixture.db.metrics().unwrap().commit_seq;
    assert_eq!(
        app(&fixture)
            .oneshot(promote("http-knowledge-promote-quarantine", &quarantined,))
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);

    let (allow_again, _) = signed_rule(
        &key,
        4,
        Some(quarantine_stamp),
        Action::AllowKnowledgePromotion,
    );
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-allow-again", &allow_again)
        .unwrap();
    let response = app(&fixture)
        .oneshot(promote(
            "http-knowledge-promote-after-quarantine",
            &quarantined,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let no_match = response_json(response).await;
    let no_match_record = fixture
        .db
        .test_knowledge_record(no_match.commit_seq)
        .unwrap();
    let no_match_hook = no_match_record
        .outbox
        .as_ref()
        .unwrap()
        .hook
        .as_ref()
        .unwrap();
    assert_eq!(no_match_hook.stamp, subject_stamp);
    assert_eq!(no_match_hook.route, None);
    let (revoke_event, _) =
        signed_event_rule(&key, 3, Some(subject_stamp), Vec::new(), Action::Revoke);
    fixture
        .db
        .publish_hook_rule(&admin, "http-knowledge-event-revoke", &revoke_event)
        .unwrap();
    let response = app(&fixture)
        .oneshot(ingest(
            "http-knowledge-stage-event-revoke",
            "entity:event-revoke",
        ))
        .await
        .unwrap();
    let event_revoked = response_json(response).await;
    let before = fixture.db.metrics().unwrap().commit_seq;
    assert_eq!(
        app(&fixture)
            .oneshot(promote(
                "http-knowledge-promote-event-revoke",
                &event_revoked,
            ))
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(fixture.db.metrics().unwrap().commit_seq, before);
    fixture.db.verify().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("knowledge-hook-backup");
    fixture.db.backup(&backup).unwrap();
    let mut backup_config = fixture_database_config(&backup);
    backup_config.hook_trust_roots = roots;
    backup_config.observation_quarantine.review_ttl = Some(Duration::from_secs(3_600));
    let recovered = Database::open(backup_config).unwrap();
    assert_eq!(
        recovered.verify().unwrap().commit_seq,
        fixture.db.metrics().unwrap().commit_seq
    );
}

#[tokio::test]
async fn authenticated_http_knowledge_event_route_does_not_require_a_promotion_gate() {
    let key = Ed25519KeyPair::from_seed_unchecked(&[73; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-knowledge".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let fixture = fixture_with_config(move |config| {
        config.hook_trust_roots = roots;
        config.observation_quarantine.review_ttl = Some(Duration::from_secs(3_600));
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
    let (event, stamp) = signed_event_rule(
        &key,
        1,
        None,
        vec![Clause {
            field: Field::EventType,
            equals: "claim.verified".into(),
        }],
        Action::RouteOutbox {
            route: "knowledge-only-event".into(),
        },
    );
    fixture
        .db
        .publish_hook_rule(&admin, "knowledge-event-without-gate", &event)
        .unwrap();
    let staged = response_json(
        app(&fixture)
            .oneshot(ingest("knowledge-event-only-stage", "entity:event-only"))
            .await
            .unwrap(),
    )
    .await;
    let promoted = response_json(
        app(&fixture)
            .oneshot(promote("knowledge-event-only-promote", &staged))
            .await
            .unwrap(),
    )
    .await;
    let record = fixture
        .db
        .test_knowledge_record(promoted.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 3);
    assert_eq!(record.knowledge_promotion_hook, None);
    let hook = record.outbox.unwrap().hook.unwrap();
    assert_eq!(hook.stamp, stamp);
    assert_eq!(hook.route.as_deref(), Some("knowledge-only-event"));
    fixture.db.verify().unwrap();
}
