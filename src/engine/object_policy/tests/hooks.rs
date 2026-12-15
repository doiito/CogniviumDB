use super::*;
use crate::engine::knowledge::{KnowledgePromotionAdmission, prepare_knowledge_promotion_at};
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, FailurePolicy, HookTrustSnapshotV2, Rule, Stage, TrustHead, TrustLineage, TrustedKey,
    TrustedKeys,
};
use ring::signature::{Ed25519KeyPair, KeyPair};

mod authority;

fn signed_request(
    key: &Ed25519KeyPair,
    generation: u64,
    expected: Option<cognivium_hook_ir::RuleStamp>,
    action: Action,
) -> HookRulePublishRequest {
    signed_stage_request(
        key,
        generation,
        expected,
        Stage::ResourceWrite,
        Vec::new(),
        action,
    )
}

fn signed_stage_request(
    key: &Ed25519KeyPair,
    generation: u64,
    expected: Option<cognivium_hook_ir::RuleStamp>,
    stage: Stage,
    clauses: Vec<cognivium_hook_ir::Clause>,
    action: Action,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        generation,
        expected_previous_generation: expected.map(|value| value.generation),
        expected_previous_digest: expected.map(|value| value.digest),
        stage,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: if action == Action::QuarantineKnowledgePromotion {
            FailurePolicy::Quarantine
        } else {
            FailurePolicy::Reject
        },
        clauses,
        action,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    HookRulePublishRequest {
        change: HookRuleChange {
            document,
            signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
            key_id: "key-1".into(),
            stage,
        },
        deadline_ms: 30_000,
    }
}

fn reviewed_observation(subject: &str) -> ObservationInput {
    serde_json::from_value(serde_json::json!({
        "subject": subject,
        "predicate": "supports",
        "object": {"type": "string", "value": "durable"},
        "confidence": 0.7,
        "evidence": {
            "artifact_uri": "urn:knowledge-hook",
            "content_hash": "sha256:knowledge-hook",
            "locator": "line:1",
            "trust": 0.9
        }
    }))
    .unwrap()
}

#[test]
fn signed_hook_publication_replays_and_fences_native_writes() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[45; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.hook_trust_roots = roots.clone();
    let admin = principal("tenant-a", "admin-a", true);
    let request = signed_request(&key, 1, None, Action::Reject);
    let head;
    {
        let db = Database::open(config.clone()).unwrap();
        db.publish_object_policy(
            &admin,
            "policy-hook",
            &super::request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
        let mut tampered = request.clone();
        tampered.change.signature_base64 = STANDARD_NO_PAD.encode([0_u8; 64]);
        let before = db.metrics().unwrap().commit_seq;
        assert!(
            db.publish_hook_rule(&admin, "hook-bad-signature", &tampered)
                .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before);
        let response = db
            .publish_hook_rule(&admin, "hook-first", &request)
            .unwrap();
        assert_eq!(response.version, 1);
        assert_eq!(
            db.test_integration_record(response.commit_seq)
                .unwrap()
                .format_version,
            3
        );
        assert!(
            db.publish_hook_rule(&admin, "hook-first", &request)
                .unwrap()
                .idempotent_replay
        );
        let stale = signed_request(&key, 2, None, Action::Revoke);
        let before = db.metrics().unwrap().commit_seq;
        assert!(db.publish_hook_rule(&admin, "hook-stale", &stale).is_err());
        assert_eq!(db.metrics().unwrap().commit_seq, before);
        let predecessor = db
            .object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::ResourceWrite)
            .unwrap();
        let revoke = signed_request(&key, 2, Some(predecessor), Action::Revoke);
        assert_eq!(
            db.publish_hook_rule(&admin, "hook-revoke", &revoke)
                .unwrap()
                .version,
            2
        );
        db.checkpoint().unwrap();
        head = db.metrics().unwrap().commit_seq;
        let native = super::native_write_fence::resource("hook-denied", None);
        assert!(matches!(
            db.upsert_resource("tenant-a", "native-hook", &native),
            Err(Error::Forbidden)
        ));
        assert_eq!(db.metrics().unwrap().commit_seq, head);
    }
    let db = Database::open(config).unwrap();
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    assert_eq!(db.verify().unwrap().commit_seq, head);
    assert!(
        db.object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::ResourceWrite)
            .is_some()
    );
    assert!(matches!(
        db.upsert_resource(
            "tenant-a",
            "native-hook-after-restart",
            &super::native_write_fence::resource("hook-denied", None)
        ),
        Err(Error::Forbidden)
    ));
    drop(db);
    let mut missing_roots = test_config::bounded_database_fixture(root.path());
    missing_roots.hook_trust_roots = TrustedKeys::default();
    assert!(Database::open(missing_roots).is_err());
}

#[test]
fn rotation_snapshot_starts_at_genesis_and_fences_unreplayed_or_ambiguous_heads() {
    let root = tempfile::tempdir().unwrap();
    let old = Ed25519KeyPair::from_seed_unchecked(&[67; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[71; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-old".into(),
            public_key: old.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-next".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    let genesis = TrustHead::genesis("key-old");
    let future = TrustHead::from_transition(1, [0x91; 32], "key-next");

    let genesis_lineage =
        TrustLineage::new("tenant-a", "key-old", vec![genesis.clone()], &roots).unwrap();
    let genesis_snapshot = HookTrustSnapshotV2::new(roots.clone(), [genesis_lineage]).unwrap();
    let mut genesis_config = test_config::bounded_database_fixture(&root.path().join("genesis"));
    genesis_config.hook_trust_snapshot = Some(genesis_snapshot.clone());
    let database = Database::open(genesis_config).unwrap();
    assert_eq!(database.verify().unwrap().commit_seq, 0);
    drop(database);

    let dual_lineage =
        TrustLineage::new("tenant-a", "key-old", vec![genesis, future.clone()], &roots).unwrap();
    let mut dual_config = test_config::bounded_database_fixture(&root.path().join("dual"));
    dual_config.hook_trust_snapshot =
        Some(HookTrustSnapshotV2::new(roots.clone(), [dual_lineage]).unwrap());
    Database::open(dual_config).unwrap();

    let future_lineage = TrustLineage::new("tenant-a", "key-old", vec![future], &roots).unwrap();
    let mut future_config = test_config::bounded_database_fixture(&root.path().join("future"));
    future_config.hook_trust_snapshot =
        Some(HookTrustSnapshotV2::new(roots.clone(), [future_lineage]).unwrap());
    assert!(Database::open(future_config).is_err());

    let ambiguous_lineage = TrustLineage::new(
        "tenant-a",
        "key-old",
        vec![TrustHead::genesis("key-old")],
        &roots,
    )
    .unwrap();
    let mut ambiguous_config =
        test_config::bounded_database_fixture(&root.path().join("ambiguous"));
    ambiguous_config.hook_trust_roots = roots.clone();
    ambiguous_config.hook_trust_snapshot =
        Some(HookTrustSnapshotV2::new(roots, [ambiguous_lineage]).unwrap());
    assert!(Database::open(ambiguous_config).is_err());
}

#[test]
fn signed_knowledge_promotion_allows_rejects_and_preserves_quarantine() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[46; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.hook_trust_roots = roots;
    config.observation_quarantine.review_ttl = Some(Duration::from_secs(3_600));
    let admin = principal("tenant-a", "admin-a", true);
    let db = Database::open(config.clone()).unwrap();
    db.publish_object_policy(
        &admin,
        "knowledge-hook-policy",
        &super::request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    let allow = signed_stage_request(
        &key,
        1,
        None,
        Stage::KnowledgePromotion,
        Vec::new(),
        Action::AllowKnowledgePromotion,
    );
    db.publish_hook_rule(&admin, "knowledge-hook-allow", &allow)
        .unwrap();
    let staged = db
        .ingest(
            "tenant-a",
            "knowledge-hook-stage-allow",
            reviewed_observation("entity:allow"),
        )
        .unwrap();
    assert_eq!(staged.status, ObservationStatus::ReviewRequired);
    let promotion = PromotionRequest {
        expected_commit_seq: staged.commit_seq,
        reviewer: "reviewer-a".into(),
        reason: "verified evidence".into(),
    };
    let prepared = {
        let state = db.state.read().unwrap();
        let stamp = state
            .hooks
            .stamp("tenant-a", Stage::KnowledgePromotion)
            .unwrap();
        let prepared = prepare_knowledge_promotion_at(
            &db.storage,
            state.commit_seq,
            "tenant-a",
            &staged.external_observation_id,
            "knowledge-hook-prepared",
            &promotion,
            KnowledgePromotionAdmission {
                committed_at: now_millis(),
                gate: Some(stamp),
                event: None,
            },
        )
        .unwrap();
        hook_rules::validate_knowledge_promotion(&state, &prepared).unwrap();
        let mut wrong_input = prepared.clone();
        wrong_input.observation.input.predicate = "tampered".into();
        assert!(hook_rules::validate_knowledge_promotion(&state, &wrong_input).is_err());
        let mut wrong_stamp = prepared.clone();
        wrong_stamp
            .knowledge_promotion_hook
            .as_mut()
            .unwrap()
            .digest[0] ^= 1;
        assert!(hook_rules::validate_knowledge_promotion(&state, &wrong_stamp).is_err());
        prepared
    };
    {
        let mut state = db.state.write().unwrap();
        let predecessor_tenant = std::mem::replace(
            &mut state
                .knowledge
                .observations
                .get_mut(&staged.external_observation_id)
                .unwrap()
                .tenant_id,
            "not-the-predecessor-tenant".into(),
        );
        assert!(hook_rules::validate_knowledge_promotion(&state, &prepared).is_err());
        state
            .knowledge
            .observations
            .get_mut(&staged.external_observation_id)
            .unwrap()
            .tenant_id = predecessor_tenant;
    }
    assert!(prepared.supported_format_pair());
    let durable = DurableRecord::Knowledge(Box::new(prepared.clone()));
    let encoded = serde_json::to_vec(&durable).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let decoder_memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    let decoded =
        crate::security_wire::decode_with(&encoded, |bytes| decoder_memory.reserve(bytes)).unwrap();
    assert!(decoded.supported_format_pair());
    let mut wrong_format = prepared.clone();
    wrong_format.format_version = 1;
    assert!(!wrong_format.supported_format_pair());
    let mut missing_stamp = prepared.clone();
    missing_stamp.knowledge_promotion_hook = None;
    assert!(!missing_stamp.supported_format_pair());
    assert!(
        crate::security_wire::preflight(
            &serde_json::to_vec(&DurableRecord::Knowledge(Box::new(missing_stamp))).unwrap()
        )
        .is_err()
    );
    let mut wrong_action = prepared;
    wrong_action.audit.action = "knowledge.ingest".into();
    assert!(!wrong_action.supported_format_pair());
    for invalid in [wrong_format, wrong_action] {
        let encoded = serde_json::to_vec(&DurableRecord::Knowledge(Box::new(invalid))).unwrap();
        let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
        assert!(
            crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err()
        );
    }
    let event = signed_stage_request(
        &key,
        1,
        None,
        Stage::Event,
        vec![cognivium_hook_ir::Clause {
            field: cognivium_hook_ir::Field::EventType,
            equals: "claim.verified".into(),
        }],
        Action::RouteOutbox {
            route: "knowledge-index".into(),
        },
    );
    db.publish_hook_rule(&admin, "knowledge-event-route", &event)
        .unwrap();
    let event_prepared = {
        let state = db.state.read().unwrap();
        let now = now_millis();
        let event_hook = hook_rules::route_knowledge_outbox(
            &state,
            "tenant-a",
            Deadline::after(Duration::from_secs(1)),
            now,
        )
        .unwrap();
        let prepared = prepare_knowledge_promotion_at(
            &db.storage,
            state.commit_seq,
            "tenant-a",
            &staged.external_observation_id,
            "knowledge-event-prepared",
            &promotion,
            KnowledgePromotionAdmission {
                committed_at: now,
                gate: state.hooks.stamp("tenant-a", Stage::KnowledgePromotion),
                event: event_hook,
            },
        )
        .unwrap();
        hook_rules::validate_knowledge_promotion(&state, &prepared).unwrap();
        prepared
    };
    assert_eq!(event_prepared.format_version, 3);
    assert!(event_prepared.supported_format_pair());
    let event_route = event_prepared
        .outbox
        .as_ref()
        .unwrap()
        .hook
        .as_ref()
        .unwrap();
    assert_eq!(event_route.route.as_deref(), Some("knowledge-index"));
    let encoded =
        serde_json::to_vec(&DurableRecord::Knowledge(Box::new(event_prepared.clone()))).unwrap();
    crate::security_wire::preflight(&encoded).unwrap();
    let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
    assert!(
        crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes))
            .unwrap()
            .supported_format_pair()
    );
    let mut wrong_type = event_prepared.clone();
    wrong_type.outbox.as_mut().unwrap().event_type = "claim.tampered".into();
    assert!(
        hook_rules::validate_knowledge_promotion(&db.state.read().unwrap(), &wrong_type).is_err()
    );
    let mut wrong_route = event_prepared.clone();
    wrong_route
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .route = Some("other-route".into());
    assert!(
        hook_rules::validate_knowledge_promotion(&db.state.read().unwrap(), &wrong_route).is_err()
    );
    let mut wrong_event_stamp = event_prepared.clone();
    wrong_event_stamp
        .outbox
        .as_mut()
        .unwrap()
        .hook
        .as_mut()
        .unwrap()
        .stamp
        .digest[0] ^= 1;
    assert!(
        hook_rules::validate_knowledge_promotion(&db.state.read().unwrap(), &wrong_event_stamp,)
            .is_err()
    );
    let mut legacy_event = event_prepared.clone();
    legacy_event.format_version = 2;
    assert!(!legacy_event.supported_format_pair());
    let mut missing_event = event_prepared.clone();
    missing_event.outbox.as_mut().unwrap().hook = None;
    assert!(!missing_event.supported_format_pair());
    for invalid in [legacy_event, missing_event] {
        let encoded = serde_json::to_vec(&DurableRecord::Knowledge(Box::new(invalid))).unwrap();
        let memory = SharedMemoryBudget::new(crate::security_wire::HEADER_OWNER_BYTES);
        assert!(
            crate::security_wire::decode_with(&encoded, |bytes| memory.reserve(bytes)).is_err()
        );
    }
    assert!(
        hook_rules::validate_knowledge_promotion(&db.state.read().unwrap(), &wrong_route).is_err()
    );
    let mut legacy_event = event_prepared.clone();
    legacy_event.format_version = 2;
    assert!(!legacy_event.supported_format_pair());
    let mut missing_event = event_prepared;
    missing_event.outbox.as_mut().unwrap().hook = None;
    assert!(!missing_event.supported_format_pair());
    let promoted = db
        .promote(
            "tenant-a",
            &staged.external_observation_id,
            "knowledge-hook-promote-allow",
            &promotion,
        )
        .unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);
    let record = db.test_knowledge_record(promoted.commit_seq).unwrap();
    assert_eq!(record.format_version, 3);
    assert_eq!(
        record.knowledge_promotion_hook,
        db.object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::KnowledgePromotion)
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
        Some("knowledge-index")
    );

    let predecessor = record.knowledge_promotion_hook;
    let reject = signed_stage_request(
        &key,
        2,
        predecessor,
        Stage::KnowledgePromotion,
        Vec::new(),
        Action::Reject,
    );
    db.publish_hook_rule(&admin, "knowledge-hook-reject", &reject)
        .unwrap();
    assert!(
        db.promote(
            "tenant-a",
            &staged.external_observation_id,
            "knowledge-hook-promote-allow",
            &promotion,
        )
        .unwrap()
        .idempotent_replay
    );
    let rejected = db
        .ingest(
            "tenant-a",
            "knowledge-hook-stage-reject",
            reviewed_observation("entity:reject"),
        )
        .unwrap();
    let before_reject = db.metrics().unwrap().commit_seq;
    assert!(matches!(
        db.promote(
            "tenant-a",
            &rejected.external_observation_id,
            "knowledge-hook-promote-reject",
            &PromotionRequest {
                expected_commit_seq: rejected.commit_seq,
                reviewer: "reviewer-b".into(),
                reason: "must remain pending".into(),
            },
        ),
        Err(Error::Forbidden)
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before_reject);

    let predecessor = db
        .object_policy_state()
        .unwrap()
        .hooks
        .stamp("tenant-a", Stage::KnowledgePromotion);
    let quarantine = signed_stage_request(
        &key,
        3,
        predecessor,
        Stage::KnowledgePromotion,
        Vec::new(),
        Action::QuarantineKnowledgePromotion,
    );
    db.publish_hook_rule(&admin, "knowledge-hook-quarantine", &quarantine)
        .unwrap();
    let quarantined = db
        .ingest(
            "tenant-a",
            "knowledge-hook-stage-quarantine",
            reviewed_observation("entity:quarantine"),
        )
        .unwrap();
    let before_quarantine = db.metrics().unwrap().commit_seq;
    let quarantine_predecessor = db
        .test_current_observation(&quarantined.external_observation_id)
        .unwrap();
    {
        let state = db.state.read().unwrap();
        assert!(matches!(
            hook_rules::select_knowledge_promotion(
                &state,
                "tenant-a",
                &quarantine_predecessor,
                Deadline::after(Duration::ZERO),
                now_millis(),
            ),
            Err(Error::Conflict(message))
                if message == "observation remains in governed quarantine"
        ));
    }
    assert!(matches!(
        db.promote(
            "tenant-a",
            &quarantined.external_observation_id,
            "knowledge-hook-promote-quarantine",
            &PromotionRequest {
                expected_commit_seq: quarantined.commit_seq,
                reviewer: "reviewer-c".into(),
                reason: "quarantine policy".into(),
            },
        ),
        Err(Error::Conflict(message)) if message == "observation remains in governed quarantine"
    ));
    assert_eq!(db.metrics().unwrap().commit_seq, before_quarantine);
    {
        let state = db.state.read().unwrap();
        for observation_id in [
            &rejected.external_observation_id,
            &quarantined.external_observation_id,
        ] {
            let observation = state.knowledge.observations.get(observation_id).unwrap();
            assert_eq!(observation.status, ObservationStatus::ReviewRequired);
            assert!(observation.quarantine.is_some());
        }
    }
    db.checkpoint().unwrap();
    let head = db.metrics().unwrap().commit_seq;
    drop(db);

    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.metrics().unwrap().commit_seq, head);
    assert_eq!(reopened.verify().unwrap().commit_seq, head);
}
