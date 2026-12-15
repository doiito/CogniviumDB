//! Promotion decisions must use the durable input after resident eviction.
use super::*;
use crate::engine::test_tempdir as tempfile;

struct Fixture {
    db: Database,
    config: DatabaseConfig,
    staged: IngestResponse,
    root: tempfile::TempDir,
}

fn fixture(action: Action) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[81; 32]).unwrap();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.hook_trust_roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "key-1".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let db = Database::open(config.clone()).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(
        &admin,
        "authority-policy",
        &super::super::request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    let rule = signed_stage_request(
        &key,
        1,
        None,
        Stage::KnowledgePromotion,
        vec![
            cognivium_hook_ir::Clause {
                field: cognivium_hook_ir::Field::KnowledgeSubject,
                equals: "entity:durable-predecessor".into(),
            },
            cognivium_hook_ir::Clause {
                field: cognivium_hook_ir::Field::KnowledgePredicate,
                equals: "supports".into(),
            },
        ],
        action,
    );
    db.publish_hook_rule(&admin, "authority-promotion-hook", &rule)
        .unwrap();
    let staged = db
        .ingest(
            "tenant-a",
            "authority-review",
            reviewed_observation("entity:durable-predecessor"),
        )
        .unwrap();
    assert_eq!(staged.status, ObservationStatus::ReviewRequired);
    Fixture {
        db,
        config,
        staged,
        root,
    }
}

fn promote(f: &Fixture, key: &str) -> Result<IngestResponse> {
    f.db.promote(
        "tenant-a",
        &f.staged.external_observation_id,
        key,
        &PromotionRequest {
            expected_commit_seq: f.staged.commit_seq,
            reviewer: "authority-reviewer".into(),
            reason: "verified durable input".into(),
        },
    )
}

#[test]
fn promotion_hook_allow_uses_durable_predecessor_after_resident_eviction() {
    let f = fixture(Action::AllowKnowledgePromotion);
    f.db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .remove(&f.staged.external_observation_id);
    let promoted = promote(&f, "authority-promote").unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);
    assert_eq!(promoted.commit_seq, f.staged.commit_seq + 1);
    let record = f.db.test_knowledge_record(promoted.commit_seq).unwrap();
    assert_eq!(
        record.observation.input.subject,
        "entity:durable-predecessor"
    );
    assert_eq!(record.observation.input.predicate, "supports");
    assert_eq!(
        record.knowledge_promotion_hook,
        f.db.object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::KnowledgePromotion)
    );
    assert!(promote(&f, "authority-promote").unwrap().idempotent_replay);
    f.db.checkpoint().unwrap();
    let Fixture {
        db,
        config,
        staged,
        root: _root,
    } = f;
    drop(db);
    let reopened = Database::open(config).unwrap();
    assert_eq!(reopened.verify().unwrap().commit_seq, promoted.commit_seq);
    assert!(
        reopened
            .promote(
                "tenant-a",
                &staged.external_observation_id,
                "authority-promote",
                &PromotionRequest {
                    expected_commit_seq: staged.commit_seq,
                    reviewer: "authority-reviewer".into(),
                    reason: "verified durable input".into(),
                },
            )
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn promotion_hook_reject_ignores_forged_resident_metadata_before_wal_append() {
    let f = fixture(Action::Reject);
    f.db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .get_mut(&f.staged.external_observation_id)
        .unwrap()
        .tenant_id = "forged-resident-tenant".into();
    let before = crate::engine::claim_lifecycle_tests::wal_bytes(f.root.path());
    let outcome = promote(&f, "authority-rejected");
    assert!(matches!(outcome, Err(Error::Forbidden)), "{outcome:?}");
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(f.root.path()),
        before
    );
    assert_eq!(f.db.metrics().unwrap().commit_seq, f.staged.commit_seq);
}

#[test]
fn promotion_hook_allow_ignores_stale_resident_metadata_through_apply() {
    let f = fixture(Action::AllowKnowledgePromotion);
    f.db.state
        .write()
        .unwrap()
        .knowledge
        .observations
        .get_mut(&f.staged.external_observation_id)
        .unwrap()
        .tenant_id = "stale-resident-tenant".into();
    let promoted = promote(&f, "authority-stale-copy").unwrap();
    let record = f.db.test_knowledge_record(promoted.commit_seq).unwrap();
    assert_eq!(
        record.observation.input.subject,
        "entity:durable-predecessor"
    );
    assert_eq!(promoted.commit_seq, f.staged.commit_seq + 1);
}

#[test]
fn explicit_promotion_predecessor_identity_cannot_fall_back_to_a_valid_resident_copy() {
    let f = fixture(Action::AllowKnowledgePromotion);
    let state = f.db.state.read().unwrap();
    let record = prepare_knowledge_promotion_at(
        &f.db.storage,
        state.commit_seq,
        "tenant-a",
        &f.staged.external_observation_id,
        "explicit-predecessor",
        &PromotionRequest {
            expected_commit_seq: f.staged.commit_seq,
            reviewer: "authority-reviewer".into(),
            reason: "verify explicit identity".into(),
        },
        KnowledgePromotionAdmission {
            committed_at: now_millis(),
            gate: state.hooks.stamp("tenant-a", Stage::KnowledgePromotion),
            event: None,
        },
    )
    .unwrap();
    let mut wrong =
        f.db.test_current_observation(&f.staged.external_observation_id)
            .unwrap();
    wrong.id.push_str("-different");
    assert!(matches!(
        hook_rules::validate_knowledge_promotion_with_predecessor(&state, &record, Some(&wrong)),
        Err(Error::Corruption { ref reason, .. })
            if reason == "knowledge promotion explicit predecessor identity differs"
    ));
    assert_eq!(state.commit_seq, f.staged.commit_seq);
}
