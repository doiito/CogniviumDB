//! The encrypted endpoint must not depend on a resident Observation copy.
use super::*;

#[test]
fn encrypted_promotion_hook_uses_durable_predecessor_after_resident_eviction() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[82; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let config = encrypted_config(root.path(), roots);
    let runtime = encrypted_runtime();
    let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    db.publish_object_policy(
        &principal("admin-a", true),
        "promotion-authority-policy",
        &policy_request(1, None, "admin-a"),
    )
    .unwrap();
    db.publish_hook_rule(
        &principal("admin-a", false),
        "promotion-authority-hook",
        &signed_rule_request(
            &key,
            Stage::KnowledgePromotion,
            vec![
                Clause {
                    field: Field::KnowledgeSubject,
                    equals: "entity:encrypted-authority".into(),
                },
                Clause {
                    field: Field::KnowledgePredicate,
                    equals: "supports".into(),
                },
            ],
            Action::AllowKnowledgePromotion,
        ),
    )
    .unwrap();
    let mut input = crate::engine::tests::input();
    input.subject = "entity:encrypted-authority".into();
    input.predicate = "supports".into();
    input.confidence = 0.1;
    let staged = db
        .ingest("tenant-a", "promotion-authority-stage", input)
        .unwrap();
    assert_eq!(staged.status, ObservationStatus::ReviewRequired);
    let request = PromotionRequest {
        expected_commit_seq: staged.commit_seq,
        reviewer: "encrypted-authority-reviewer".into(),
        reason: "verified durable input".into(),
    };
    db.runtime
        .evict_observation_copy_for_test("tenant-a", &staged.external_observation_id)
        .unwrap();
    let promoted = db
        .promote(
            "tenant-a",
            &staged.external_observation_id,
            "promotion-authority-commit",
            &request,
        )
        .unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);
    assert_eq!(promoted.commit_seq, staged.commit_seq + 1);
    let metrics = db.metrics().unwrap();
    assert_eq!(metrics.wal_head, promoted.commit_seq);
    assert_eq!(metrics.storage_head, promoted.commit_seq);
    assert_eq!(metrics.state_head, promoted.commit_seq);
    assert_eq!(metrics.transaction_memory.used, 0);
    assert!(metrics.ready);
    drop(db);
    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert!(
        reopened
            .promote(
                "tenant-a",
                &staged.external_observation_id,
                "promotion-authority-commit",
                &request,
            )
            .unwrap()
            .idempotent_replay
    );
    let metrics = reopened.metrics().unwrap();
    assert_eq!(metrics.wal_head, promoted.commit_seq);
    assert_eq!(metrics.storage_head, promoted.commit_seq);
    assert_eq!(metrics.state_head, promoted.commit_seq);
    assert_eq!(metrics.transaction_memory.used, 0);
}
