use super::*;
use crate::{
    Action, Clause, FailurePolicy, Field, HookTrustSnapshotV2, Rule, TrustHead, TrustLineage,
    TrustTransitionDocument, TrustedKey, hook_catalog_digest,
};
use ring::signature::{Ed25519KeyPair, KeyPair};

const SEED: [u8; 32] = [23; 32];

fn root() -> (TrustedKeys, Ed25519KeyPair) {
    let signer = Ed25519KeyPair::from_seed_unchecked(&SEED).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "operator-1".into(),
        public_key: signer.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    (roots, signer)
}

fn signed_rule(
    signer: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    action: Action,
) -> (Vec<u8>, Vec<u8>) {
    signed_rule_for(signer, "operator-1", generation, previous, action)
}

fn signed_rule_for(
    signer: &Ed25519KeyPair,
    key_id: &str,
    generation: u64,
    previous: Option<RuleStamp>,
    action: Action,
) -> (Vec<u8>, Vec<u8>) {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: key_id.into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: 5000,
        failure: FailurePolicy::FailClosed,
        clauses: if matches!(&action, Action::Revoke) {
            Vec::new()
        } else {
            vec![Clause {
                field: Field::ResourceKind,
                equals: "resource".into(),
            }]
        },
        action,
    };
    let bytes = serde_json::to_vec(&rule).unwrap();
    let mut signed = super::super::SIGNING_DOMAIN.to_vec();
    signed.extend_from_slice(&bytes);
    (bytes, signer.sign(&signed).as_ref().to_vec())
}

fn rotating_roots() -> (TrustedKeys, Ed25519KeyPair, Ed25519KeyPair, Ed25519KeyPair) {
    let old = Ed25519KeyPair::from_seed_unchecked(&[31; 32]).unwrap();
    let middle = Ed25519KeyPair::from_seed_unchecked(&[37; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[41; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "operator-old".into(),
            public_key: old.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "operator-middle".into(),
            public_key: middle.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "operator-next".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    (roots, old, middle, next)
}

fn signed_transition(
    roots: &TrustedKeys,
    expected: &TrustHead,
    previous: &Ed25519KeyPair,
    next: &Ed25519KeyPair,
    next_key_id: &str,
    catalog_digest: [u8; 32],
) -> (Vec<u8>, Vec<u8>, Vec<u8>, TrustHead) {
    let document = TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: expected.generation() + 1,
        expected_previous_generation: expected.generation(),
        expected_previous_digest: expected.transition_digest().copied(),
        previous_key_id: expected.active_key_id().into(),
        next_key_id: next_key_id.into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", next_key_id).unwrap(),
        catalog_digest,
    };
    let bytes = serde_json::to_vec(&document).unwrap();
    let mut signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
    signed.extend_from_slice(&bytes);
    let previous_signature = previous.sign(&signed).as_ref().to_vec();
    let next_signature = next.sign(&signed).as_ref().to_vec();
    let next_head = roots
        .verify_trust_transition(
            &bytes,
            &previous_signature,
            &next_signature,
            "tenant-a",
            expected,
            catalog_digest,
        )
        .unwrap()
        .next_head();
    (bytes, previous_signature, next_signature, next_head)
}

#[test]
fn replay_preserves_generation_and_revocation_fail_closed() {
    let (roots, signer) = root();
    let parent = SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES);
    let mut live = HookCatalog::new(roots.clone(), &parent);
    let (first, first_signature) = signed_rule(&signer, 1, None, Action::Reject);
    let prepared = live
        .prepare(
            &first,
            &first_signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    let first_stamp = live.apply(prepared).unwrap();
    assert_eq!(first_stamp.generation, 1);
    assert!(
        live.current("tenant-a", Stage::ResourceWrite, 1000)
            .unwrap()
            .is_some()
    );
    let (revoked, revoke_signature) = signed_rule(&signer, 2, Some(first_stamp), Action::Revoke);
    let prepared = live
        .prepare(
            &revoked,
            &revoke_signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    let revoke_stamp = live.apply(prepared).unwrap();
    assert_eq!(
        live.current("tenant-a", Stage::ResourceWrite, 1001)
            .unwrap_err(),
        HookError::Revoked
    );
    let mut recovered = HookCatalog::new(roots, &parent);
    for (bytes, signature, timestamp) in [
        (&first, &first_signature, 1000),
        (&revoked, &revoke_signature, 1001),
    ] {
        let prepared = recovered
            .prepare(
                bytes,
                signature,
                "tenant-a",
                "operator-1",
                Stage::ResourceWrite,
                timestamp,
            )
            .unwrap();
        recovered.apply(prepared).unwrap();
    }
    assert_eq!(
        recovered.stamp("tenant-a", Stage::ResourceWrite),
        Some(revoke_stamp)
    );
    let (renewed, signature) = signed_rule(&signer, 3, Some(revoke_stamp), Action::Reject);
    let prepared = live
        .prepare(
            &renewed,
            &signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1002,
        )
        .unwrap();
    live.apply(prepared).unwrap();
    assert!(
        live.current("tenant-a", Stage::ResourceWrite, 1002)
            .unwrap()
            .is_some()
    );
    drop(live);
    drop(recovered);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn predecessor_and_capacity_reject_before_publication_without_leak() {
    let (roots, signer) = root();
    let (first, signature) = signed_rule(&signer, 1, None, Action::Reject);
    let parent = SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES);
    let mut catalog = HookCatalog::new(roots.clone(), &parent);
    let prepared = catalog
        .prepare(
            &first,
            &signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    assert!(parent.usage().used > 0);
    drop(prepared);
    assert_eq!(parent.usage().used, 0);
    let prepared = catalog
        .prepare(
            &first,
            &signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    let first_stamp = catalog.apply(prepared).unwrap();
    assert!(matches!(
        catalog.prepare(
            &first,
            &signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1001
        ),
        Err(HookError::Invalid)
    ));
    let (wrong, wrong_signature) = signed_rule(&signer, 2, None, Action::Reject);
    assert!(matches!(
        catalog.prepare(
            &wrong,
            &wrong_signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1001
        ),
        Err(HookError::Invalid)
    ));
    let (next, next_signature) = signed_rule(&signer, 2, Some(first_stamp), Action::Reject);
    let stale_prepared = catalog
        .prepare(
            &next,
            &next_signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    let prepared = catalog
        .prepare(
            &next,
            &next_signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    catalog.apply(prepared).unwrap();
    assert_eq!(
        catalog.apply(stale_prepared).unwrap_err(),
        HookError::Invalid
    );
    drop(catalog);
    assert_eq!(parent.usage().used, 0);

    let tiny_parent = SharedMemoryBudget::new(512);
    let tiny = HookCatalog::new(roots, &tiny_parent);
    assert!(matches!(
        tiny.prepare(
            &first,
            &signature,
            "tenant-a",
            "operator-1",
            Stage::ResourceWrite,
            1000
        ),
        Err(HookError::Exhausted)
    ));
    assert_eq!(tiny_parent.usage().used, 0);
}

#[test]
fn rotation_moves_rule_authority_and_stale_transition_cannot_reapply() {
    let (roots, old, _, next) = rotating_roots();
    let genesis = TrustHead::genesis("operator-old");
    let (first, first_signature) = signed_rule_for(&old, "operator-old", 1, None, Action::Reject);
    let verified = roots
        .verify_rule(
            &first,
            &first_signature,
            "tenant-a",
            "operator-old",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    let first_stamp = RuleStamp {
        generation: verified.generation(),
        digest: *verified.digest(),
    };
    let catalog_digest =
        hook_catalog_digest("tenant-a", [Some(first_stamp), None, None, None, None]).unwrap();
    let (document, old_signature, next_signature, next_head) = signed_transition(
        &roots,
        &genesis,
        &old,
        &next,
        "operator-next",
        catalog_digest,
    );
    let lineage = TrustLineage::new(
        "tenant-a",
        "operator-old",
        vec![genesis.clone(), next_head.clone()],
        &roots,
    )
    .unwrap();
    let snapshot = HookTrustSnapshotV2::new(roots, [lineage]).unwrap();
    let parent = SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES);
    let mut catalog = HookCatalog::new_with_snapshot(snapshot.clone(), &parent);
    let prepared_rule = catalog
        .prepare(
            &first,
            &first_signature,
            "tenant-a",
            "operator-old",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    assert_eq!(catalog.apply(prepared_rule).unwrap(), first_stamp);
    let first_transition = catalog
        .prepare_trust_transition(&document, &old_signature, &next_signature, "tenant-a")
        .unwrap();
    let stale_transition = catalog
        .prepare_trust_transition(&document, &old_signature, &next_signature, "tenant-a")
        .unwrap();
    let mut drifted = HookCatalog::new_with_snapshot(snapshot, &parent);
    let prepared_rule = drifted
        .prepare(
            &first,
            &first_signature,
            "tenant-a",
            "operator-old",
            Stage::ResourceWrite,
            1000,
        )
        .unwrap();
    drifted.apply(prepared_rule).unwrap();
    let stale_catalog_transition = drifted
        .prepare_trust_transition(&document, &old_signature, &next_signature, "tenant-a")
        .unwrap();
    let (changed, changed_signature) =
        signed_rule_for(&old, "operator-old", 2, Some(first_stamp), Action::Reject);
    let changed = drifted
        .prepare(
            &changed,
            &changed_signature,
            "tenant-a",
            "operator-old",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    drifted.apply(changed).unwrap();
    assert_eq!(
        drifted
            .apply_trust_transition(stale_catalog_transition)
            .unwrap_err(),
        HookError::Invalid
    );
    let (prepared_before_rotation, prepared_before_rotation_signature) =
        signed_rule_for(&old, "operator-old", 2, Some(first_stamp), Action::Reject);
    let prepared_before_rotation = catalog
        .prepare(
            &prepared_before_rotation,
            &prepared_before_rotation_signature,
            "tenant-a",
            "operator-old",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    assert_eq!(
        catalog.apply_trust_transition(first_transition).unwrap(),
        next_head
    );
    assert_eq!(
        catalog.apply(prepared_before_rotation).unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        catalog.stamp("tenant-a", Stage::ResourceWrite),
        Some(first_stamp)
    );
    assert_eq!(
        catalog
            .apply_trust_transition(stale_transition)
            .unwrap_err(),
        HookError::Invalid
    );
    let (retired, retired_signature) =
        signed_rule_for(&old, "operator-old", 2, Some(first_stamp), Action::Reject);
    assert_eq!(
        catalog
            .prepare(
                &retired,
                &retired_signature,
                "tenant-a",
                "operator-old",
                Stage::ResourceWrite,
                1001,
            )
            .unwrap_err(),
        HookError::Signature
    );
    let (continued, continued_signature) =
        signed_rule_for(&next, "operator-next", 2, Some(first_stamp), Action::Reject);
    let prepared = catalog
        .prepare(
            &continued,
            &continued_signature,
            "tenant-a",
            "operator-next",
            Stage::ResourceWrite,
            1001,
        )
        .unwrap();
    assert_eq!(catalog.apply(prepared).unwrap().generation, 2);
    catalog.finish_recovery().unwrap();
}

#[test]
fn replay_can_cross_signed_intermediate_but_final_fence_is_exact() {
    let (roots, old, middle, next) = rotating_roots();
    let genesis = TrustHead::genesis("operator-old");
    let empty_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let (first, old_signature, middle_signature, middle_head) = signed_transition(
        &roots,
        &genesis,
        &old,
        &middle,
        "operator-middle",
        empty_digest,
    );
    let (second, middle_signature_two, next_signature, next_head) = signed_transition(
        &roots,
        &middle_head,
        &middle,
        &next,
        "operator-next",
        empty_digest,
    );
    let final_lineage =
        TrustLineage::new("tenant-a", "operator-old", vec![next_head.clone()], &roots).unwrap();
    let snapshot = HookTrustSnapshotV2::new(roots.clone(), [final_lineage]).unwrap();
    let parent = SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES);
    let mut catalog = HookCatalog::new_with_snapshot(snapshot.clone(), &parent);
    assert_eq!(catalog.finish_recovery().unwrap_err(), HookError::Invalid);
    assert_eq!(
        catalog
            .prepare_trust_transition(&first, &old_signature, &middle_signature, "tenant-a",)
            .unwrap_err(),
        HookError::Invalid
    );
    let prepared = catalog
        .prepare_trust_transition_for_replay(&first, &old_signature, &middle_signature, "tenant-a")
        .unwrap();
    catalog.apply_trust_transition(prepared).unwrap();
    assert_eq!(catalog.finish_recovery().unwrap_err(), HookError::Invalid);
    let prepared = catalog
        .prepare_trust_transition_for_replay(
            &second,
            &middle_signature_two,
            &next_signature,
            "tenant-a",
        )
        .unwrap();
    catalog.apply_trust_transition(prepared).unwrap();
    assert_eq!(catalog.trust_head("tenant-a"), Some(&next_head));
    catalog.finish_recovery().unwrap();

    let mut missing = HookCatalog::new_with_snapshot(snapshot, &parent);
    assert_eq!(missing.finish_recovery().unwrap_err(), HookError::Invalid);
    let prepared = missing
        .prepare_trust_transition_for_replay(&first, &old_signature, &middle_signature, "tenant-a")
        .unwrap();
    missing.apply_trust_transition(prepared).unwrap();
    assert_eq!(missing.finish_recovery().unwrap_err(), HookError::Invalid);

    let planned = TrustLineage::new(
        "tenant-a",
        "operator-old",
        vec![genesis, middle_head.clone()],
        &roots,
    )
    .unwrap();
    let mut dual = HookCatalog::new_with_snapshot(
        HookTrustSnapshotV2::new(roots, [planned]).unwrap(),
        &parent,
    );
    dual.finish_recovery().unwrap();
    let prepared = dual
        .prepare_trust_transition(&first, &old_signature, &middle_signature, "tenant-a")
        .unwrap();
    dual.apply_trust_transition(prepared).unwrap();
    assert_eq!(dual.trust_head("tenant-a"), Some(&middle_head));
    dual.finish_recovery().unwrap();
}

#[test]
fn tenant_transition_does_not_move_another_tenant_authority() {
    let old = Ed25519KeyPair::from_seed_unchecked(&[73; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[79; 32]).unwrap();
    let tenant_b = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "operator-old".into(),
            public_key: old.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "operator-next".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-b".into(),
            key_id: "operator-b".into(),
            public_key: tenant_b.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    let genesis_a = TrustHead::genesis("operator-old");
    let empty_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let (document, old_signature, next_signature, next_head) = signed_transition(
        &roots,
        &genesis_a,
        &old,
        &next,
        "operator-next",
        empty_digest,
    );
    let lineage_a = TrustLineage::new(
        "tenant-a",
        "operator-old",
        vec![genesis_a, next_head.clone()],
        &roots,
    )
    .unwrap();
    let genesis_b = TrustHead::genesis("operator-b");
    let lineage_b =
        TrustLineage::new("tenant-b", "operator-b", vec![genesis_b.clone()], &roots).unwrap();
    let parent = SharedMemoryBudget::new(HOOK_CATALOG_MEMORY_BYTES);
    let mut catalog = HookCatalog::new_with_snapshot(
        HookTrustSnapshotV2::new(roots, [lineage_a, lineage_b]).unwrap(),
        &parent,
    );
    let prepared = catalog
        .prepare_trust_transition(&document, &old_signature, &next_signature, "tenant-a")
        .unwrap();
    catalog.apply_trust_transition(prepared).unwrap();
    assert_eq!(catalog.trust_head("tenant-a"), Some(&next_head));
    assert_eq!(catalog.trust_head("tenant-b"), Some(&genesis_b));
    catalog.finish_recovery().unwrap();
}
