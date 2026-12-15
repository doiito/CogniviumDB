use super::*;
use crate::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

fn fixture() -> (TrustedKeys, Ed25519KeyPair, Ed25519KeyPair) {
    let previous = Ed25519KeyPair::from_seed_unchecked(&[41; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[42; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "old-key".into(),
            public_key: previous.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "new-key".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    (roots, previous, next)
}

fn signatures(
    document: &[u8],
    previous: &Ed25519KeyPair,
    next: &Ed25519KeyPair,
) -> (Vec<u8>, Vec<u8>) {
    let mut signed = TRANSITION_SIGNING_DOMAIN.to_vec();
    signed.extend_from_slice(document);
    (
        previous.sign(&signed).as_ref().to_vec(),
        next.sign(&signed).as_ref().to_vec(),
    )
}

fn transition_document(roots: &TrustedKeys, catalog_digest: [u8; 32]) -> Vec<u8> {
    serde_json::to_vec(&TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 1,
        expected_previous_generation: 0,
        expected_previous_digest: None,
        previous_key_id: "old-key".into(),
        next_key_id: "new-key".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "new-key").unwrap(),
        catalog_digest,
    })
    .unwrap()
}

#[test]
fn dual_signature_transition_binds_roots_catalog_and_next_head() {
    let (roots, previous, next) = fixture();
    let stamps = [
        Some(RuleStamp {
            generation: 3,
            digest: [1; 32],
        }),
        None,
        Some(RuleStamp {
            generation: 2,
            digest: [2; 32],
        }),
        None,
        None,
    ];
    let catalog_digest = hook_catalog_digest("tenant-a", stamps).unwrap();
    let document = transition_document(&roots, catalog_digest);
    let (previous_signature, next_signature) = signatures(&document, &previous, &next);
    let verified = roots
        .verify_trust_transition(
            &document,
            &previous_signature,
            &next_signature,
            "tenant-a",
            &TrustHead::genesis("old-key"),
            catalog_digest,
        )
        .unwrap();
    assert_eq!(verified.document().generation, 1);
    assert_ne!(*verified.digest(), [0; 32]);
    let next_head = verified.next_head();
    assert_eq!(next_head.generation(), 1);
    assert_eq!(next_head.active_key_id(), "new-key");
    assert_eq!(next_head.transition_digest(), Some(verified.digest()));

    let lineage = TrustLineage::new(
        "tenant-a",
        "old-key",
        vec![TrustHead::genesis("old-key"), next_head.clone()],
        &roots,
    )
    .unwrap();
    assert!(lineage.accepts(&TrustHead::genesis("old-key")));
    assert!(lineage.accepts(&next_head));
    assert_eq!(lineage.genesis_head().active_key_id(), "old-key");
}

#[test]
fn transition_rejects_each_untrusted_or_stale_binding() {
    let (roots, previous, next) = fixture();
    let catalog_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let document = transition_document(&roots, catalog_digest);
    let (previous_signature, next_signature) = signatures(&document, &previous, &next);
    let verify = |document: &[u8],
                  previous_signature: &[u8],
                  next_signature: &[u8],
                  head: &TrustHead,
                  catalog: [u8; 32]| {
        roots.verify_trust_transition(
            document,
            previous_signature,
            next_signature,
            "tenant-a",
            head,
            catalog,
        )
    };
    let mut changed = document.clone();
    changed.push(b' ');
    assert_eq!(
        verify(
            &changed,
            &previous_signature,
            &next_signature,
            &TrustHead::genesis("old-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Signature
    );
    let wrong_previous = previous.sign(b"wrong");
    assert_eq!(
        verify(
            &document,
            wrong_previous.as_ref(),
            &next_signature,
            &TrustHead::genesis("old-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Signature
    );
    let wrong_next = next.sign(b"wrong");
    assert_eq!(
        verify(
            &document,
            &previous_signature,
            wrong_next.as_ref(),
            &TrustHead::genesis("old-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Signature
    );
    assert_eq!(
        verify(
            &document,
            &previous_signature,
            &next_signature,
            &TrustHead::genesis("new-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        verify(
            &document,
            &previous_signature,
            &next_signature,
            &TrustHead::from_transition(1, [0; 32], "old-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        verify(
            &document,
            &previous_signature,
            &next_signature,
            &TrustHead::genesis("old-key"),
            [9; 32]
        )
        .unwrap_err(),
        HookError::Invalid
    );
    assert!(matches!(
        verify(
            &vec![b'x'; MAX_TRUST_TRANSITION_BYTES + 1],
            &previous_signature,
            &next_signature,
            &TrustHead::genesis("old-key"),
            catalog_digest
        ),
        Err(HookError::Invalid)
    ));

    let mut wrong_digest: TrustTransitionDocument = serde_json::from_slice(&document).unwrap();
    wrong_digest.next_public_key_digest = [7; 32];
    let wrong_document = serde_json::to_vec(&wrong_digest).unwrap();
    let (old_signature, new_signature) = signatures(&wrong_document, &previous, &next);
    assert_eq!(
        verify(
            &wrong_document,
            &old_signature,
            &new_signature,
            &TrustHead::genesis("old-key"),
            catalog_digest
        )
        .unwrap_err(),
        HookError::Invalid
    );
}

#[test]
fn catalog_and_lineage_encoding_are_ordered_tenant_bound_and_strict() {
    let (roots, _, _) = fixture();
    let empty = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    assert_eq!(empty, hook_catalog_digest("tenant-a", [None; 5]).unwrap());
    assert_ne!(empty, hook_catalog_digest("tenant-b", [None; 5]).unwrap());
    let mut stamps = [None; 5];
    stamps[4] = Some(RuleStamp {
        generation: 1,
        digest: [5; 32],
    });
    assert_ne!(empty, hook_catalog_digest("tenant-a", stamps).unwrap());
    assert!(hook_catalog_digest("bad tenant", [None; 5]).is_err());
    let mut invalid_stamps = [None; 5];
    invalid_stamps[0] = Some(RuleStamp {
        generation: 0,
        digest: [1; 32],
    });
    assert_eq!(
        hook_catalog_digest("tenant-a", invalid_stamps).unwrap_err(),
        HookError::Invalid
    );

    assert!(TrustLineage::new("tenant-a", "old-key", Vec::new(), &roots).is_err());
    assert!(
        TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![TrustHead::genesis("new-key")],
            &roots
        )
        .is_err()
    );
    assert!(
        TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![
                TrustHead::genesis("old-key"),
                TrustHead::from_transition(2, [2; 32], "new-key")
            ],
            &roots
        )
        .is_err()
    );
    assert!(
        TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![
                TrustHead::genesis("old-key"),
                TrustHead::from_transition(1, [2; 32], "old-key")
            ],
            &roots
        )
        .is_err()
    );
}

#[test]
fn transition_rejects_unknown_fields_missing_roots_and_cross_tenant_roots() {
    let (roots, previous, next) = fixture();
    let catalog_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let document = transition_document(&roots, catalog_digest);

    let mut unknown_field = document.clone();
    assert_eq!(unknown_field.pop(), Some(b'}'));
    unknown_field.extend_from_slice(br#","unexpected":true}"#);
    assert!(serde_json::from_slice::<serde_json::Value>(&unknown_field).is_ok());
    let (previous_signature, next_signature) = signatures(&unknown_field, &previous, &next);
    assert_eq!(
        roots
            .verify_trust_transition(
                &unknown_field,
                &previous_signature,
                &next_signature,
                "tenant-a",
                &TrustHead::genesis("old-key"),
                catalog_digest,
            )
            .unwrap_err(),
        HookError::Invalid
    );

    let old_only = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "old-key".into(),
        public_key: previous.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let (previous_signature, next_signature) = signatures(&document, &previous, &next);
    assert_eq!(
        old_only
            .verify_trust_transition(
                &document,
                &previous_signature,
                &next_signature,
                "tenant-a",
                &TrustHead::genesis("old-key"),
                catalog_digest,
            )
            .unwrap_err(),
        HookError::Signature
    );

    let cross_tenant = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "old-key".into(),
            public_key: previous.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-b".into(),
            key_id: "new-key".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    assert_eq!(
        cross_tenant
            .verify_trust_transition(
                &document,
                &previous_signature,
                &next_signature,
                "tenant-a",
                &TrustHead::genesis("old-key"),
                catalog_digest,
            )
            .unwrap_err(),
        HookError::Signature
    );

    let alias_roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "old-key".into(),
            public_key: previous.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "new-key".into(),
            public_key: previous.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    let alias_document = transition_document(&alias_roots, catalog_digest);
    let alias_signature = signatures(&alias_document, &previous, &previous);
    assert_eq!(
        alias_roots
            .verify_trust_transition(
                &alias_document,
                &alias_signature.0,
                &alias_signature.1,
                "tenant-a",
                &TrustHead::genesis("old-key"),
                catalog_digest,
            )
            .unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![
                TrustHead::genesis("old-key"),
                TrustHead::from_transition(1, [3; 32], "new-key"),
            ],
            &alias_roots,
        )
        .unwrap_err(),
        HookError::Invalid
    );
}

#[test]
fn verified_transition_head_chains_into_the_next_generation() {
    let previous = Ed25519KeyPair::from_seed_unchecked(&[51; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[52; 32]).unwrap();
    let final_key = Ed25519KeyPair::from_seed_unchecked(&[53; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-1".into(),
            public_key: previous.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-2".into(),
            public_key: next.public_key().as_ref().try_into().unwrap(),
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-3".into(),
            public_key: final_key.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    let catalog_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let first_document = serde_json::to_vec(&TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 1,
        expected_previous_generation: 0,
        expected_previous_digest: None,
        previous_key_id: "key-1".into(),
        next_key_id: "key-2".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "key-2").unwrap(),
        catalog_digest,
    })
    .unwrap();
    let (previous_signature, next_signature) = signatures(&first_document, &previous, &next);
    let first = roots
        .verify_trust_transition(
            &first_document,
            &previous_signature,
            &next_signature,
            "tenant-a",
            &TrustHead::genesis("key-1"),
            catalog_digest,
        )
        .unwrap();

    let second_document = serde_json::to_vec(&TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 2,
        expected_previous_generation: 1,
        expected_previous_digest: Some(*first.digest()),
        previous_key_id: "key-2".into(),
        next_key_id: "key-3".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "key-3").unwrap(),
        catalog_digest,
    })
    .unwrap();
    let (next_signature, final_signature) = signatures(&second_document, &next, &final_key);
    let second = roots
        .verify_trust_transition(
            &second_document,
            &next_signature,
            &final_signature,
            "tenant-a",
            &first.next_head(),
            catalog_digest,
        )
        .unwrap();
    assert_eq!(second.next_head().generation(), 2);
    assert_eq!(second.next_head().active_key_id(), "key-3");
    assert_ne!(first.digest(), second.digest());
}

#[test]
fn v2_snapshot_requires_exact_tenant_coverage_and_revalidates_lineages() {
    let (roots, _, _) = fixture();
    let lineage = TrustLineage::new(
        "tenant-a",
        "old-key",
        vec![TrustHead::genesis("old-key")],
        &roots,
    )
    .unwrap();
    let snapshot = HookTrustSnapshotV2::new(roots.clone(), [lineage.clone()]).unwrap();
    assert_eq!(snapshot.lineage_count(), 1);
    assert!(snapshot.roots().contains_key("tenant-a", "new-key"));
    assert_eq!(
        snapshot.lineage("tenant-a").unwrap().genesis_key_id(),
        "old-key"
    );
    let (snapshot_roots, snapshot_lineages) = snapshot.into_parts();
    assert!(snapshot_roots.contains_key("tenant-a", "old-key"));
    assert_eq!(snapshot_lineages.len(), 1);

    assert!(HookTrustSnapshotV2::new(roots.clone(), [lineage.clone(), lineage.clone()]).is_err());
    assert!(HookTrustSnapshotV2::new(roots.clone(), []).is_err());

    let extra_tenant = Ed25519KeyPair::from_seed_unchecked(&[61; 32]).unwrap();
    let roots_with_extra_tenant = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "old-key".into(),
            public_key: [41; 32],
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "new-key".into(),
            public_key: [42; 32],
        },
        TrustedKey {
            tenant: "tenant-b".into(),
            key_id: "key-b".into(),
            public_key: extra_tenant.public_key().as_ref().try_into().unwrap(),
        },
    ])
    .unwrap();
    assert!(HookTrustSnapshotV2::new(roots_with_extra_tenant, [lineage.clone()]).is_err());

    let missing_head_root = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "old-key".into(),
        public_key: [41; 32],
    }])
    .unwrap();
    let planned = TrustLineage::new(
        "tenant-a",
        "old-key",
        vec![
            TrustHead::genesis("old-key"),
            TrustHead::from_transition(1, [7; 32], "new-key"),
        ],
        &roots,
    )
    .unwrap();
    assert!(HookTrustSnapshotV2::new(missing_head_root, [planned]).is_err());
}

#[test]
fn v2_snapshot_digest_is_canonical_complete_and_redacted() {
    let a_old = Ed25519KeyPair::from_seed_unchecked(&[81; 32]).unwrap();
    let a_next = Ed25519KeyPair::from_seed_unchecked(&[82; 32]).unwrap();
    let b_key = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
    let root = |tenant: &str, key_id: &str, key: &Ed25519KeyPair| TrustedKey {
        tenant: tenant.into(),
        key_id: key_id.into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    };
    let roots = TrustedKeys::from_operator_roots([
        root("tenant-b", "key-b", &b_key),
        root("tenant-a", "key-next", &a_next),
        root("tenant-a", "key-old", &a_old),
    ])
    .unwrap();
    let a_genesis = TrustHead::genesis("key-old");
    let a_future = TrustHead::from_transition(1, [91; 32], "key-next");
    let lineage_a = TrustLineage::new(
        "tenant-a",
        "key-old",
        vec![a_genesis.clone(), a_future.clone()],
        &roots,
    )
    .unwrap();
    let lineage_b = TrustLineage::new(
        "tenant-b",
        "key-b",
        vec![TrustHead::genesis("key-b")],
        &roots,
    )
    .unwrap();
    let first =
        HookTrustSnapshotV2::new(roots.clone(), [lineage_b.clone(), lineage_a.clone()]).unwrap();

    let reordered_roots = TrustedKeys::from_operator_roots([
        root("tenant-a", "key-old", &a_old),
        root("tenant-a", "key-next", &a_next),
        root("tenant-b", "key-b", &b_key),
    ])
    .unwrap();
    let reordered_a = TrustLineage::new(
        "tenant-a",
        "key-old",
        vec![a_genesis.clone(), a_future.clone()],
        &reordered_roots,
    )
    .unwrap();
    let reordered_b = TrustLineage::new(
        "tenant-b",
        "key-b",
        vec![TrustHead::genesis("key-b")],
        &reordered_roots,
    )
    .unwrap();
    let reordered = HookTrustSnapshotV2::new(reordered_roots, [reordered_a, reordered_b]).unwrap();
    let digest = first.canonical_digest().unwrap();
    assert_eq!(digest, reordered.canonical_digest().unwrap());
    assert_eq!(digest.algorithm, "blake3");
    assert_eq!(digest.value.len(), 64);

    let lineage_digest = |genesis_key_id: &str, accepted_heads: Vec<TrustHead>| {
        HookTrustSnapshotV2::new(
            roots.clone(),
            [
                TrustLineage::new("tenant-a", genesis_key_id, accepted_heads, &roots).unwrap(),
                lineage_b.clone(),
            ],
        )
        .unwrap()
        .canonical_digest()
        .unwrap()
    };
    let one_future = lineage_digest(
        "key-old",
        vec![TrustHead::from_transition(1, [91; 32], "key-next")],
    );
    assert_ne!(
        one_future,
        lineage_digest(
            "key-old",
            vec![TrustHead::from_transition(2, [91; 32], "key-next")]
        )
    );
    assert_ne!(
        one_future,
        lineage_digest(
            "key-old",
            vec![TrustHead::from_transition(1, [92; 32], "key-next")]
        )
    );
    assert_ne!(
        one_future,
        lineage_digest(
            "key-old",
            vec![TrustHead::from_transition(1, [91; 32], "key-old")]
        )
    );
    assert_ne!(
        digest,
        lineage_digest("key-next", vec![TrustHead::genesis("key-next")])
    );

    let single = HookTrustSnapshotV2::new(
        roots.clone(),
        [
            TrustLineage::new("tenant-a", "key-old", vec![a_genesis], &roots).unwrap(),
            lineage_b.clone(),
        ],
    )
    .unwrap();
    assert_ne!(digest, single.canonical_digest().unwrap());

    let changed_roots = TrustedKeys::from_operator_roots([
        root("tenant-a", "key-old", &a_old),
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "key-next".into(),
            public_key: [99; 32],
        },
        root("tenant-b", "key-b", &b_key),
    ])
    .unwrap();
    let changed = HookTrustSnapshotV2::new(
        changed_roots.clone(),
        [
            TrustLineage::new(
                "tenant-a",
                "key-old",
                vec![
                    TrustHead::genesis("key-old"),
                    TrustHead::from_transition(1, [91; 32], "key-next"),
                ],
                &changed_roots,
            )
            .unwrap(),
            TrustLineage::new(
                "tenant-b",
                "key-b",
                vec![TrustHead::genesis("key-b")],
                &changed_roots,
            )
            .unwrap(),
        ],
    )
    .unwrap();
    assert_ne!(digest, changed.canonical_digest().unwrap());
    let debug = format!("{first:?}");
    assert!(!debug.contains(&digest.value));
    assert!(!debug.contains("key-old"));
}

fn planned_snapshots() -> (
    HookTrustSnapshotV2,
    HookTrustSnapshotV2,
    HookTrustSnapshotV2,
    Vec<u8>,
    Vec<u8>,
    Vec<u8>,
) {
    let previous = Ed25519KeyPair::from_seed_unchecked(&[101; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[102; 32]).unwrap();
    let previous_root = TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "old-key".into(),
        public_key: previous.public_key().as_ref().try_into().unwrap(),
    };
    let next_root = TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "new-key".into(),
        public_key: next.public_key().as_ref().try_into().unwrap(),
    };
    let current_roots = TrustedKeys::from_operator_roots([previous_root.clone()]).unwrap();
    let candidate_roots = TrustedKeys::from_operator_roots([previous_root, next_root]).unwrap();
    let current = HookTrustSnapshotV2::new(
        current_roots.clone(),
        [TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![TrustHead::genesis("old-key")],
            &current_roots,
        )
        .unwrap()],
    )
    .unwrap();
    let catalog_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let document = transition_document(&candidate_roots, catalog_digest);
    let (previous_signature, next_signature) = signatures(&document, &previous, &next);
    let verified = candidate_roots
        .verify_trust_transition(
            &document,
            &previous_signature,
            &next_signature,
            "tenant-a",
            &TrustHead::genesis("old-key"),
            catalog_digest,
        )
        .unwrap();
    let dual = HookTrustSnapshotV2::new(
        candidate_roots.clone(),
        [TrustLineage::new(
            "tenant-a",
            "old-key",
            vec![TrustHead::genesis("old-key"), verified.next_head()],
            &candidate_roots,
        )
        .unwrap()],
    )
    .unwrap();
    let next_head = dual.lineage("tenant-a").unwrap().accepted_heads()[1].clone();
    let hardened = HookTrustSnapshotV2::new(
        candidate_roots.clone(),
        [TrustLineage::new("tenant-a", "old-key", vec![next_head], &candidate_roots).unwrap()],
    )
    .unwrap();
    (
        current,
        dual,
        hardened,
        document,
        previous_signature,
        next_signature,
    )
}

#[test]
fn snapshot_planner_accepts_exact_migrate_prepare_and_harden_sequence() {
    let (current, dual, hardened, document, previous_signature, next_signature) =
        planned_snapshots();
    let migration = current
        .plan_migration_from(current.roots())
        .expect("single genesis snapshot is a valid migration");
    assert_eq!(migration.kind(), HookTrustSnapshotPlanKind::Migrate);
    assert_eq!(migration.tenant(), None);
    assert_eq!(
        migration.source_digest(),
        &current.roots().canonical_digest().unwrap()
    );
    assert_eq!(
        migration.candidate_digest(),
        &current.canonical_digest().unwrap()
    );

    let prepare = current
        .plan_prepare_to(&dual, &document, &previous_signature, &next_signature)
        .expect("exact signed dual candidate is valid");
    assert_eq!(prepare.kind(), HookTrustSnapshotPlanKind::Prepare);
    assert_eq!(prepare.tenant(), Some("tenant-a"));
    assert_eq!(
        prepare.verified_transition().unwrap().next_head(),
        dual.lineage("tenant-a").unwrap().accepted_heads()[1]
    );
    assert!(!format!("{prepare:?}").contains("old-key"));

    let harden = dual
        .plan_harden_to(&hardened)
        .expect("exact next-only candidate is valid");
    assert_eq!(harden.kind(), HookTrustSnapshotPlanKind::Harden);
    assert_eq!(harden.tenant(), Some("tenant-a"));
    assert_eq!(
        harden.candidate_digest(),
        &hardened.canonical_digest().unwrap()
    );
}

#[test]
fn snapshot_planner_rejects_root_lineage_signature_and_direction_drift() {
    let (current, dual, hardened, document, previous_signature, next_signature) =
        planned_snapshots();
    assert_eq!(
        dual.plan_migration_from(dual.roots()).unwrap_err(),
        HookError::Invalid
    );
    let mut bad_signature = next_signature.clone();
    bad_signature[0] ^= 1;
    assert_eq!(
        current
            .plan_prepare_to(&dual, &document, &previous_signature, &bad_signature)
            .unwrap_err(),
        HookError::Signature
    );
    assert_eq!(
        dual.plan_prepare_to(&hardened, &document, &previous_signature, &next_signature)
            .unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        current.plan_harden_to(&hardened).unwrap_err(),
        HookError::Invalid
    );
    assert_eq!(
        dual.plan_harden_to(&current).unwrap_err(),
        HookError::Invalid
    );

    let changed_roots = TrustedKeys::from_operator_roots([
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "old-key".into(),
            public_key: [103; 32],
        },
        TrustedKey {
            tenant: "tenant-a".into(),
            key_id: "new-key".into(),
            public_key: *dual
                .roots()
                .operator_roots()
                .find(|(_, key_id, _)| *key_id == "new-key")
                .unwrap()
                .2,
        },
    ])
    .unwrap();
    let changed_candidate = HookTrustSnapshotV2::new(
        changed_roots.clone(),
        [TrustLineage::new(
            "tenant-a",
            "old-key",
            dual.lineage("tenant-a").unwrap().accepted_heads().to_vec(),
            &changed_roots,
        )
        .unwrap()],
    )
    .unwrap();
    assert_eq!(
        current
            .plan_prepare_to(
                &changed_candidate,
                &document,
                &previous_signature,
                &next_signature,
            )
            .unwrap_err(),
        HookError::Invalid
    );
}
