use crate::engine::test_tempdir as tempfile;
use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    HookTrustSnapshotV2, TrustHead, TrustLineage, TrustTransitionDocument, TrustedKey, TrustedKeys,
    hook_catalog_digest,
};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;
#[cfg(feature = "fault-injection")]
use crate::engine::{HookCommitFaultPoint, HookTrustCommitFaultController};
#[cfg(feature = "fault-injection")]
use cognivium_testkit::fault::FaultAction;

fn roots() -> TrustedKeys {
    let old = Ed25519KeyPair::from_seed_unchecked(&[101; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[103; 32]).unwrap();
    TrustedKeys::from_operator_roots([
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
    .unwrap()
}

fn config(
    path: &std::path::Path,
    roots: &TrustedKeys,
    accepted_heads: Vec<TrustHead>,
) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_snapshot = Some(
        HookTrustSnapshotV2::new(
            roots.clone(),
            [TrustLineage::new("tenant-a", "key-old", accepted_heads, roots).unwrap()],
        )
        .unwrap(),
    );
    config
}

fn runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

fn transition(roots: &TrustedKeys) -> (HookTrustTransitionChange, TrustHead) {
    let old = Ed25519KeyPair::from_seed_unchecked(&[101; 32]).unwrap();
    let next = Ed25519KeyPair::from_seed_unchecked(&[103; 32]).unwrap();
    let genesis = TrustHead::genesis("key-old");
    let catalog_digest = hook_catalog_digest("tenant-a", [None; 5]).unwrap();
    let document = TrustTransitionDocument {
        format: "cognivium.hook-trust-transition.v1".into(),
        tenant: "tenant-a".into(),
        generation: 1,
        expected_previous_generation: 0,
        expected_previous_digest: None,
        previous_key_id: "key-old".into(),
        next_key_id: "key-next".into(),
        next_public_key_digest: roots.public_key_digest("tenant-a", "key-next").unwrap(),
        catalog_digest,
    };
    let exact = serde_json::to_string(&document).unwrap();
    let mut signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
    signed.extend_from_slice(exact.as_bytes());
    let previous_signature = old.sign(&signed);
    let next_signature = next.sign(&signed);
    let next_head = roots
        .verify_trust_transition(
            exact.as_bytes(),
            previous_signature.as_ref(),
            next_signature.as_ref(),
            "tenant-a",
            &genesis,
            catalog_digest,
        )
        .unwrap()
        .next_head();
    (
        HookTrustTransitionChange {
            document: exact,
            previous_signature_base64: STANDARD_NO_PAD.encode(previous_signature.as_ref()),
            next_signature_base64: STANDARD_NO_PAD.encode(next_signature.as_ref()),
        },
        next_head,
    )
}

fn transition_record(change: HookTrustTransitionChange) -> IntegrationRecord {
    let committed_at = now_millis();
    let aggregate_id = crate::engine::hook_trust::identity("tenant-a");
    IntegrationRecord {
        decoded_memory: None,
        format_version: 14,
        commit_seq: 1,
        committed_at,
        tenant_id: "tenant-a".into(),
        idempotency_key: "encrypted-hook-trust-rotate".into(),
        request_digest: Some("ab".repeat(32)),
        hook_stamp: None,
        operation: IntegrationOperation::RotateHookTrust {
            change: Box::new(change),
        },
        audit: AuditEvent {
            id: "audit:encrypted-hook-trust-rotate".into(),
            tenant_id: "tenant-a".into(),
            action: "security.hook.trust.rotate".into(),
            subject: "operator".into(),
            object_ids: vec![aggregate_id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq: 1,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: "outbox:encrypted-hook-trust-rotate".into(),
            tenant_id: "tenant-a".into(),
            event_type: "security.hook.trust.rotated".into(),
            aggregate_id,
            commit_seq: 1,
            created_at: committed_at,
            hook: None,
        }),
    }
}

#[test]
fn encrypted_empty_bootstrap_accepts_genesis_or_dual_but_rejects_unreplayed_new_head() {
    let root = tempfile::tempdir().unwrap();
    let roots = roots();
    let genesis = TrustHead::genesis("key-old");
    let future = TrustHead::from_transition(1, [0xa7; 32], "key-next");

    EncryptedDatabase::open(
        config(&root.path().join("genesis"), &roots, vec![genesis.clone()]),
        runtime(),
    )
    .unwrap();
    EncryptedDatabase::open(
        config(
            &root.path().join("dual"),
            &roots,
            vec![genesis, future.clone()],
        ),
        runtime(),
    )
    .unwrap();
    assert!(
        EncryptedDatabase::open(
            config(&root.path().join("future"), &roots, vec![future]),
            runtime(),
        )
        .is_err()
    );
}

#[test]
fn encrypted_format14_recovers_before_and_after_state_apply_failures() {
    let root = tempfile::tempdir().unwrap();
    let roots = roots();
    let (change, next_head) = transition(&roots);
    let genesis = TrustHead::genesis("key-old");

    for (name, fault) in [
        ("success", CommitFault::None),
        ("after-wal", CommitFault::AfterWalAppend),
        ("after-state", CommitFault::AfterStateApply),
    ] {
        let path = root.path().join(name);
        let dual = config(&path, &roots, vec![genesis.clone(), next_head.clone()]);
        let database = EncryptedDatabase::open(dual, runtime()).unwrap();
        let result = database
            .runtime
            .test_commit_hook_trust_transition(transition_record(change.clone()), fault);
        if fault == CommitFault::None {
            let response = result.unwrap();
            assert_eq!(response.version, 1);
            assert_eq!(response.commit_seq, 1);
        } else {
            assert!(result.is_err());
        }
        if fault == CommitFault::None {
            let checkpoint = database
                .checkpoint(
                    EncryptedCheckpointOptions {
                        mode: EncryptedCheckpointMode::Advance,
                        deadline: Deadline::after(Duration::from_secs(30)),
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            assert_eq!(checkpoint.checkpoint_seq, Some(1));
            let backup = root.path().join("success-backup");
            let manifest = database.backup(&backup).unwrap();
            assert_eq!(manifest.commit_seq, 1);
            assert_eq!(manifest.format_version, 2);
            assert_eq!(
                manifest.hook_trust_snapshot_digest,
                config(&path, &roots, vec![genesis.clone(), next_head.clone()])
                    .hook_trust_snapshot
                    .as_ref()
                    .map(HookTrustSnapshotV2::canonical_digest)
                    .transpose()
                    .unwrap()
            );
            let restored_path = root.path().join("success-restored");
            let prematurely_hardened = config(&restored_path, &roots, vec![next_head.clone()]);
            assert!(matches!(
                EncryptedDatabase::restore(&backup, prematurely_hardened, runtime()),
                Err(Error::CodedConflict { code, .. }) if code == "HOOK_TRUST_SNAPSHOT_MISMATCH"
            ));
            assert!(!restored_path.exists());
            let restore_config = config(
                &restored_path,
                &roots,
                vec![genesis.clone(), next_head.clone()],
            );
            assert_eq!(
                EncryptedDatabase::restore(&backup, restore_config, runtime())
                    .unwrap()
                    .commit_seq,
                1
            );
            let restored_config = config(&restored_path, &roots, vec![next_head.clone()]);
            let restored = EncryptedDatabase::open(restored_config, runtime()).unwrap();
            assert_eq!(restored.commit_seq().unwrap(), 1);
            assert_eq!(
                restored
                    .runtime
                    .test_integration_record(1)
                    .unwrap()
                    .format_version,
                14
            );
        }
        drop(database);

        let hardened = config(&path, &roots, vec![next_head.clone()]);
        let reopened = EncryptedDatabase::open(hardened, runtime()).unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 1, "{name}");
        assert_eq!(
            reopened
                .runtime
                .test_integration_record(1)
                .unwrap()
                .format_version,
            14
        );
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn encrypted_hook_trust_adapter_preserves_prewal_health_and_fences_uncertain_commits() {
    let root = tempfile::tempdir().unwrap();
    let roots = roots();
    let (change, next_head) = transition(&roots);
    let genesis = TrustHead::genesis("key-old");

    for point in [
        HookCommitFaultPoint::BeforeWal,
        HookCommitFaultPoint::AfterWal,
        HookCommitFaultPoint::AfterState,
    ] {
        let path = root.path().join(format!("adapter-{point:?}"));
        let controller = HookTrustCommitFaultController::default();
        controller.arm(point, 1, FaultAction::Error).unwrap();
        let mut dual = config(&path, &roots, vec![genesis.clone(), next_head.clone()]);
        dual.hook_trust_commit_faults = Some(controller.clone());
        let database = EncryptedDatabase::open(dual, runtime()).unwrap();
        let error = database
            .runtime
            .test_commit_hook_trust_transition(transition_record(change.clone()), CommitFault::None)
            .unwrap_err();
        assert!(
            matches!(error, Error::RecoveryRequired { code, .. } if code == "ENCRYPTED_HOOK_TRUST_COMMIT_FAULT")
        );
        assert!(controller.was_triggered());

        if point == HookCommitFaultPoint::BeforeWal {
            assert_eq!(database.commit_seq().unwrap(), 0);
            let response = database
                .runtime
                .test_commit_hook_trust_transition(
                    transition_record(change.clone()),
                    CommitFault::None,
                )
                .unwrap();
            assert_eq!(response.commit_seq, 1);
        } else {
            assert!(matches!(
                database.commit_seq(),
                Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_COMMIT_FENCED"
            ));
            assert!(matches!(
                database.runtime.test_commit_hook_trust_transition(
                    transition_record(change.clone()),
                    CommitFault::None,
                ),
                Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_COMMIT_FENCED"
            ));
        }
        drop(database);

        let reopened =
            EncryptedDatabase::open(config(&path, &roots, vec![next_head.clone()]), runtime())
                .unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 1, "{point:?}");
    }
}
