use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, Stage, TrustedKey, TrustedKeys,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;

#[cfg(feature = "fault-injection")]
use crate::engine::{HookCommitFaultPoint, HookRuleCommitFaultController};
#[cfg(feature = "fault-injection")]
use cognivium_testkit::fault::FaultAction;

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, signed_event_change,
};
use super::*;

#[path = "policy_rule_api/rotation.rs"]
mod rotation;

#[path = "policy_rule_api/promotion_authority.rs"]
mod promotion_authority;

fn scope() -> ObjectPolicyRequestScope<'static> {
    ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace: None,
    }
}

fn principal(subject: &str, bootstrap: bool) -> ObjectPolicyPrincipal {
    if bootstrap {
        ObjectPolicyPrincipal::bootstrap("tenant-a", subject, 7, [0x51; 32], scope()).unwrap()
    } else {
        ObjectPolicyPrincipal::authenticated("tenant-a", subject, 7, [0x51; 32], scope()).unwrap()
    }
}

fn policy_request(
    generation: u64,
    expected_generation: Option<u64>,
    administrator: &str,
) -> ObjectPolicyPublishRequest {
    ObjectPolicyPublishRequest {
        document: json!({
            "format": "cognivium.object-policy.v1",
            "tenant": "tenant-a",
            "generation": generation,
            "rules": [{
                "id": "manage",
                "effect": "allow",
                "actions": [crate::engine::object_policy::MANAGE_ACTION],
                "selector": {
                    "subjects": [administrator],
                    "kinds": ["security_policy"]
                },
                "fields": {"all": true, "names": []}
            }]
        })
        .to_string(),
        expected_generation,
        deadline_ms: 30_000,
    }
}

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn encrypted_runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

pub(super) fn signed_rule_request(
    key: &Ed25519KeyPair,
    stage: Stage,
    clauses: Vec<Clause>,
    action: Action,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        generation: 1,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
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
            key_id: "claim-event-key".into(),
            stage,
        },
        deadline_ms: 30_000,
    }
}

#[test]
fn encrypted_hook_rule_receipt_is_exact_replay_bound_and_currently_authorized() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[91; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let database = EncryptedDatabase::open(
        encrypted_config(root.path(), roots.clone()),
        encrypted_runtime(),
    )
    .unwrap();
    let bootstrap = principal("admin-a", true);
    let admin = principal("admin-a", false);
    database
        .publish_object_policy(
            &bootstrap,
            "receipt-policy",
            &policy_request(1, None, "admin-a"),
        )
        .unwrap();
    let request = signed_rule_request(
        &signing_key,
        Stage::ResourceWrite,
        Vec::new(),
        Action::Reject,
    );
    let signature = STANDARD_NO_PAD
        .decode(request.change.signature_base64.as_bytes())
        .unwrap();
    let expected = roots
        .verify_rule(
            request.change.document.as_bytes(),
            &signature,
            "tenant-a",
            "claim-event-key",
            Stage::ResourceWrite,
            u64::try_from(now_millis()).unwrap(),
        )
        .unwrap();

    let receipt = database
        .publish_hook_rule_with_receipt(&admin, "receipt-rule", &request)
        .unwrap();
    assert_eq!(
        (receipt.response().version, receipt.response().commit_seq),
        (1, 2)
    );
    assert!(!receipt.response().idempotent_replay);
    assert_eq!(receipt.stamp().generation, 1);
    assert_eq!(receipt.stamp().digest, *expected.digest());
    assert_eq!(receipt.audit().action, "security.hook.publish");
    assert_eq!(receipt.audit().commit_seq, 2);
    assert_eq!(receipt.outbox().event_type, "security.hook.changed");
    assert_eq!(receipt.outbox().commit_seq, 2);

    let replay = database
        .publish_hook_rule_with_receipt(&admin, "receipt-rule", &request)
        .unwrap();
    assert!(replay.response().idempotent_replay);
    assert_eq!(replay.response().commit_seq, 2);
    assert_eq!(replay.stamp(), receipt.stamp());

    database
        .publish_object_policy(
            &admin,
            "receipt-policy-revoke",
            &policy_request(2, Some(1), "admin-b"),
        )
        .unwrap();
    assert!(matches!(
        database.publish_hook_rule_with_receipt(&admin, "receipt-rule", &request),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 3);
}

#[test]
fn encrypted_policy_public_api_fences_replay_leases_instances_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let config = encrypted_config(root.path(), TrustedKeys::default());
    let runtime = encrypted_runtime();
    let bootstrap = principal("admin-a", true);
    let admin_a = principal("admin-a", false);
    let admin_b = principal("admin-b", false);
    let first_request = policy_request(1, None, "admin-a");
    let second_request = policy_request(2, Some(1), "admin-b");

    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert!(matches!(
        database.current_object_policy(&admin_a, 30_000),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        database.current_object_policy(&bootstrap, 30_000),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        database.publish_object_policy(&admin_a, "encrypted-policy-not-bootstrap", &first_request),
        Err(Error::Forbidden)
    ));
    let foreign =
        ObjectPolicyPrincipal::bootstrap("tenant-b", "admin-a", 7, [0x51; 32], scope()).unwrap();
    assert!(matches!(
        database.publish_object_policy(&foreign, "encrypted-policy-foreign", &first_request),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 0);

    let first = database
        .publish_object_policy(&bootstrap, "encrypted-policy-first", &first_request)
        .unwrap();
    assert_eq!((first.version, first.commit_seq), (1, 1));
    assert!(!first.idempotent_replay);
    let first_lease = database.current_object_policy(&admin_a, 30_000).unwrap();
    let first_security = first_lease.security_state(&database).unwrap();
    assert_eq!(
        (
            first_lease.generation(),
            first_lease.commit_seq(),
            first_security.generation(),
            first_security.commit_seq(),
        ),
        (1, 1, 1, 1)
    );
    assert!(
        database
            .publish_object_policy(&bootstrap, "encrypted-policy-first", &first_request)
            .unwrap()
            .idempotent_replay
    );
    assert!(matches!(
        database.publish_object_policy(&admin_a, "encrypted-policy-first", &second_request),
        Err(Error::Conflict(_))
    ));
    assert_eq!(database.commit_seq().unwrap(), 1);
    drop(database);

    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    assert!(matches!(
        first_lease.security_state(&database),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_POLICY_DATABASE_MISMATCH"
    ));
    let first_lease = database.current_object_policy(&admin_a, 30_000).unwrap();
    assert_eq!((first_lease.generation(), first_lease.commit_seq()), (1, 1));

    let second = database
        .publish_object_policy(&admin_a, "encrypted-policy-second", &second_request)
        .unwrap();
    assert_eq!((second.version, second.commit_seq), (2, 2));
    assert!(matches!(
        first_lease.security_state(&database),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_POLICY_GENERATION_CHANGED"
    ));
    assert!(matches!(
        database.current_object_policy(&admin_a, 30_000),
        Err(Error::Forbidden)
    ));
    let second_lease = database.current_object_policy(&admin_b, 30_000).unwrap();
    assert_eq!(second_lease.generation(), 2);
    assert_eq!(
        second_lease.security_state(&database).unwrap().commit_seq(),
        2
    );

    // Authorization deliberately precedes idempotency replay: a revoked
    // administrator cannot replay the old request after policy replacement.
    assert!(matches!(
        database.publish_object_policy(&admin_a, "encrypted-policy-first", &first_request),
        Err(Error::Forbidden)
    ));
    assert_eq!(database.commit_seq().unwrap(), 2);
    assert!(matches!(
        database.publish_object_policy(
            &admin_b,
            "encrypted-policy-stale-cas",
            &policy_request(3, Some(1), "admin-b")
        ),
        Err(Error::Conflict(_))
    ));
    assert_eq!(database.commit_seq().unwrap(), 2);

    let other_root = tempfile::tempdir().unwrap();
    let other = EncryptedDatabase::open(
        encrypted_config(other_root.path(), TrustedKeys::default()),
        encrypted_runtime(),
    )
    .unwrap();
    other
        .publish_object_policy(
            &bootstrap,
            "other-encrypted-policy",
            &policy_request(1, None, "admin-a"),
        )
        .unwrap();
    assert!(matches!(
        second_lease.security_state(&other),
        Err(Error::CodedConflict { code, .. }) if code == "OBJECT_POLICY_DATABASE_MISMATCH"
    ));
    drop(other);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    let reopened_lease = reopened.current_object_policy(&admin_b, 30_000).unwrap();
    assert_eq!(
        (reopened_lease.generation(), reopened_lease.commit_seq()),
        (2, 2)
    );
    assert_eq!(
        reopened_lease
            .security_state(&reopened)
            .unwrap()
            .commit_seq(),
        2
    );
}

#[test]
fn encrypted_rule_public_api_validates_before_wal_routes_and_reopens() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[91; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let config = encrypted_config(root.path(), roots);
    let runtime = encrypted_runtime();
    let bootstrap = principal("admin-a", true);
    let admin_a = principal("admin-a", false);
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .publish_object_policy(
            &bootstrap,
            "encrypted-rule-policy",
            &policy_request(1, None, "admin-a"),
        )
        .unwrap();

    let request = HookRulePublishRequest {
        change: signed_event_change(
            &signing_key,
            "claim.transitioned",
            "encrypted-public-rule-route",
        ),
        deadline_ms: 30_000,
    };
    let mut invalid = request.clone();
    invalid.change.signature_base64 = "invalid-signature".into();
    assert!(
        database
            .publish_hook_rule(&admin_a, "encrypted-rule-invalid", &invalid)
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);

    let gate = signed_rule_request(
        &signing_key,
        Stage::ResourceWrite,
        vec![Clause {
            field: Field::ResourceKind,
            equals: "never-match".into(),
        }],
        Action::Reject,
    );
    let gate_response = database
        .publish_hook_rule(&admin_a, "encrypted-rule-gate", &gate)
        .unwrap();
    assert_eq!((gate_response.version, gate_response.commit_seq), (1, 2));
    let trigger = signed_rule_request(
        &signing_key,
        Stage::ResourceTrigger,
        vec![Clause {
            field: Field::ResourceKind,
            equals: "never-match".into(),
        }],
        Action::TagAudit {
            tag: "public-trigger".into(),
        },
    );
    let trigger_response = database
        .publish_hook_rule(&admin_a, "encrypted-rule-trigger", &trigger)
        .unwrap();
    assert_eq!(
        (trigger_response.version, trigger_response.commit_seq),
        (1, 3)
    );
    let published = database
        .publish_hook_rule(&admin_a, "encrypted-rule-first", &request)
        .unwrap();
    assert_eq!((published.version, published.commit_seq), (1, 4));
    assert!(
        database
            .publish_hook_rule(&admin_a, "encrypted-rule-first", &request)
            .unwrap()
            .idempotent_replay
    );
    let conflicting = HookRulePublishRequest {
        change: signed_event_change(
            &signing_key,
            "claim.transitioned",
            "encrypted-conflicting-route",
        ),
        deadline_ms: 30_000,
    };
    assert!(matches!(
        database.publish_hook_rule(&admin_a, "encrypted-rule-first", &conflicting),
        Err(Error::Conflict(_))
    ));
    assert_eq!(database.commit_seq().unwrap(), 4);
    assert!(
        database
            .publish_hook_rule(&admin_a, "encrypted-rule-stale-generation", &conflicting)
            .is_err()
    );
    let mut wrong_stage = request.clone();
    wrong_stage.change.stage = Stage::ResourceWrite;
    assert!(
        database
            .publish_hook_rule(&admin_a, "encrypted-rule-wrong-stage", &wrong_stage)
            .is_err()
    );
    let mut wrong_key = request.clone();
    wrong_key.change.key_id = "unknown-rule-key".into();
    assert!(
        database
            .publish_hook_rule(&admin_a, "encrypted-rule-wrong-key", &wrong_key)
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 4);

    let created = database
        .ingest(
            "tenant-a",
            "encrypted-rule-claim-create",
            crate::engine::tests::input(),
        )
        .unwrap();
    let transitioned = database
        .transition_claim(
            "tenant-a",
            &created.claim_ids[0],
            "encrypted-rule-claim-transition",
            &ClaimTransitionRequest {
                expected_system_from: created.commit_seq,
                new_status: ClaimStatus::Contested,
                superseded_by: None,
                actor: "untrusted-request-actor".into(),
                reason: "public encrypted Hook Rule API".into(),
            },
        )
        .unwrap();
    let routed = database
        .runtime
        .test_management_record(transitioned.commit_seq)
        .unwrap();
    assert_eq!(
        routed
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-public-rule-route")
    );
    let head = transitioned.commit_seq;
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), head);
    let rule = reopened
        .runtime
        .test_integration_record(published.commit_seq)
        .unwrap();
    assert!(matches!(
        rule.operation,
        IntegrationOperation::PublishHookRule { .. }
    ));
    assert!(
        reopened
            .publish_hook_rule(&admin_a, "encrypted-rule-first", &request)
            .unwrap()
            .idempotent_replay
    );
    let policy_replacement = reopened
        .publish_object_policy(
            &admin_a,
            "encrypted-rule-policy-replacement",
            &policy_request(2, Some(1), "admin-b"),
        )
        .unwrap();
    assert_eq!(policy_replacement.commit_seq, head + 1);
    assert!(matches!(
        reopened.publish_hook_rule(&admin_a, "encrypted-rule-first", &request),
        Err(Error::Forbidden)
    ));
    assert_eq!(reopened.commit_seq().unwrap(), head + 1);
    assert_eq!(
        reopened
            .current_object_policy(&principal("admin-b", false), 30_000)
            .unwrap()
            .generation(),
        2
    );
}

#[cfg(feature = "fault-injection")]
#[test]
fn encrypted_rule_public_api_preserves_prewal_retry_and_postwal_reopen() {
    let root = tempfile::tempdir().unwrap();
    let signing_key = Ed25519KeyPair::from_seed_unchecked(&[92; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: signing_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let runtime = encrypted_runtime();
    let bootstrap = principal("admin-a", true);
    let admin = principal("admin-a", false);
    let request = HookRulePublishRequest {
        change: signed_event_change(
            &signing_key,
            "claim.transitioned",
            "encrypted-public-fault-route",
        ),
        deadline_ms: 30_000,
    };

    for point in [
        HookCommitFaultPoint::BeforeWal,
        HookCommitFaultPoint::AfterWal,
        HookCommitFaultPoint::AfterState,
    ] {
        let path = root.path().join(format!("public-rule-{point:?}"));
        let controller = HookRuleCommitFaultController::default();
        controller.arm(point, 1, FaultAction::Error).unwrap();
        let mut config = encrypted_config(&path, roots.clone());
        config.hook_rule_commit_faults = Some(controller.clone());
        let database = EncryptedDatabase::open(config, runtime.clone()).unwrap();
        database
            .publish_object_policy(
                &bootstrap,
                "encrypted-public-fault-policy",
                &policy_request(1, None, "admin-a"),
            )
            .unwrap();
        let error = database
            .publish_hook_rule(&admin, "encrypted-public-fault-rule", &request)
            .unwrap_err();
        assert!(matches!(
            error,
            Error::RecoveryRequired { code, .. }
                if code == "ENCRYPTED_HOOK_RULE_COMMIT_FAULT"
        ));
        assert!(controller.was_triggered());
        if point == HookCommitFaultPoint::BeforeWal {
            assert_eq!(database.commit_seq().unwrap(), 1);
            assert_eq!(
                database
                    .publish_hook_rule(&admin, "encrypted-public-fault-rule", &request)
                    .unwrap()
                    .commit_seq,
                2
            );
        } else {
            assert!(matches!(
                database.commit_seq(),
                Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_COMMIT_FENCED"
            ));
        }
        drop(database);

        let reopened =
            EncryptedDatabase::open(encrypted_config(&path, roots.clone()), runtime.clone())
                .unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 2, "{point:?}");
        assert!(
            reopened
                .publish_hook_rule(&admin, "encrypted-public-fault-rule", &request)
                .unwrap()
                .idempotent_replay,
            "{point:?}"
        );
    }
}
