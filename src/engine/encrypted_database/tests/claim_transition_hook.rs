use crate::engine::test_tempdir as tempfile;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, Rule, Stage, TrustedKey, TrustedKeys,
};
use ring::signature::{Ed25519KeyPair, KeyPair};
use zeroize::Zeroizing;

#[cfg(feature = "fault-injection")]
use crate::engine::{HookCommitFaultPoint, HookRuleCommitFaultController};
#[cfg(feature = "fault-injection")]
use cognivium_testkit::fault::FaultAction;

use super::*;

pub(super) const DATABASE_ID: [u8; 16] = [111; 16];
pub(super) const SECURITY_DOMAIN: [u8; 16] = [112; 16];
pub(super) const KEY_ID: &str = "kms://encrypted-claim-hook";

#[derive(Default)]
pub(super) struct Provider {
    next: AtomicU8,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        let value = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(KEY_ID.into(), vec![value], Zeroizing::new([value; 32]))
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

pub(super) fn signed_event_change_with_clauses(
    key: &Ed25519KeyPair,
    clauses: Vec<Clause>,
    route: &str,
) -> HookRuleChange {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        generation: 1,
        expected_previous_generation: None,
        expected_previous_digest: None,
        stage: Stage::Event,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 120_000,
        failure: FailurePolicy::Reject,
        clauses,
        action: Action::RouteOutbox {
            route: route.into(),
        },
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    HookRuleChange {
        document,
        signature_base64: STANDARD_NO_PAD.encode(key.sign(&signed).as_ref()),
        key_id: "claim-event-key".into(),
        stage: Stage::Event,
    }
}

pub(super) fn signed_event_change(
    key: &Ed25519KeyPair,
    event_type: &str,
    route: &str,
) -> HookRuleChange {
    signed_event_change_with_clauses(
        key,
        vec![Clause {
            field: Field::EventType,
            equals: event_type.into(),
        }],
        route,
    )
}

pub(super) fn hook_record(change: HookRuleChange, committed_at: i64) -> IntegrationRecord {
    IntegrationRecord {
        decoded_memory: None,
        format_version: 3,
        commit_seq: 1,
        committed_at,
        tenant_id: "tenant-a".into(),
        idempotency_key: "encrypted-claim-event-rule".into(),
        request_digest: Some("11".repeat(32)),
        hook_stamp: None,
        operation: IntegrationOperation::PublishHookRule {
            change: Box::new(change),
        },
        audit: AuditEvent {
            id: "audit:encrypted-claim-event-rule".into(),
            tenant_id: "tenant-a".into(),
            action: "security.hook.publish".into(),
            subject: "operator".into(),
            object_ids: vec!["hook:tenant-a:Event".into()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq: 1,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: "outbox:encrypted-claim-event-rule".into(),
            tenant_id: "tenant-a".into(),
            event_type: "security.hook.changed".into(),
            aggregate_id: "hook:tenant-a:Event".into(),
            commit_seq: 1,
            created_at: committed_at,
            hook: None,
        }),
    }
}

#[test]
fn encrypted_claim_transition_persists_and_replays_signed_event_route() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[75; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let committed_at = now_millis();
    database
        .runtime
        .test_commit_hook_rule(hook_record(
            signed_event_change(&key, "claim.transitioned", "encrypted-claim-index"),
            committed_at,
        ))
        .unwrap();

    let created = database
        .ingest(
            "tenant-a",
            "encrypted-claim-create",
            crate::engine::tests::input(),
        )
        .unwrap();
    let claim_id = created.claim_ids[0].clone();
    let request = ClaimTransitionRequest {
        expected_system_from: created.commit_seq,
        new_status: ClaimStatus::Contested,
        superseded_by: None,
        actor: "untrusted-request-actor".into(),
        reason: "encrypted claim review".into(),
    };
    let transitioned = database
        .transition_claim(
            "tenant-a",
            &claim_id,
            "encrypted-claim-transition",
            &request,
        )
        .unwrap();
    let record = database
        .runtime
        .test_management_record(transitioned.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 2);
    assert_eq!(
        record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-claim-index")
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), transitioned.commit_seq);
    let replay = reopened
        .transition_claim(
            "tenant-a",
            &claim_id,
            "encrypted-claim-transition",
            &request,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, transitioned.commit_seq);
}

#[cfg(feature = "fault-injection")]
#[test]
fn encrypted_hook_rule_adapter_preserves_prewal_health_and_fences_uncertain_commits() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[76; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();

    for point in [
        HookCommitFaultPoint::BeforeWal,
        HookCommitFaultPoint::AfterWal,
        HookCommitFaultPoint::AfterState,
    ] {
        let path = root.path().join(format!("rule-adapter-{point:?}"));
        let controller = HookRuleCommitFaultController::default();
        controller.arm(point, 1, FaultAction::Error).unwrap();
        let mut config = DatabaseConfig::new(&path).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        );
        config.hook_trust_roots = roots.clone();
        config.hook_rule_commit_faults = Some(controller.clone());
        let database = EncryptedDatabase::open(config, runtime.clone()).unwrap();
        let make_record = || {
            hook_record(
                signed_event_change(&key, "claim.transitioned", "adapter-index"),
                now_millis(),
            )
        };
        let error = database
            .runtime
            .test_commit_hook_rule(make_record())
            .unwrap_err();
        assert!(
            matches!(error, Error::RecoveryRequired { code, .. } if code == "ENCRYPTED_HOOK_RULE_COMMIT_FAULT")
        );
        assert!(controller.was_triggered());
        if point == HookCommitFaultPoint::BeforeWal {
            assert_eq!(database.commit_seq().unwrap(), 0);
            assert_eq!(
                database
                    .runtime
                    .test_commit_hook_rule(make_record())
                    .unwrap()
                    .commit_seq,
                1
            );
        } else {
            assert!(matches!(
                database.commit_seq(),
                Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_COMMIT_FENCED"
            ));
        }
        drop(database);

        let mut reopen_config = DatabaseConfig::new(&path).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        );
        reopen_config.hook_trust_roots = roots.clone();
        let reopened = EncryptedDatabase::open(reopen_config, runtime.clone()).unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), 1, "{point:?}");
        let rule = reopened.runtime.test_integration_record(1).unwrap();
        assert!(matches!(
            rule.operation,
            IntegrationOperation::PublishHookRule { .. }
        ));
    }
}

#[test]
fn encrypted_claim_batch_persists_one_signed_event_route_and_replays() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[77; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .runtime
        .test_commit_hook_rule(hook_record(
            signed_event_change(
                &key,
                "claim.batch_transitioned",
                "encrypted-claim-batch-index",
            ),
            now_millis(),
        ))
        .unwrap();

    let first = database
        .ingest(
            "tenant-a",
            "encrypted-claim-batch-create-a",
            crate::engine::tests::input(),
        )
        .unwrap();
    let second = database
        .ingest(
            "tenant-a",
            "encrypted-claim-batch-create-b",
            crate::engine::tests::input(),
        )
        .unwrap();
    let request = ClaimBatchTransitionRequest {
        items: vec![
            ClaimBatchTransitionItem {
                claim_id: first.claim_ids[0].clone(),
                expected_system_from: first.commit_seq,
            },
            ClaimBatchTransitionItem {
                claim_id: second.claim_ids[0].clone(),
                expected_system_from: second.commit_seq,
            },
        ],
        new_status: ClaimStatus::Rejected,
        actor: "untrusted-encrypted-batch-actor".into(),
        reason: "encrypted atomic batch review".into(),
    };
    let transitioned = database
        .transition_claims_batch("tenant-a", "encrypted-claim-batch-transition", &request)
        .unwrap();
    let record = database
        .runtime
        .test_management_record(transitioned.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 3);
    assert_eq!(record.audit.object_ids.len(), 2);
    assert_eq!(
        record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-claim-batch-index")
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), transitioned.commit_seq);
    let replay = reopened
        .transition_claims_batch("tenant-a", "encrypted-claim-batch-transition", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, transitioned.commit_seq);
}

#[test]
fn encrypted_contradiction_lifecycle_persists_signed_event_routes_and_replays() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[79; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .runtime
        .test_commit_hook_rule(hook_record(
            signed_event_change_with_clauses(&key, Vec::new(), "encrypted-contradiction-index"),
            now_millis(),
        ))
        .unwrap();

    let mut first_input = crate::engine::tests::input();
    first_input.predicate = "state".into();
    first_input.object = TypedValue::String("online".into());
    first_input.evidence.artifact_uri = "urn:encrypted-contradiction:online".into();
    first_input.evidence.content_hash = "sha256:encrypted-contradiction:online".into();
    first_input.text = "encrypted source reports online".into();
    let mut second_input = first_input.clone();
    second_input.object = TypedValue::String("offline".into());
    second_input.evidence.artifact_uri = "urn:encrypted-contradiction:offline".into();
    second_input.evidence.content_hash = "sha256:encrypted-contradiction:offline".into();
    second_input.text = "encrypted source reports offline".into();
    let first = database
        .ingest("tenant-a", "encrypted-contradiction-create-a", first_input)
        .unwrap();
    let second = database
        .ingest("tenant-a", "encrypted-contradiction-create-b", second_input)
        .unwrap();
    let first_claim = database
        .claim_governance("tenant-a", &first.claim_ids[0])
        .unwrap();
    let second_claim = database
        .claim_governance("tenant-a", &second.claim_ids[0])
        .unwrap();
    let open_request = OpenContradictionRequest {
        claims: [
            ContradictionClaimRef {
                claim_id: second_claim.claim_id.clone(),
                expected_system_from: second_claim.system_from,
            },
            ContradictionClaimRef {
                claim_id: first_claim.claim_id.clone(),
                expected_system_from: first_claim.system_from,
            },
        ],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: first_claim.claim_id.clone(),
                evidence_id: first_claim.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: first_claim.claim_id.clone(),
                evidence_id: second_claim.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.claim_id.clone(),
                evidence_id: second_claim.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: second_claim.claim_id.clone(),
                evidence_id: first_claim.evidence_ids[0].clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
        ],
        expected_relation_system_from: None,
        actor: "untrusted-encrypted-open-actor".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "encrypted independent sources disagree".into(),
    };
    let opened = database
        .open_contradiction("tenant-a", "encrypted-contradiction-open", &open_request)
        .unwrap();
    let open_record = database
        .runtime
        .test_management_record(opened.commit_seq)
        .unwrap();
    assert_eq!(open_record.format_version, 4);
    assert_eq!(
        open_record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-contradiction-index")
    );
    let relation = match &open_record.operation {
        ManagementOperation::ApplyContradiction { relation, .. } => relation.as_ref().clone(),
        _ => unreachable!("opened response must persist a contradiction"),
    };

    let first_claim = database
        .claim_governance("tenant-a", &first_claim.claim_id)
        .unwrap();
    let second_claim = database
        .claim_governance("tenant-a", &second_claim.claim_id)
        .unwrap();
    let resolve_request = ResolveContradictionRequest {
        expected_relation_system_from: relation.system_from,
        claims: [
            ContradictionClaimRef {
                claim_id: first_claim.claim_id,
                expected_system_from: first_claim.system_from,
            },
            ContradictionClaimRef {
                claim_id: second_claim.claim_id,
                expected_system_from: second_claim.system_from,
            },
        ],
        resolution: ContradictionResolution {
            kind: ContradictionResolutionKind::ContextDependent,
            dominant_claim_id: None,
            resolver: ContradictionResolver {
                kind: ContradictionResolverKind::Reviewer,
                id: "untrusted-encrypted-resolver".into(),
                version: None,
            },
            reason_code: "CONTEXT_SPLIT".into(),
            reason: "both encrypted values apply in separate contexts".into(),
        },
    };
    let resolved = database
        .resolve_contradiction(
            "tenant-a",
            &relation.id,
            "encrypted-contradiction-resolve",
            &resolve_request,
        )
        .unwrap();
    let resolve_record = database
        .runtime
        .test_management_record(resolved.commit_seq)
        .unwrap();
    assert_eq!(resolve_record.format_version, 4);
    assert_eq!(
        resolve_record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-contradiction-index")
    );
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), resolved.commit_seq);
    let open_replay = reopened
        .open_contradiction("tenant-a", "encrypted-contradiction-open", &open_request)
        .unwrap();
    assert!(open_replay.idempotent_replay);
    assert_eq!(open_replay.commit_seq, opened.commit_seq);
    let resolve_replay = reopened
        .resolve_contradiction(
            "tenant-a",
            &relation.id,
            "encrypted-contradiction-resolve",
            &resolve_request,
        )
        .unwrap();
    assert!(resolve_replay.idempotent_replay);
    assert_eq!(resolve_replay.commit_seq, resolved.commit_seq);
}

#[test]
fn encrypted_observation_expiry_persists_signed_event_route_and_reopens() {
    let root = tempfile::tempdir().unwrap();
    let key = Ed25519KeyPair::from_seed_unchecked(&[81; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let mut config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config.observation_quarantine.review_ttl = Some(std::time::Duration::from_secs(1));
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    database
        .runtime
        .test_commit_hook_rule(hook_record(
            signed_event_change(
                &key,
                "observation.batch_expired",
                "encrypted-observation-expiry-index",
            ),
            now_millis(),
        ))
        .unwrap();

    let mut input = crate::engine::tests::input();
    input.subject = "entity:encrypted-observation-expiry".into();
    input.confidence = 0.7;
    input.evidence.artifact_uri = "urn:encrypted-observation-expiry".into();
    input.evidence.content_hash = "sha256:encrypted-observation-expiry".into();
    let created = database
        .ingest("tenant-a", "encrypted-observation-expiry", input)
        .unwrap();
    assert_eq!(created.status, ObservationStatus::ReviewRequired);
    let target = now_millis() + 1_100;
    while now_millis() < target {
        std::thread::yield_now();
    }
    let response = database
        .runtime
        .reap_expired_observations(
            "tenant-a",
            &ObservationQuarantineReapRequest {
                cutoff: Some(now_millis()),
                max_items: 1,
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((response.scanned, response.reaped), (1, 1));
    let commit_seq = response.last_commit_seq.unwrap();
    let record = database.runtime.test_management_record(commit_seq).unwrap();
    assert_eq!(record.format_version, 5);
    assert_eq!(
        record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-observation-expiry-index")
    );
    let (cutoff, transitions) = match &record.operation {
        ManagementOperation::ExpireObservationBatch {
            cutoff,
            transitions,
        } => (*cutoff, transitions.clone()),
        _ => unreachable!("expiry response must persist an Observation batch"),
    };
    let replay = database
        .runtime
        .expire_observation_batch("tenant-a", cutoff, &transitions)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, commit_seq);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), commit_seq);
    let replay = reopened
        .runtime
        .expire_observation_batch("tenant-a", cutoff, &transitions)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, commit_seq);
    let repeat = reopened
        .runtime
        .reap_expired_observations(
            "tenant-a",
            &ObservationQuarantineReapRequest {
                cutoff: Some(now_millis()),
                max_items: 1,
                ..ObservationQuarantineReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((repeat.scanned, repeat.reaped), (0, 0));
    assert_eq!(reopened.commit_seq().unwrap(), commit_seq);
}
