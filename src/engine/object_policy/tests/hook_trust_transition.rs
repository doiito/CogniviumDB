use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_common::{Deadline, Digest, SharedMemoryBudget, StableError};
use cognivium_hook_ir::{
    Action, FailurePolicy, HOOK_TRUST_STAGES, HookError, HookTrustSnapshotV2, Rule, RuleStamp,
    Stage, TrustHead, TrustLineage, TrustTransitionDocument, TrustedKey, TrustedKeys,
    hook_catalog_digest,
};
use cognivium_replication_api::{
    LineageId, PromotionAuthority, ReplicationPromotionAuthorization,
    ReplicationPromotionChallenge, SourceId,
};
use cognivium_replication_local::{
    GENERATION_FORMAT_V3, GenerationRepairExtentRequest, GenerationRepairExtentResponse,
    GenerationRepairExtentSource, GenerationRepairManifestResponse, GenerationRepairSource,
    GenerationRepairTransferReceipt, LocalPackageStore, ReplicaGenerationManifest,
};
use cognivium_resource_governor::DeviceIoGovernor;
use ring::signature::{Ed25519KeyPair, KeyPair};
use std::time::Duration;

struct RotationFixture {
    roots: TrustedKeys,
    old: Ed25519KeyPair,
    next: Ed25519KeyPair,
    final_key: Ed25519KeyPair,
    old_rule: HookRulePublishRequest,
    old_stamp: RuleStamp,
    transition: HookTrustTransitionRequest,
    next_head: TrustHead,
}

#[derive(Debug, Clone)]
struct ManifestOnlyRepairSource {
    manifest: ReplicaGenerationManifest,
}

#[derive(Debug)]
struct UnexpectedPromotionAuthority;

impl PromotionAuthority for UnexpectedPromotionAuthority {
    fn authorize(
        &self,
        _challenge: &ReplicationPromotionChallenge,
    ) -> cognivium_common::Result<ReplicationPromotionAuthorization> {
        Err(StableError::new(
            "TEST_UNEXPECTED_PROMOTION_AUTHORITY",
            "context downgrade must reject before promotion authorization",
        ))
    }
}

impl GenerationRepairExtentSource for ManifestOnlyRepairSource {
    fn open_extent(
        &self,
        _request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<GenerationRepairExtentResponse> {
        Err(StableError::new(
            "TEST_UNEXPECTED_REPAIR_EXTENT",
            "context mismatch must reject before extent access",
        ))
    }
}

impl GenerationRepairSource for ManifestOnlyRepairSource {
    fn current_manifest(
        &self,
        deadline: Deadline,
    ) -> cognivium_common::Result<GenerationRepairManifestResponse> {
        deadline.check()?;
        GenerationRepairManifestResponse::new(
            self.manifest.clone(),
            GenerationRepairTransferReceipt::logical(1),
        )
    }
}

impl RotationFixture {
    fn new() -> Self {
        let old = Ed25519KeyPair::from_seed_unchecked(&[89; 32]).unwrap();
        let next = Ed25519KeyPair::from_seed_unchecked(&[97; 32]).unwrap();
        let final_key = Ed25519KeyPair::from_seed_unchecked(&[101; 32]).unwrap();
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
            TrustedKey {
                tenant: "tenant-a".into(),
                key_id: "key-final".into(),
                public_key: final_key.public_key().as_ref().try_into().unwrap(),
            },
        ])
        .unwrap();
        let old_rule = signed_rule(&old, "key-old", 1, None);
        let verified = roots
            .verify_rule(
                old_rule.change.document.as_bytes(),
                &STANDARD_NO_PAD
                    .decode(old_rule.change.signature_base64.as_bytes())
                    .unwrap(),
                "tenant-a",
                "key-old",
                Stage::ResourceWrite,
                1,
            )
            .unwrap();
        let old_stamp = RuleStamp {
            generation: verified.generation(),
            digest: *verified.digest(),
        };
        let stamps =
            HOOK_TRUST_STAGES.map(|stage| (stage == Stage::ResourceWrite).then_some(old_stamp));
        let catalog_digest = hook_catalog_digest("tenant-a", stamps).unwrap();
        let genesis = TrustHead::genesis("key-old");
        let (transition, next_head) =
            signed_transition(&roots, &genesis, &old, &next, "key-next", catalog_digest);
        Self {
            roots,
            old,
            next,
            final_key,
            old_rule,
            old_stamp,
            transition,
            next_head,
        }
    }

    fn snapshot(&self, heads: Vec<TrustHead>) -> HookTrustSnapshotV2 {
        let lineage = TrustLineage::new("tenant-a", "key-old", heads, &self.roots).unwrap();
        HookTrustSnapshotV2::new(self.roots.clone(), [lineage]).unwrap()
    }
}

fn signed_transition(
    roots: &TrustedKeys,
    expected: &TrustHead,
    previous: &Ed25519KeyPair,
    next: &Ed25519KeyPair,
    next_key_id: &str,
    catalog_digest: [u8; 32],
) -> (HookTrustTransitionRequest, TrustHead) {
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
    let exact = serde_json::to_string(&document).unwrap();
    let mut signed = b"cognivium-hook-trust-transition-v1\0".to_vec();
    signed.extend_from_slice(exact.as_bytes());
    let previous_signature = previous.sign(&signed);
    let next_signature = next.sign(&signed);
    let next_head = roots
        .verify_trust_transition(
            exact.as_bytes(),
            previous_signature.as_ref(),
            next_signature.as_ref(),
            "tenant-a",
            expected,
            catalog_digest,
        )
        .unwrap()
        .next_head();
    (
        HookTrustTransitionRequest {
            change: HookTrustTransitionChange {
                document: exact,
                previous_signature_base64: STANDARD_NO_PAD.encode(previous_signature.as_ref()),
                next_signature_base64: STANDARD_NO_PAD.encode(next_signature.as_ref()),
            },
            deadline_ms: 30_000,
        },
        next_head,
    )
}

fn signed_rule(
    signer: &Ed25519KeyPair,
    key_id: &str,
    generation: u64,
    previous: Option<RuleStamp>,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: "tenant-a".into(),
        key_id: key_id.into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage: Stage::ResourceWrite,
        expires_at_unix_ms: u64::MAX - 1,
        failure: FailurePolicy::Reject,
        clauses: Vec::new(),
        action: Action::Reject,
    };
    let document = serde_json::to_string(&rule).unwrap();
    let mut signed = b"cognivium-hook-ir-v1\0".to_vec();
    signed.extend_from_slice(document.as_bytes());
    HookRulePublishRequest {
        change: HookRuleChange {
            document,
            signature_base64: STANDARD_NO_PAD.encode(signer.sign(&signed).as_ref()),
            key_id: key_id.into(),
            stage: Stage::ResourceWrite,
        },
        deadline_ms: 30_000,
    }
}

#[test]
fn format14_rotation_is_durable_idempotent_and_retires_the_old_rule_key() {
    let root = tempfile::tempdir().unwrap();
    let backup = root.path().join("backup");
    let fixture = RotationFixture::new();
    let genesis = TrustHead::genesis("key-old");
    let mut config = test_config::bounded_database_fixture(root.path());
    config.hook_trust_snapshot = Some(fixture.snapshot(vec![genesis, fixture.next_head.clone()]));
    let admin = principal("tenant-a", "admin-a", true);
    let transition_seq;
    let next_stamp;
    {
        let db = Database::open(config.clone()).unwrap();
        db.publish_object_policy(
            &admin,
            "policy-hook-trust",
            &super::request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
        db.publish_hook_rule(&admin, "hook-old-rule", &fixture.old_rule)
            .unwrap();
        let unauthorized = principal("tenant-a", "viewer-a", false);
        let before = db.metrics().unwrap().commit_seq;
        assert!(
            db.rotate_hook_trust(
                &unauthorized,
                "hook-trust-unauthorized",
                &fixture.transition,
            )
            .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before);
        let mut bad = fixture.transition.clone();
        bad.change.next_signature_base64 = STANDARD_NO_PAD.encode([0_u8; 64]);
        let before = db.metrics().unwrap().commit_seq;
        assert!(
            db.rotate_hook_trust(&admin, "hook-trust-bad", &bad)
                .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before);

        let response = db
            .rotate_hook_trust(&admin, "hook-trust-rotate", &fixture.transition)
            .unwrap();
        transition_seq = response.commit_seq;
        assert_eq!(response.version, 1);
        assert_eq!(response.id, crate::engine::hook_trust::identity("tenant-a"));
        let durable = db.test_integration_record(transition_seq).unwrap();
        assert_eq!(durable.format_version, 14);
        assert_eq!(durable.audit.action, "security.hook.trust.rotate");
        assert!(durable.audit.hook.is_none());
        let outbox = durable.outbox.as_ref().unwrap();
        assert_eq!(outbox.event_type, "security.hook.trust.rotated");
        assert!(outbox.hook.is_none());
        assert!(
            db.rotate_hook_trust(&admin, "hook-trust-rotate", &fixture.transition)
                .unwrap()
                .idempotent_replay
        );
        let mut different = fixture.transition.clone();
        different.change.next_signature_base64 = STANDARD_NO_PAD.encode([0_u8; 64]);
        let before = db.metrics().unwrap().commit_seq;
        assert!(
            db.rotate_hook_trust(&admin, "hook-trust-rotate", &different)
                .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before);

        let retired = signed_rule(&fixture.old, "key-old", 2, Some(fixture.old_stamp));
        let before = db.metrics().unwrap().commit_seq;
        assert!(
            db.publish_hook_rule(&admin, "hook-retired", &retired)
                .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before);
        let continued = signed_rule(&fixture.next, "key-next", 2, Some(fixture.old_stamp));
        db.publish_hook_rule(&admin, "hook-next-rule", &continued)
            .unwrap();
        next_stamp = db
            .object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::ResourceWrite)
            .unwrap();
        db.checkpoint().unwrap();
        let manifest = db.backup(&backup).unwrap();
        assert_eq!(manifest.commit_seq, db.metrics().unwrap().commit_seq);
        assert_eq!(manifest.format_version, 2);
        assert_eq!(
            manifest.hook_trust_snapshot_digest,
            config
                .hook_trust_snapshot
                .as_ref()
                .map(HookTrustSnapshotV2::canonical_digest)
                .transpose()
                .unwrap()
        );
    }

    let db = Database::open(config.clone()).unwrap();
    assert_eq!(
        db.verify().unwrap().commit_seq,
        db.metrics().unwrap().commit_seq
    );
    assert_eq!(
        db.object_policy_state()
            .unwrap()
            .hooks
            .stamp("tenant-a", Stage::ResourceWrite),
        Some(next_stamp)
    );
    drop(db);

    config.hook_trust_snapshot = Some(fixture.snapshot(vec![fixture.next_head.clone()]));
    let db = Database::open(config).unwrap();
    let head = db.metrics().unwrap().commit_seq;
    let replay = db
        .rotate_hook_trust(&admin, "hook-trust-rotate", &fixture.transition)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, transition_seq);
    assert_eq!(db.metrics().unwrap().commit_seq, head);
    drop(db);

    let mut restored_config = test_config::bounded_database_fixture(&backup);
    restored_config.hook_trust_snapshot = Some(fixture.snapshot(vec![fixture.next_head.clone()]));
    let restored = Database::open(restored_config).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, head);
    let restored_replay = restored
        .rotate_hook_trust(&admin, "hook-trust-rotate", &fixture.transition)
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, transition_seq);
    assert_eq!(restored.metrics().unwrap().commit_seq, head);
}

#[test]
fn format14_replica_install_preserves_snapshot_seal_and_moves_rule_authority() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let source_path = root.path().join("source");
    let backup = root.path().join("seed-backup");
    let replica_path = root.path().join("replica");
    let rejected_path = root.path().join("rejected-replica");
    let fixture = RotationFixture::new();
    let genesis = TrustHead::genesis("key-old");
    let dual_snapshot = fixture.snapshot(vec![genesis.clone(), fixture.next_head.clone()]);
    let mut source_config = test_config::bounded_database_fixture(&source_path);
    source_config.hook_trust_snapshot = Some(dual_snapshot.clone());
    let source = Database::open(source_config.clone()).unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    source
        .publish_object_policy(
            &admin,
            "replica-hook-policy",
            &super::request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
    source
        .publish_hook_rule(&admin, "replica-hook-old", &fixture.old_rule)
        .unwrap();
    let seed_manifest = source.backup(&backup).unwrap();
    assert_eq!(seed_manifest.format_version, 2);
    assert_eq!(
        seed_manifest.hook_trust_snapshot_digest,
        Some(dual_snapshot.canonical_digest().unwrap())
    );
    let seed_head = seed_manifest.commit_seq;
    source
        .enable_replication_source(crate::engine::replication::ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("hook-trust-lineage").unwrap(),
            source_id: SourceId::parse("hook-trust-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source
        .rotate_hook_trust(&admin, "replica-hook-rotate", &fixture.transition)
        .unwrap();
    let next_rule = signed_rule(&fixture.next, "key-next", 2, Some(fixture.old_stamp));
    let next = source
        .publish_hook_rule(&admin, "replica-hook-next", &next_rule)
        .unwrap();
    let next_stamp = source
        .object_policy_state()
        .unwrap()
        .hooks
        .stamp("tenant-a", Stage::ResourceWrite)
        .unwrap();
    assert_eq!(next.version, 2);
    let installed_head = source.metrics().unwrap().commit_seq;
    source
        .export_replication_package(
            crate::engine::replication::ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: crate::engine::replication::ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();

    let request = |backup_directory| crate::engine::replication::ManagedReplicaSeedRequest {
        backup_directory,
        lineage_id: LineageId::parse("hook-trust-lineage").unwrap(),
        source_id: SourceId::parse("hook-trust-source").unwrap(),
        term: 1,
    };
    let mut rejected = test_config::bounded_database_fixture(&rejected_path);
    rejected.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    rejected.hook_trust_snapshot = Some(fixture.snapshot(vec![genesis]));
    assert!(matches!(
        Database::initialize_managed_replica(rejected, request(backup.clone())),
        Err(Error::CodedConflict { code, .. }) if code == "HOOK_TRUST_SNAPSHOT_MISMATCH"
    ));
    assert!(!rejected_path.exists());

    let mut replica_config = test_config::bounded_database_fixture(&replica_path);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    replica_config.hook_trust_snapshot = Some(dual_snapshot);
    let seeded =
        Database::initialize_managed_replica(replica_config.clone(), request(backup.clone()))
            .unwrap();
    assert_eq!(seeded.installed_head, seed_head);
    assert_eq!(seeded.generation.format_version, GENERATION_FORMAT_V3);
    let package_io = DeviceIoGovernor::new(replica_config.resources.io.clone()).unwrap();
    let packages = LocalPackageStore::open(
        source_path.join("replication"),
        package_io,
        replica_config.replication,
    )
    .unwrap();
    let installed = Database::install_managed_replica(
        replica_config.clone(),
        crate::engine::replication::ManagedReplicaInstallRequest {
            source: &packages,
            target_head: installed_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(installed.installed_head, installed_head);
    assert_eq!(installed.generation.format_version, GENERATION_FORMAT_V3);

    let mut legacy_config = replica_config.clone();
    legacy_config.hook_trust_snapshot = None;
    assert!(matches!(
        Database::open_managed_replica(legacy_config.clone()),
        Err(Error::CodedConflict { code, .. })
            if code == "HOOK_TRUST_GENERATION_CONTEXT_REQUIRED"
    ));
    let rejected_seed = root.path().join("rejected-promotion-seed");
    let rejected_target = root.path().join("rejected-promotion-target");
    assert!(matches!(
        Database::promote_managed_replica(
            legacy_config,
            crate::engine::replication::ManagedReplicaPromotionRequest {
                seed_backup_directory: rejected_seed.clone(),
                target_database_directory: rejected_target.clone(),
                next_lineage_id: LineageId::parse("rejected-promotion-lineage").unwrap(),
                next_source_id: SourceId::parse("rejected-promotion-source").unwrap(),
                authority: &UnexpectedPromotionAuthority,
            },
        ),
        Err(Error::CodedConflict { code, .. })
            if code == "HOOK_TRUST_GENERATION_CONTEXT_REQUIRED"
    ));
    assert!(!rejected_seed.exists());
    assert!(!rejected_target.exists());

    let replica = Database::open_managed_replica(replica_config.clone()).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, installed_head);
    let generation: ReplicaGenerationManifest =
        serde_json::from_slice(&replica.current_repair_manifest_transfer().unwrap().bytes).unwrap();
    let dual_context = generation.validation_context_digest.clone().unwrap();
    assert_eq!(generation.format_version, GENERATION_FORMAT_V3);
    let sealed = generation
        .files
        .iter()
        .find(|file| file.relative_path == "database/BACKUP-MANIFEST.json")
        .unwrap();
    let sealed_bytes = std::fs::read(
        replica_path
            .join("generations")
            .join(&installed.generation_name)
            .join("database/BACKUP-MANIFEST.json"),
    )
    .unwrap();
    assert_eq!(sealed.digest, Digest::blake3(&sealed_bytes));
    let (sealed_manifest, _) = cognivium_backup_local::BackupManifest::parse_metadata(
        &sealed_bytes,
        &cognivium_backup_local::BackupLimits::default(),
    )
    .unwrap();
    assert_eq!(
        sealed_manifest.hook_trust_snapshot_digest,
        seed_manifest.hook_trust_snapshot_digest
    );
    let state = replica.object_policy_state().unwrap();
    assert_eq!(
        state.hooks.trust_head("tenant-a").unwrap().active_key_id(),
        "key-next"
    );
    assert_eq!(
        state.hooks.stamp("tenant-a", Stage::ResourceWrite),
        Some(next_stamp)
    );
    let retired = signed_rule(&fixture.old, "key-old", 3, Some(next_stamp));
    let retired_signature = STANDARD_NO_PAD
        .decode(retired.change.signature_base64.as_bytes())
        .unwrap();
    assert!(matches!(
        state.hooks.prepare(
            retired.change.document.as_bytes(),
            &retired_signature,
            "tenant-a",
            "key-old",
            Stage::ResourceWrite,
            1,
        ),
        Err(HookError::Signature)
    ));
    let active = signed_rule(&fixture.next, "key-next", 3, Some(next_stamp));
    let active_signature = STANDARD_NO_PAD
        .decode(active.change.signature_base64.as_bytes())
        .unwrap();
    state
        .hooks
        .prepare(
            active.change.document.as_bytes(),
            &active_signature,
            "tenant-a",
            "key-next",
            Stage::ResourceWrite,
            1,
        )
        .unwrap();
    drop(state);
    drop(replica);

    source
        .publish_hook_rule(&admin, "replica-hook-single-next", &active)
        .unwrap();
    let single_head = source.metrics().unwrap().commit_seq;
    source
        .export_replication_package(
            crate::engine::replication::ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: crate::engine::replication::ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    let mut single_config = replica_config;
    single_config.hook_trust_snapshot = Some(fixture.snapshot(vec![fixture.next_head.clone()]));
    let advanced = Database::install_managed_replica(
        single_config.clone(),
        crate::engine::replication::ManagedReplicaInstallRequest {
            source: &packages,
            target_head: single_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    assert_eq!(advanced.generation.format_version, GENERATION_FORMAT_V3);
    let replica = Database::open_managed_replica(single_config.clone()).unwrap();
    let single_generation: ReplicaGenerationManifest =
        serde_json::from_slice(&replica.current_repair_manifest_transfer().unwrap().bytes).unwrap();
    assert_eq!(single_generation.format_version, GENERATION_FORMAT_V3);
    assert_ne!(
        single_generation.validation_context_digest.as_ref(),
        Some(&dual_context)
    );
    assert_eq!(replica.verify().unwrap().commit_seq, single_head);
    drop(replica);

    let current_before = std::fs::read(replica_path.join("REPLICA-CURRENT")).unwrap();
    let repair_source = ManifestOnlyRepairSource {
        manifest: generation,
    };
    let repair_policy =
        crate::engine::replication::ManagedReplicaRepairConfig::for_database(&single_config)
            .unwrap();
    assert!(matches!(
        Database::repair_managed_replica(
            single_config,
            crate::engine::replication::ManagedReplicaRepairRequest {
                source: &repair_source,
                config: repair_policy,
                deadline: Deadline::after(Duration::from_secs(30)),
            },
        ),
        Err(Error::CodedConflict { code, .. })
            if code == "HOOK_TRUST_GENERATION_CONTEXT_MISMATCH"
    ));
    assert_eq!(
        std::fs::read(replica_path.join("REPLICA-CURRENT")).unwrap(),
        current_before
    );
}

#[test]
fn format14_security_wire_is_owned_bounded_and_exclusive() {
    let root = tempfile::tempdir().unwrap();
    let fixture = RotationFixture::new();
    let mut config = test_config::bounded_database_fixture(root.path());
    config.hook_trust_snapshot = Some(fixture.snapshot(vec![
        TrustHead::genesis("key-old"),
        fixture.next_head.clone(),
    ]));
    let admin = principal("tenant-a", "admin-a", true);
    let db = Database::open(config).unwrap();
    db.publish_object_policy(
        &admin,
        "policy-hook-trust-wire",
        &super::request("tenant-a", 1, None, "admin-a"),
    )
    .unwrap();
    db.publish_hook_rule(&admin, "hook-old-wire", &fixture.old_rule)
        .unwrap();
    let response = db
        .rotate_hook_trust(&admin, "hook-trust-wire", &fixture.transition)
        .unwrap();
    let record = db.test_integration_record(response.commit_seq).unwrap();
    let durable = DurableRecord::Integration(Box::new(record));
    let bytes = serde_json::to_vec(&durable).unwrap();
    let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
    let decoded = crate::security_wire::decode_with(&bytes, |bytes| memory.reserve(bytes)).unwrap();
    assert!(matches!(
        decoded,
        DurableRecord::Integration(record)
            if matches!(record.operation, IntegrationOperation::RotateHookTrust { .. })
    ));
    assert_eq!(memory.usage().used, 0);

    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let mut wrong_formats = Vec::new();
    for format in 1..=15 {
        if format != 14 {
            let mut wrong = value.clone();
            wrong["format_version"] = serde_json::json!(format);
            wrong_formats.push(wrong);
        }
    }
    let mut no_outbox = value.clone();
    no_outbox["outbox"] = serde_json::Value::Null;
    let mut bad_signature = value.clone();
    bad_signature["operation"]["change"]["next_signature_base64"] =
        serde_json::Value::String("!".repeat(86));
    let mut noncanonical_signature_tail = value.clone();
    let mut signature = noncanonical_signature_tail["operation"]["change"]["next_signature_base64"]
        .as_str()
        .unwrap()
        .to_owned();
    signature.replace_range(85..86, "E");
    noncanonical_signature_tail["operation"]["change"]["next_signature_base64"] =
        serde_json::Value::String(signature);
    let proof = serde_json::to_value(RuleStamp {
        generation: 1,
        digest: [0_u8; 32],
    })
    .unwrap();
    let mut hook_stamp = value.clone();
    hook_stamp["hook_stamp"] = proof.clone();
    let mut audit_hook = value.clone();
    audit_hook["audit"]["hook"] = proof.clone();
    let mut outbox_hook = value.clone();
    outbox_hook["outbox"]["hook"] = proof;
    let mut uppercase_digest = value.clone();
    uppercase_digest["request_digest"] = serde_json::Value::String("AB".repeat(32));
    let mut unknown = value.clone();
    unknown["operation"]["unexpected"] = serde_json::json!(true);
    let mut oversized = value.clone();
    oversized["operation"]["change"]["document"] = serde_json::Value::String("x".repeat(70 * 1024));
    let mut wrong_operation = value.clone();
    wrong_operation["operation"]["type"] = serde_json::json!("publish_hook_rule");
    wrong_formats.extend([
        no_outbox,
        bad_signature,
        noncanonical_signature_tail,
        hook_stamp,
        audit_hook,
        outbox_hook,
        uppercase_digest,
        unknown,
        oversized,
        wrong_operation,
    ]);
    for invalid in wrong_formats {
        let bytes = serde_json::to_vec(&invalid).unwrap();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        assert!(crate::security_wire::decode_with(&bytes, |bytes| memory.reserve(bytes)).is_err());
        assert_eq!(memory.usage().used, 0);
    }

    let DurableRecord::Integration(record) = durable else {
        unreachable!();
    };
    let mut invalid_envelopes = Vec::new();
    let mut wrong_action = (*record).clone();
    wrong_action.audit.action = "security.hook.trust.changed".into();
    invalid_envelopes.push(wrong_action);
    let mut wrong_event = (*record).clone();
    wrong_event.outbox.as_mut().unwrap().event_type = "security.hook.changed".into();
    invalid_envelopes.push(wrong_event);
    let mut wrong_aggregate = (*record).clone();
    wrong_aggregate.outbox.as_mut().unwrap().aggregate_id = "hook-trust:wrong".into();
    invalid_envelopes.push(wrong_aggregate);
    let mut wrong_object = (*record).clone();
    wrong_object.audit.object_ids = vec!["hook-trust:wrong".into()];
    invalid_envelopes.push(wrong_object);
    for invalid in invalid_envelopes {
        assert!(crate::engine::hook_trust::validate_envelope(&invalid).is_err());
    }
}

#[test]
fn format14_recovery_crosses_two_durable_intermediate_heads() {
    let root = tempfile::tempdir().unwrap();
    let fixture = RotationFixture::new();
    let admin = principal("tenant-a", "admin-a", true);
    let next_rule = signed_rule(&fixture.next, "key-next", 2, Some(fixture.old_stamp));
    let verified = fixture
        .roots
        .verify_rule(
            next_rule.change.document.as_bytes(),
            &STANDARD_NO_PAD
                .decode(next_rule.change.signature_base64.as_bytes())
                .unwrap(),
            "tenant-a",
            "key-next",
            Stage::ResourceWrite,
            2,
        )
        .unwrap();
    let next_stamp = RuleStamp {
        generation: verified.generation(),
        digest: *verified.digest(),
    };
    let stamps =
        HOOK_TRUST_STAGES.map(|stage| (stage == Stage::ResourceWrite).then_some(next_stamp));
    let catalog_digest = hook_catalog_digest("tenant-a", stamps).unwrap();
    let (second_transition, final_head) = signed_transition(
        &fixture.roots,
        &fixture.next_head,
        &fixture.next,
        &fixture.final_key,
        "key-final",
        catalog_digest,
    );

    let mut first_config = test_config::bounded_database_fixture(root.path());
    first_config.hook_trust_snapshot = Some(fixture.snapshot(vec![
        TrustHead::genesis("key-old"),
        fixture.next_head.clone(),
    ]));
    {
        let db = Database::open(first_config.clone()).unwrap();
        db.publish_object_policy(
            &admin,
            "policy-hook-trust-chain",
            &super::request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
        db.publish_hook_rule(&admin, "hook-chain-old", &fixture.old_rule)
            .unwrap();
        db.rotate_hook_trust(&admin, "hook-chain-first", &fixture.transition)
            .unwrap();
        db.publish_hook_rule(&admin, "hook-chain-next", &next_rule)
            .unwrap();
    }

    let mut second_config = first_config.clone();
    second_config.hook_trust_snapshot =
        Some(fixture.snapshot(vec![fixture.next_head.clone(), final_head.clone()]));
    let second_seq;
    {
        let db = Database::open(second_config).unwrap();
        second_seq = db
            .rotate_hook_trust(&admin, "hook-chain-second", &second_transition)
            .unwrap()
            .commit_seq;
        db.checkpoint().unwrap();
    }

    let mut final_config = first_config;
    final_config.hook_trust_snapshot = Some(fixture.snapshot(vec![final_head]));
    let db = Database::open(final_config).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, second_seq);
    assert!(
        db.rotate_hook_trust(&admin, "hook-chain-first", &fixture.transition)
            .unwrap()
            .idempotent_replay
    );
    assert!(
        db.rotate_hook_trust(&admin, "hook-chain-second", &second_transition)
            .unwrap()
            .idempotent_replay
    );
    let final_rule = signed_rule(&fixture.final_key, "key-final", 3, Some(next_stamp));
    assert_eq!(
        db.publish_hook_rule(&admin, "hook-chain-final", &final_rule)
            .unwrap()
            .version,
        3
    );
}

#[test]
fn format14_replica_context_advances_across_two_rotations() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let source_path = root.path().join("source-two-rotations");
    let backup = root.path().join("backup-two-rotations");
    let replica_path = root.path().join("replica-two-rotations");
    let fixture = RotationFixture::new();
    let admin = principal("tenant-a", "admin-a", true);
    let next_rule = signed_rule(&fixture.next, "key-next", 2, Some(fixture.old_stamp));
    let verified = fixture
        .roots
        .verify_rule(
            next_rule.change.document.as_bytes(),
            &STANDARD_NO_PAD
                .decode(next_rule.change.signature_base64.as_bytes())
                .unwrap(),
            "tenant-a",
            "key-next",
            Stage::ResourceWrite,
            2,
        )
        .unwrap();
    let next_stamp = RuleStamp {
        generation: verified.generation(),
        digest: *verified.digest(),
    };
    let stamps =
        HOOK_TRUST_STAGES.map(|stage| (stage == Stage::ResourceWrite).then_some(next_stamp));
    let catalog_digest = hook_catalog_digest("tenant-a", stamps).unwrap();
    let (second_transition, final_head) = signed_transition(
        &fixture.roots,
        &fixture.next_head,
        &fixture.next,
        &fixture.final_key,
        "key-final",
        catalog_digest,
    );

    let first_snapshot = fixture.snapshot(vec![
        TrustHead::genesis("key-old"),
        fixture.next_head.clone(),
    ]);
    let mut first_source_config = test_config::bounded_database_fixture(&source_path);
    first_source_config.hook_trust_snapshot = Some(first_snapshot.clone());
    let source = Database::open(first_source_config.clone()).unwrap();
    source
        .publish_object_policy(
            &admin,
            "policy-hook-trust-replica-chain",
            &super::request("tenant-a", 1, None, "admin-a"),
        )
        .unwrap();
    source
        .publish_hook_rule(&admin, "hook-replica-chain-old", &fixture.old_rule)
        .unwrap();
    source.backup(&backup).unwrap();
    source
        .enable_replication_source(crate::engine::replication::ReplicationSourceEnableRequest {
            backup_directory: backup.clone(),
            lineage_id: LineageId::parse("hook-trust-two-rotations").unwrap(),
            source_id: SourceId::parse("hook-trust-two-rotations-source").unwrap(),
            term: 1,
        })
        .unwrap();
    source
        .rotate_hook_trust(&admin, "hook-replica-chain-first", &fixture.transition)
        .unwrap();
    source
        .publish_hook_rule(&admin, "hook-replica-chain-next", &next_rule)
        .unwrap();
    let first_head = source.metrics().unwrap().commit_seq;
    source
        .export_replication_package(
            crate::engine::replication::ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: crate::engine::replication::ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();

    let mut replica_config = test_config::bounded_database_fixture(&replica_path);
    replica_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    replica_config.hook_trust_snapshot = Some(first_snapshot);
    let seed_request = crate::engine::replication::ManagedReplicaSeedRequest {
        backup_directory: backup,
        lineage_id: LineageId::parse("hook-trust-two-rotations").unwrap(),
        source_id: SourceId::parse("hook-trust-two-rotations-source").unwrap(),
        term: 1,
    };
    Database::initialize_managed_replica(replica_config.clone(), seed_request).unwrap();
    let packages = LocalPackageStore::open(
        source_path.join("replication"),
        DeviceIoGovernor::new(replica_config.resources.io.clone()).unwrap(),
        replica_config.replication,
    )
    .unwrap();
    Database::install_managed_replica(
        replica_config.clone(),
        crate::engine::replication::ManagedReplicaInstallRequest {
            source: &packages,
            target_head: first_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let read_manifest = |config: DatabaseConfig| {
        let replica = Database::open_managed_replica(config).unwrap();
        serde_json::from_slice::<ReplicaGenerationManifest>(
            &replica.current_repair_manifest_transfer().unwrap().bytes,
        )
        .unwrap()
    };
    let first_generation = read_manifest(replica_config.clone());
    let first_context = first_generation.validation_context_digest.unwrap();

    drop(source);
    let second_snapshot = fixture.snapshot(vec![fixture.next_head.clone(), final_head.clone()]);
    let mut second_source_config = first_source_config.clone();
    second_source_config.hook_trust_snapshot = Some(second_snapshot.clone());
    let source = Database::open(second_source_config).unwrap();
    let second_head = source
        .rotate_hook_trust(&admin, "hook-replica-chain-second", &second_transition)
        .unwrap()
        .commit_seq;
    source
        .export_replication_package(
            crate::engine::replication::ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: crate::engine::replication::ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    replica_config.hook_trust_snapshot = Some(second_snapshot);
    Database::install_managed_replica(
        replica_config.clone(),
        crate::engine::replication::ManagedReplicaInstallRequest {
            source: &packages,
            target_head: second_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let second_generation = read_manifest(replica_config.clone());
    let second_context = second_generation.validation_context_digest.unwrap();
    assert_ne!(second_context, first_context);

    drop(source);
    let final_snapshot = fixture.snapshot(vec![final_head]);
    let mut final_source_config = first_source_config;
    final_source_config.hook_trust_snapshot = Some(final_snapshot.clone());
    let source = Database::open(final_source_config).unwrap();
    let final_rule = signed_rule(&fixture.final_key, "key-final", 3, Some(next_stamp));
    source
        .publish_hook_rule(&admin, "hook-replica-chain-final", &final_rule)
        .unwrap();
    let final_database_head = source.metrics().unwrap().commit_seq;
    source
        .export_replication_package(
            crate::engine::replication::ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 32,
                maximum_payload_bytes: 1024 * 1024,
                encoding: crate::engine::replication::ReplicationExportEncoding::raw(),
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap()
        .unwrap();
    replica_config.hook_trust_snapshot = Some(final_snapshot);
    Database::install_managed_replica(
        replica_config.clone(),
        crate::engine::replication::ManagedReplicaInstallRequest {
            source: &packages,
            target_head: final_database_head,
            deadline: Deadline::after(Duration::from_secs(30)),
        },
    )
    .unwrap();
    let final_generation = read_manifest(replica_config.clone());
    let final_context = final_generation.validation_context_digest.unwrap();
    assert_ne!(final_context, first_context);
    assert_ne!(final_context, second_context);
    let replica = Database::open_managed_replica(replica_config).unwrap();
    assert_eq!(replica.verify().unwrap().commit_seq, final_database_head);
    assert_eq!(
        replica
            .object_policy_state()
            .unwrap()
            .hooks
            .trust_head("tenant-a")
            .unwrap()
            .active_key_id(),
        "key-final"
    );
}
