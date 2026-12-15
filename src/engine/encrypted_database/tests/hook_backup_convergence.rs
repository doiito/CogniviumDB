use crate::engine::test_tempdir as tempfile;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD_NO_PAD};
use cognivium_backup_local::{BackupManifest, MANIFEST};
use cognivium_hook_ir::{
    Action, Clause, FailurePolicy, Field, HookTrustSnapshotV2, ResourceListField, Rule, RuleStamp,
    Stage, TrustHead, TrustLineage, TrustedKey, TrustedKeys,
};
use cognivium_replication_api::{LineageId, SourceId};
use cognivium_replication_local::{GenerationIntegrityPolicy, ReplicationExportEncoding};
use cognivium_resource_api::ManagedWriteResponse;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::json;

use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;

const TENANT: &str = "tenant-a";
const KEY: &str = "backup-convergence-key";
const ADMINISTRATOR: &str = "backup-convergence-admin";
const WRITER: &str = "backup-convergence-writer";
const WORKSPACE: &str = "backup-convergence-space";
const PURPOSE: &str = "backup-convergence-research";
const SOURCE: &str = "backup-convergence-source";
const CLASSIFICATION: &str = "backup-convergence-internal";

struct Fixture {
    signing_key: Ed25519KeyPair,
    snapshot: HookTrustSnapshotV2,
}

impl Fixture {
    fn new() -> Self {
        let signing_key = Ed25519KeyPair::from_seed_unchecked(&[117; 32]).unwrap();
        let roots = TrustedKeys::from_operator_roots([TrustedKey {
            tenant: TENANT.into(),
            key_id: KEY.into(),
            public_key: signing_key.public_key().as_ref().try_into().unwrap(),
        }])
        .unwrap();
        let snapshot = HookTrustSnapshotV2::new(
            roots.clone(),
            [TrustLineage::new(TENANT, KEY, vec![TrustHead::genesis(KEY)], &roots).unwrap()],
        )
        .unwrap();
        Self {
            signing_key,
            snapshot,
        }
    }

    fn config(&self, path: &Path) -> DatabaseConfig {
        config_with_identity(
            path,
            Some(self.snapshot.clone()),
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_ID,
        )
    }
}

fn config_with_identity(
    path: &Path,
    snapshot: Option<HookTrustSnapshotV2>,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    key_id: &str,
) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(database_id, security_domain, key_id).unwrap(),
    );
    config.hook_trust_snapshot = snapshot;
    config
}

fn runtime() -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap()
}

fn policy_scope() -> ObjectPolicyRequestScope<'static> {
    ObjectPolicyRequestScope {
        agent: None,
        purpose: None,
        workspace: None,
    }
}

fn bootstrap_principal() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::bootstrap(TENANT, ADMINISTRATOR, 17, [0x71; 32], policy_scope()).unwrap()
}

fn administrator() -> ObjectPolicyPrincipal {
    ObjectPolicyPrincipal::authenticated(TENANT, ADMINISTRATOR, 17, [0x71; 32], policy_scope())
        .unwrap()
}

fn publish_policy(database: &EncryptedDatabase) {
    let response = database
        .publish_object_policy(
            &bootstrap_principal(),
            "backup-convergence-policy",
            &ObjectPolicyPublishRequest {
                document: json!({
                    "format": "cognivium.object-policy.v1",
                    "tenant": TENANT,
                    "generation": 1,
                    "rules": [
                        {
                            "id": "backup-convergence-manage-rule",
                            "effect": "allow",
                            "actions": [crate::engine::object_policy::MANAGE_ACTION],
                            "selector": {
                                "subjects": [ADMINISTRATOR],
                                "kinds": ["security_policy"]
                            },
                            "fields": {"all": true, "names": []}
                        },
                        {
                            "id": "backup-convergence-writer-rule",
                            "effect": "allow",
                            "actions": ["resource.write"],
                            "selector": {
                                "subjects": [WRITER],
                                "kinds": ["resource"],
                                "workspaces": [WORKSPACE],
                                "purposes": [PURPOSE]
                            },
                            "fields": {"all": true, "names": []}
                        }
                    ],
                    "create_defaults": {
                        "classification": CLASSIFICATION,
                        "source": SOURCE,
                        "labels": {"backup-convergence-review": "pending"}
                    }
                })
                .to_string(),
                expected_generation: None,
                deadline_ms: 30_000,
            },
        )
        .unwrap();
    assert_eq!((response.version, response.commit_seq), (1, 1));
}

fn signed_rule_request(
    key: &Ed25519KeyPair,
    generation: u64,
    previous: Option<RuleStamp>,
    stage: Stage,
    clauses: Vec<Clause>,
    action: Action,
) -> HookRulePublishRequest {
    let rule = Rule {
        format: "cognivium-hook-ir.v1".into(),
        tenant: TENANT.into(),
        key_id: KEY.into(),
        generation,
        expected_previous_generation: previous.map(|stamp| stamp.generation),
        expected_previous_digest: previous.map(|stamp| stamp.digest),
        stage,
        expires_at_unix_ms: u64::try_from(now_millis()).unwrap() + 600_000,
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
            key_id: KEY.into(),
            stage,
        },
        deadline_ms: 30_000,
    }
}

fn gate_request(
    fixture: &Fixture,
    generation: u64,
    previous: Option<RuleStamp>,
) -> HookRulePublishRequest {
    signed_rule_request(
        &fixture.signing_key,
        generation,
        previous,
        Stage::ResourceWrite,
        vec![Clause {
            field: Field::ResourceKind,
            equals: "resource".into(),
        }],
        Action::CanonicalizeResourceList {
            field: ResourceListField::Types,
        },
    )
}

fn trigger_request(
    fixture: &Fixture,
    generation: u64,
    previous: Option<RuleStamp>,
) -> HookRulePublishRequest {
    signed_rule_request(
        &fixture.signing_key,
        generation,
        previous,
        Stage::ResourceTrigger,
        vec![Clause {
            field: Field::ResourceKind,
            equals: "resource".into(),
        }],
        Action::TagAudit {
            tag: format!("backup-convergence-trigger-v{generation}"),
        },
    )
}

fn event_request(
    fixture: &Fixture,
    generation: u64,
    previous: Option<RuleStamp>,
) -> HookRulePublishRequest {
    signed_rule_request(
        &fixture.signing_key,
        generation,
        previous,
        Stage::Event,
        vec![Clause {
            field: Field::EventType,
            equals: "resource.changed".into(),
        }],
        Action::RouteOutbox {
            route: format!("backup-convergence-route-v{generation}"),
        },
    )
}

fn publish_business_rules(
    database: &EncryptedDatabase,
    fixture: &Fixture,
    generation: u64,
    previous: Option<[RuleStamp; 3]>,
) -> [RuleStamp; 3] {
    let principal = administrator();
    let previous = previous.map(|stamps| stamps.into_iter().map(Some).collect::<Vec<_>>());
    let previous = previous.unwrap_or_else(|| vec![None; 3]);
    let requests = [
        gate_request(fixture, generation, previous[0]),
        trigger_request(fixture, generation, previous[1]),
        event_request(fixture, generation, previous[2]),
    ];
    let mut stamps = Vec::with_capacity(3);
    for (offset, request) in requests.iter().enumerate() {
        let receipt = database
            .publish_hook_rule_with_receipt(
                &principal,
                &format!("backup-convergence-rule-v{generation}-{offset}"),
                request,
            )
            .unwrap();
        stamps.push(receipt.stamp());
    }
    stamps.try_into().unwrap()
}

fn write_capability(database: &EncryptedDatabase) -> EncryptedResourceWriteCapability {
    let authority = QueryIdentityAuthority::trusted_host();
    let principal = authority
        .issue(
            TENANT,
            WRITER,
            23,
            [0x73; 32],
            QueryIdentityGrant {
                capabilities: BTreeSet::from(["resource.write".to_owned()]),
                agent: Some("backup-convergence-agent".into()),
                purpose: Some(PURPOSE.into()),
                workspace: Some(WORKSPACE.into()),
                sources: Some(BTreeSet::from([SOURCE.into()])),
                classifications: Some(BTreeSet::from([CLASSIFICATION.into()])),
                targets: None,
                expires_at: Deadline::after(Duration::from_secs(30)),
            },
        )
        .unwrap();
    database.resource_write_capability(principal).unwrap()
}

fn business_request(id: &str, iri: &str) -> ResourceWriteRequest {
    ResourceWriteRequest {
        id: Some(id.into()),
        payload: ResourcePayload::Resource {
            iri: iri.into(),
            types: vec![
                "urn:type:z-backup-sensitive".into(),
                "urn:type:a-backup-sensitive".into(),
                "urn:type:z-backup-sensitive".into(),
            ],
            scope: "backup-convergence-scope".into(),
        },
        attributes: Default::default(),
        expected_version: None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TreeEntry {
    Directory,
    File { bytes: u64, digest: String },
}

fn file_digest(path: &Path) -> (u64, String) {
    let mut file = File::open(path).unwrap();
    let mut hasher = blake3::Hasher::new();
    let mut bytes = 0_u64;
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        bytes = bytes.checked_add(u64::try_from(read).unwrap()).unwrap();
        hasher.update(&buffer[..read]);
    }
    (bytes, hasher.finalize().to_hex().to_string())
}

fn tree_inventory(root: &Path) -> BTreeMap<String, TreeEntry> {
    fn visit(root: &Path, directory: &Path, inventory: &mut BTreeMap<String, TreeEntry>) {
        let mut entries = fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap())
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            let metadata = fs::symlink_metadata(&path).unwrap();
            if metadata.file_type().is_dir() {
                assert!(inventory.insert(relative, TreeEntry::Directory).is_none());
                visit(root, &path, inventory);
            } else if metadata.file_type().is_file() {
                let (bytes, digest) = file_digest(&path);
                assert_eq!(bytes, metadata.len());
                assert!(
                    inventory
                        .insert(relative, TreeEntry::File { bytes, digest })
                        .is_none()
                );
            } else {
                panic!(
                    "special or symbolic entry in certified tree: {}",
                    path.display()
                );
            }
        }
    }

    let mut inventory = BTreeMap::new();
    visit(root, root, &mut inventory);
    inventory
}

fn assert_manifest_tree(
    backup: &Path,
    manifest: &BackupManifest,
    expected_head: u64,
    snapshot: &HookTrustSnapshotV2,
) {
    assert_eq!(manifest.format_version, 2);
    assert_eq!(manifest.commit_seq, expected_head);
    assert_eq!(
        manifest.hook_trust_snapshot_digest,
        Some(snapshot.canonical_digest().unwrap())
    );
    let inventory = tree_inventory(backup);
    let mut expected_files = manifest.files.keys().cloned().collect::<BTreeSet<_>>();
    assert!(expected_files.insert(MANIFEST.into()));
    let observed_files = inventory
        .iter()
        .filter_map(|(path, entry)| matches!(entry, TreeEntry::File { .. }).then_some(path.clone()))
        .collect::<BTreeSet<_>>();
    assert_eq!(observed_files, expected_files);
    for (relative, expected) in &manifest.files {
        assert_eq!(
            inventory.get(relative),
            Some(&TreeEntry::File {
                bytes: expected.bytes,
                digest: expected.blake3.clone(),
            }),
            "backup file differs from manifest: {relative}"
        );
    }
}

fn assert_tree_omits(root: &Path, text_markers: &[&str]) {
    let mut markers = text_markers
        .iter()
        .map(|marker| marker.as_bytes().to_vec())
        .collect::<Vec<_>>();
    for value in 1_u8..=16 {
        markers.push(vec![value; 32]);
    }
    let maximum = markers.iter().map(Vec::len).max().unwrap();
    for (relative, entry) in tree_inventory(root) {
        if !matches!(entry, TreeEntry::File { .. }) {
            continue;
        }
        let path = root.join(&relative);
        let mut file = File::open(&path).unwrap();
        let mut buffer = [0_u8; 64 * 1024];
        let mut overlap = Vec::new();
        loop {
            let read = file.read(&mut buffer).unwrap();
            if read == 0 {
                break;
            }
            let mut window = Vec::with_capacity(overlap.len() + read);
            window.extend_from_slice(&overlap);
            window.extend_from_slice(&buffer[..read]);
            for marker in &markers {
                assert!(
                    !window
                        .windows(marker.len())
                        .any(|candidate| candidate == marker),
                    "plaintext marker present in {}",
                    path.display()
                );
            }
            let keep = maximum.saturating_sub(1).min(window.len());
            overlap.clear();
            overlap.extend_from_slice(&window[window.len() - keep..]);
        }
    }
}

fn restore_and_open(
    backup: &Path,
    config: DatabaseConfig,
    expected: &BackupManifest,
) -> EncryptedDatabase {
    let restored = EncryptedDatabase::restore(backup, config.clone(), runtime()).unwrap();
    assert_eq!(&restored, expected);
    let finalized = EncryptedDatabase::finalize_restore(backup, config.clone(), runtime()).unwrap();
    assert_eq!(&finalized, expected);
    let database = EncryptedDatabase::open(config, runtime()).unwrap();
    assert_eq!(database.commit_seq().unwrap(), expected.commit_seq);
    database
}

fn assert_response_identity(
    source: &ManagedWriteResponse,
    restored: &ManagedWriteResponse,
    expected_replay: bool,
) {
    assert!(!source.idempotent_replay);
    assert_eq!(source.id, restored.id);
    assert_eq!(source.version, restored.version);
    assert_eq!(source.commit_seq, restored.commit_seq);
    assert_eq!(restored.idempotent_replay, expected_replay);
}

fn assert_rule_semantics(
    source: &EncryptedHookRuleCommitReceipt,
    restored: &EncryptedHookRuleCommitReceipt,
    exact_durable: bool,
) {
    assert_response_identity(source.response(), restored.response(), exact_durable);
    assert_eq!(source.stamp(), restored.stamp());
    assert_eq!(source.audit().tenant_id, restored.audit().tenant_id);
    assert_eq!(source.audit().action, restored.audit().action);
    assert_eq!(source.audit().subject, restored.audit().subject);
    assert_eq!(source.audit().object_ids, restored.audit().object_ids);
    assert_eq!(source.audit().outcome, restored.audit().outcome);
    assert_eq!(source.audit().commit_seq, restored.audit().commit_seq);
    assert_eq!(source.audit().hook, restored.audit().hook);
    assert_eq!(source.outbox().tenant_id, restored.outbox().tenant_id);
    assert_eq!(source.outbox().event_type, restored.outbox().event_type);
    assert_eq!(source.outbox().aggregate_id, restored.outbox().aggregate_id);
    assert_eq!(source.outbox().commit_seq, restored.outbox().commit_seq);
    assert_eq!(source.outbox().hook, restored.outbox().hook);
    if exact_durable {
        assert_eq!(source.response().trace_id, restored.response().trace_id);
        assert_eq!(
            serde_json::to_value(source.audit()).unwrap(),
            serde_json::to_value(restored.audit()).unwrap()
        );
        assert_eq!(
            serde_json::to_value(source.outbox()).unwrap(),
            serde_json::to_value(restored.outbox()).unwrap()
        );
    }
}

fn assert_resource_semantics(
    source: &EncryptedResourceCommitReceipt,
    restored: &EncryptedResourceCommitReceipt,
    exact_durable: bool,
) {
    assert_response_identity(source.response(), restored.response(), exact_durable);
    assert_eq!(source.format_version(), restored.format_version());
    assert_eq!(source.resource(), restored.resource());
    assert_eq!(source.original_list(), restored.original_list());
    assert_eq!(
        source.resource_write_stamp(),
        restored.resource_write_stamp()
    );
    assert_eq!(source.audit().tenant_id, restored.audit().tenant_id);
    assert_eq!(source.audit().action, restored.audit().action);
    assert_eq!(source.audit().subject, restored.audit().subject);
    assert_eq!(source.audit().object_ids, restored.audit().object_ids);
    assert_eq!(source.audit().outcome, restored.audit().outcome);
    assert_eq!(source.audit().commit_seq, restored.audit().commit_seq);
    assert_eq!(source.audit().hook, restored.audit().hook);
    assert_eq!(source.outbox().tenant_id, restored.outbox().tenant_id);
    assert_eq!(source.outbox().event_type, restored.outbox().event_type);
    assert_eq!(source.outbox().aggregate_id, restored.outbox().aggregate_id);
    assert_eq!(source.outbox().commit_seq, restored.outbox().commit_seq);
    assert_eq!(source.outbox().hook, restored.outbox().hook);
    if exact_durable {
        assert_eq!(source.response().trace_id, restored.response().trace_id);
        assert_eq!(
            serde_json::to_value(source.audit()).unwrap(),
            serde_json::to_value(restored.audit()).unwrap()
        );
        assert_eq!(
            serde_json::to_value(source.outbox()).unwrap(),
            serde_json::to_value(restored.outbox()).unwrap()
        );
    }
}

fn assert_exact_query_observation(
    source_response: &ManagedWriteResponse,
    observed_response: &ManagedWriteResponse,
    source_audit: &AuditEvent,
    observed_audit: &AuditEvent,
    source_outbox: &OutboxEvent,
    observed_outbox: &OutboxEvent,
) {
    assert_eq!(source_response.trace_id, observed_response.trace_id);
    assert_eq!(
        source_response.idempotent_replay,
        observed_response.idempotent_replay
    );
    assert_eq!(
        serde_json::to_value(source_audit).unwrap(),
        serde_json::to_value(observed_audit).unwrap()
    );
    assert_eq!(
        serde_json::to_value(source_outbox).unwrap(),
        serde_json::to_value(observed_outbox).unwrap()
    );
}

fn managed_config(
    fixture: &Fixture,
    path: &Path,
    access_mode: DatabaseAccessMode,
) -> DatabaseConfig {
    let mut config = fixture.config(path);
    config.access_mode = access_mode;
    config
        .encrypted_replication
        .storage
        .capacity_emergency_reserve_bytes = 0;
    config.encrypted_replication.export_memory_hard_bytes = 384 * 1024 * 1024;
    config.replication_install.generation_growth_reserve_bytes = 64 * 1024 * 1024;
    config.replication_generation.format =
        ReplicationGenerationFormat::V2(GenerationIntegrityPolicy::flat_v2());
    config
}

fn managed_seed_request(backup_directory: PathBuf) -> ManagedReplicaSeedRequest {
    ManagedReplicaSeedRequest {
        backup_directory,
        lineage_id: LineageId::parse("encrypted-query-service-lineage").unwrap(),
        source_id: SourceId::parse("encrypted-query-service-source").unwrap(),
        term: 1,
    }
}

fn managed_source_request(backup_directory: PathBuf) -> ReplicationSourceEnableRequest {
    ReplicationSourceEnableRequest {
        backup_directory,
        lineage_id: LineageId::parse("encrypted-query-service-lineage").unwrap(),
        source_id: SourceId::parse("encrypted-query-service-source").unwrap(),
        term: 1,
    }
}

#[test]
fn encrypted_managed_query_service_refreshes_head_five_to_nine_and_pins_old_lease() {
    let root = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let source_path = root.path().join("managed-query-source");
    let backup_path = root.path().join("managed-query-seed");
    let replica_path = root.path().join("managed-query-replica");
    let runtime = runtime();
    let source = EncryptedDatabase::open(
        managed_config(&fixture, &source_path, DatabaseAccessMode::ReadWrite),
        runtime.clone(),
    )
    .unwrap();
    publish_policy(&source);

    let first_requests = [
        gate_request(&fixture, 1, None),
        trigger_request(&fixture, 1, None),
        event_request(&fixture, 1, None),
    ];
    let mut first_rule_receipts = Vec::new();
    for (offset, request) in first_requests.iter().enumerate() {
        first_rule_receipts.push(
            source
                .publish_hook_rule_with_receipt(
                    &administrator(),
                    &format!("managed-query-rule-v1-{offset}"),
                    request,
                )
                .unwrap(),
        );
    }
    assert_eq!(source.commit_seq().unwrap(), 4);
    let first_resource = write_capability(&source)
        .upsert_with_receipt(
            &source,
            "managed-query-resource-v1",
            &business_request("managed-query-resource-v1", "urn:managed-query:resource-v1"),
        )
        .unwrap();
    assert_eq!(first_resource.response().commit_seq, 5);
    let manifest = source.backup(&backup_path).unwrap();
    assert_eq!(manifest.commit_seq, 5);
    source
        .enable_replication_source(managed_source_request(backup_path.clone()))
        .unwrap();

    let replica_config =
        managed_config(&fixture, &replica_path, DatabaseAccessMode::ReadOnlyReplica);
    let seeded = EncryptedDatabase::initialize_managed_replica_with_runtime(
        replica_config.clone(),
        managed_seed_request(backup_path.clone()),
        runtime.clone(),
    )
    .unwrap();
    assert_eq!(seeded.installed_head, 5);
    assert!(matches!(
        EncryptedDatabase::open(replica_config.clone(), runtime.clone()),
        Err(Error::RecoveryRequired { ref code, .. })
            if code == "ENCRYPTED_READ_ONLY_UNAVAILABLE"
    ));
    let mut writable_service_config = replica_config.clone();
    writable_service_config.access_mode = DatabaseAccessMode::ReadWrite;
    assert!(matches!(
        EncryptedManagedReplicaService::open_with_runtime(writable_service_config, runtime.clone()),
        Err(Error::InvalidInput(_))
    ));
    let service =
        EncryptedManagedReplicaService::open_with_runtime(replica_config.clone(), runtime.clone())
            .unwrap();
    let old_lease = service.acquire().unwrap();
    assert_eq!(old_lease.installed_head(), 5);
    assert_eq!(old_lease.commit_seq().unwrap(), 5);
    assert_eq!(old_lease.active_index_count().unwrap(), 0);
    assert_eq!(
        old_lease.hook_snapshot_digest(),
        &seeded.hook_snapshot_digest
    );
    assert_eq!(
        old_lease.validation_context_digest(),
        &seeded.validation_context_digest
    );
    for (source_receipt, sequence) in first_rule_receipts.iter().zip(2..=4) {
        let replica_receipt = old_lease.hook_rule_observation(sequence, 30_000).unwrap();
        assert_rule_semantics(source_receipt, &replica_receipt, false);
        assert_exact_query_observation(
            source_receipt.response(),
            replica_receipt.response(),
            source_receipt.audit(),
            replica_receipt.audit(),
            source_receipt.outbox(),
            replica_receipt.outbox(),
        );
    }
    let replica_first_resource = old_lease.resource_observation(5, 30_000).unwrap();
    assert_resource_semantics(&first_resource, &replica_first_resource, false);
    assert_exact_query_observation(
        first_resource.response(),
        replica_first_resource.response(),
        first_resource.audit(),
        replica_first_resource.audit(),
        first_resource.outbox(),
        replica_first_resource.outbox(),
    );
    assert!(replica_first_resource.original_list().is_some());

    let first_stamps: [RuleStamp; 3] = first_rule_receipts
        .iter()
        .map(EncryptedHookRuleCommitReceipt::stamp)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let second_requests = [
        gate_request(&fixture, 2, Some(first_stamps[0])),
        trigger_request(&fixture, 2, Some(first_stamps[1])),
        event_request(&fixture, 2, Some(first_stamps[2])),
    ];
    let mut second_rule_receipts = Vec::new();
    for (offset, request) in second_requests.iter().enumerate() {
        second_rule_receipts.push(
            source
                .publish_hook_rule_with_receipt(
                    &administrator(),
                    &format!("managed-query-rule-v2-{offset}"),
                    request,
                )
                .unwrap(),
        );
    }
    let second_resource = write_capability(&source)
        .upsert_with_receipt(
            &source,
            "managed-query-resource-v2",
            &business_request("managed-query-resource-v2", "urn:managed-query:resource-v2"),
        )
        .unwrap();
    assert_eq!(source.commit_seq().unwrap(), 9);
    assert_eq!(second_resource.response().commit_seq, 9);
    let exported = source
        .export_replication_package(
            ReplicationExportRequest {
                last_commit_seq: None,
                target_page_bytes: 16 * 1024,
                maximum_pages: 64,
                maximum_payload_bytes: 16 * 1024 * 1024,
                encoding: ReplicationExportEncoding::adaptive_lz4_fast(),
            },
            Deadline::after(Duration::from_secs(180)),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        (exported.first_commit_seq, exported.last_commit_seq),
        (6, 9)
    );
    let packages = source
        .replication_package_source(Deadline::after(Duration::from_secs(180)))
        .unwrap();
    let installed = EncryptedDatabase::install_managed_replica_with_runtime(
        replica_config,
        EncryptedManagedReplicaInstallRequest {
            source: &packages,
            target_head: 9,
            deadline: Deadline::after(Duration::from_secs(180)),
        },
        runtime,
    )
    .unwrap();
    assert_eq!((installed.previous_head, installed.installed_head), (5, 9));
    assert_eq!(service.acquire().unwrap().installed_head(), 5);

    let refreshed = service.refresh().unwrap();
    assert!(refreshed.switched);
    assert_eq!((refreshed.previous_head, refreshed.active_head), (5, 9));
    let current_lease = service.acquire().unwrap();
    assert_eq!(current_lease.installed_head(), 9);
    assert_eq!(current_lease.commit_seq().unwrap(), 9);
    assert_eq!(old_lease.commit_seq().unwrap(), 5);
    for (source_receipt, sequence) in second_rule_receipts.iter().zip(6..=8) {
        let replica_receipt = current_lease
            .hook_rule_observation(sequence, 30_000)
            .unwrap();
        assert_rule_semantics(source_receipt, &replica_receipt, false);
        assert_exact_query_observation(
            source_receipt.response(),
            replica_receipt.response(),
            source_receipt.audit(),
            replica_receipt.audit(),
            source_receipt.outbox(),
            replica_receipt.outbox(),
        );
    }
    let replica_second_resource = current_lease.resource_observation(9, 30_000).unwrap();
    assert_resource_semantics(&second_resource, &replica_second_resource, false);
    assert_exact_query_observation(
        second_resource.response(),
        replica_second_resource.response(),
        second_resource.audit(),
        replica_second_resource.audit(),
        second_resource.outbox(),
        replica_second_resource.outbox(),
    );
    assert!(replica_second_resource.original_list().is_some());
    assert!(!service.refresh().unwrap().switched);
}

#[test]
fn encrypted_rule_allowed_states_converge_through_backup_and_private_restore() {
    let root = tempfile::tempdir().unwrap();
    for after_commit in [false, true] {
        let fixture = Fixture::new();
        let case = if after_commit { "after" } else { "before" };
        let source_path = root.path().join(format!("rule-{case}-source"));
        let backup_path = root.path().join(format!("rule-{case}-backup"));
        let restored_path = root.path().join(format!("rule-{case}-restored"));
        let source = EncryptedDatabase::open(fixture.config(&source_path), runtime()).unwrap();
        publish_policy(&source);
        let request = signed_rule_request(
            &fixture.signing_key,
            1,
            None,
            Stage::Event,
            vec![Clause {
                field: Field::EventType,
                equals: "backup.convergence.changed".into(),
            }],
            Action::RouteOutbox {
                route: "backup-convergence-rule-route-v1".into(),
            },
        );
        let source_receipt = after_commit.then(|| {
            source
                .publish_hook_rule_with_receipt(
                    &administrator(),
                    "backup-convergence-rule-state",
                    &request,
                )
                .unwrap()
        });
        let expected_head = if after_commit { 2 } else { 1 };
        let manifest = source.backup(&backup_path).unwrap();
        assert_manifest_tree(&backup_path, &manifest, expected_head, &fixture.snapshot);
        let immutable_backup = tree_inventory(&backup_path);

        let source_receipt = source_receipt.unwrap_or_else(|| {
            source
                .publish_hook_rule_with_receipt(
                    &administrator(),
                    "backup-convergence-rule-state",
                    &request,
                )
                .unwrap()
        });
        if after_commit {
            let next = signed_rule_request(
                &fixture.signing_key,
                2,
                Some(source_receipt.stamp()),
                Stage::Event,
                vec![Clause {
                    field: Field::EventType,
                    equals: "backup.convergence.changed".into(),
                }],
                Action::RouteOutbox {
                    route: "backup-convergence-rule-route-v2".into(),
                },
            );
            source
                .publish_hook_rule_with_receipt(
                    &administrator(),
                    "backup-convergence-rule-future",
                    &next,
                )
                .unwrap();
            assert_eq!(source.commit_seq().unwrap(), 3);
        } else {
            assert_eq!(source.commit_seq().unwrap(), 2);
        }
        assert_eq!(tree_inventory(&backup_path), immutable_backup);

        let restored = restore_and_open(&backup_path, fixture.config(&restored_path), &manifest);
        let restored_receipt = restored
            .publish_hook_rule_with_receipt(
                &administrator(),
                "backup-convergence-rule-state",
                &request,
            )
            .unwrap();
        assert_rule_semantics(&source_receipt, &restored_receipt, after_commit);
        assert_eq!(restored.commit_seq().unwrap(), 2);
        assert_eq!(tree_inventory(&backup_path), immutable_backup);
        let markers = [
            "backup-convergence-manage-rule",
            "backup-convergence-rule-route-v1",
            "backup-convergence-rule-state",
        ];
        assert_tree_omits(&backup_path, &markers);
        assert_tree_omits(&restored_path, &markers);
    }
}

#[test]
fn encrypted_hooked_resource_allowed_states_converge_and_backup_stays_immutable() {
    let root = tempfile::tempdir().unwrap();
    for after_commit in [false, true] {
        let fixture = Fixture::new();
        let case = if after_commit { "after" } else { "before" };
        let source_path = root.path().join(format!("resource-{case}-source"));
        let backup_path = root.path().join(format!("resource-{case}-backup"));
        let restored_path = root.path().join(format!("resource-{case}-restored"));
        let source = EncryptedDatabase::open(fixture.config(&source_path), runtime()).unwrap();
        publish_policy(&source);
        let first_stamps = publish_business_rules(&source, &fixture, 1, None);
        assert_eq!(source.commit_seq().unwrap(), 4);
        let request = business_request(
            "backup-convergence-resource",
            "urn:backup-convergence:resource-sensitive",
        );
        let source_receipt = after_commit.then(|| {
            write_capability(&source)
                .upsert_with_receipt(&source, "backup-convergence-resource-state", &request)
                .unwrap()
        });
        let expected_head = if after_commit { 5 } else { 4 };
        let manifest = source.backup(&backup_path).unwrap();
        assert_manifest_tree(&backup_path, &manifest, expected_head, &fixture.snapshot);
        let immutable_backup = tree_inventory(&backup_path);

        let source_receipt = source_receipt.unwrap_or_else(|| {
            write_capability(&source)
                .upsert_with_receipt(&source, "backup-convergence-resource-state", &request)
                .unwrap()
        });
        if after_commit {
            let second_stamps = publish_business_rules(&source, &fixture, 2, Some(first_stamps));
            assert!(second_stamps.iter().all(|stamp| stamp.generation == 2));
            let future = business_request(
                "backup-convergence-resource-future",
                "urn:backup-convergence:future-sensitive",
            );
            write_capability(&source)
                .upsert_with_receipt(&source, "backup-convergence-resource-future-state", &future)
                .unwrap();
            assert_eq!(source.commit_seq().unwrap(), 9);
        } else {
            assert_eq!(source.commit_seq().unwrap(), 5);
        }
        assert_eq!(tree_inventory(&backup_path), immutable_backup);

        let restored = restore_and_open(&backup_path, fixture.config(&restored_path), &manifest);
        let restored_receipt = write_capability(&restored)
            .upsert_with_receipt(&restored, "backup-convergence-resource-state", &request)
            .unwrap();
        assert_resource_semantics(&source_receipt, &restored_receipt, after_commit);
        assert_eq!(restored.commit_seq().unwrap(), 5);
        assert_eq!(tree_inventory(&backup_path), immutable_backup);
        let markers = [
            "backup-convergence-writer-rule",
            "backup-convergence-trigger-v1",
            "backup-convergence-route-v1",
            "backup-convergence-resource-state",
            "urn:backup-convergence:resource-sensitive",
            "urn:type:z-backup-sensitive",
            "urn:type:a-backup-sensitive",
        ];
        assert_tree_omits(&backup_path, &markers);
        assert_tree_omits(&restored_path, &markers);
    }
}

fn restore_staging(target: &Path) -> PathBuf {
    target.parent().unwrap().join(format!(
        ".cognivium-restore-{}",
        blake3::hash(target.file_name().unwrap().as_encoded_bytes())
    ))
}

fn assert_rejected_without_parent_mutation(backup: &Path, target: &Path, config: DatabaseConfig) {
    let parent = target.parent().unwrap();
    let before = tree_inventory(parent);
    assert!(EncryptedDatabase::restore(backup, config, runtime()).is_err());
    assert_eq!(tree_inventory(parent), before);
    assert!(!target.exists());
    assert!(!restore_staging(target).exists());
}

#[test]
fn encrypted_hook_restore_rejects_wrong_bindings_before_tree_mutation() {
    let root = tempfile::tempdir().unwrap();
    let fixture = Fixture::new();
    let source_path = root.path().join("negative-source");
    let backup_path = root.path().join("negative-backup");
    let source = EncryptedDatabase::open(fixture.config(&source_path), runtime()).unwrap();
    publish_policy(&source);
    let manifest = source.backup(&backup_path).unwrap();
    assert_manifest_tree(&backup_path, &manifest, 1, &fixture.snapshot);
    drop(source);

    let missing_snapshot = root.path().join("negative-missing-snapshot");
    assert_rejected_without_parent_mutation(
        &backup_path,
        &missing_snapshot,
        config_with_identity(
            &missing_snapshot,
            None,
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_ID,
        ),
    );

    let other_key = Ed25519KeyPair::from_seed_unchecked(&[119; 32]).unwrap();
    let other_roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: TENANT.into(),
        key_id: "backup-convergence-other-key".into(),
        public_key: other_key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let other_snapshot = HookTrustSnapshotV2::new(
        other_roots.clone(),
        [TrustLineage::new(
            TENANT,
            "backup-convergence-other-key",
            vec![TrustHead::genesis("backup-convergence-other-key")],
            &other_roots,
        )
        .unwrap()],
    )
    .unwrap();
    let wrong_snapshot = root.path().join("negative-wrong-snapshot");
    assert_rejected_without_parent_mutation(
        &backup_path,
        &wrong_snapshot,
        config_with_identity(
            &wrong_snapshot,
            Some(other_snapshot),
            DATABASE_ID,
            SECURITY_DOMAIN,
            KEY_ID,
        ),
    );

    let wrong_database = root.path().join("negative-wrong-database");
    assert_rejected_without_parent_mutation(
        &backup_path,
        &wrong_database,
        config_with_identity(
            &wrong_database,
            Some(fixture.snapshot.clone()),
            [121; 16],
            SECURITY_DOMAIN,
            KEY_ID,
        ),
    );

    let wrong_domain = root.path().join("negative-wrong-domain");
    assert_rejected_without_parent_mutation(
        &backup_path,
        &wrong_domain,
        config_with_identity(
            &wrong_domain,
            Some(fixture.snapshot.clone()),
            DATABASE_ID,
            [123; 16],
            KEY_ID,
        ),
    );

    let wrong_key = root.path().join("negative-wrong-key");
    assert_rejected_without_parent_mutation(
        &backup_path,
        &wrong_key,
        config_with_identity(
            &wrong_key,
            Some(fixture.snapshot.clone()),
            DATABASE_ID,
            SECURITY_DOMAIN,
            "kms://backup-convergence-wrong-key",
        ),
    );

    let existing = root.path().join("negative-existing-target");
    fs::create_dir(&existing).unwrap();
    fs::write(existing.join("sentinel"), b"must-survive-restore-rejection").unwrap();
    let before = tree_inventory(root.path());
    assert!(
        EncryptedDatabase::restore(&backup_path, fixture.config(&existing), runtime()).is_err()
    );
    assert_eq!(tree_inventory(root.path()), before);
    assert_eq!(
        fs::read(existing.join("sentinel")).unwrap(),
        b"must-survive-restore-rejection"
    );
    assert!(!restore_staging(&existing).exists());
}
