use crate::engine::test_tempdir as tempfile;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
};

use cognivium_common::{Digest, SharedMemoryBudget, StableError};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, CapabilitySet, ConsistencyCapability, FormatVersion,
    IndexDescriptor, IndexVerificationReport, IndexWatermark, QueryCapability, descriptor_digest,
};
use cognivium_index_artifact_local::{
    ArtifactLoadMemory, EncryptedLocalArtifactStore, LocalArtifactStore,
    PreparedEncryptedArtifactPublication,
};
use cognivium_index_catalog::{
    Activation, GenerationArtifact, GenerationArtifactEncryption, GenerationRecord,
    IndexGenerationArtifactRebinding, LifecycleState, Reclamation,
};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId};

use crate::model::{AuditEvent, DurableRecord, IntegrationOperation, IntegrationRecord};

use super::*;

pub(super) const BRIDGE_OLD_KEY_ID: &str = "engine-index-bridge-old";
pub(super) const BRIDGE_NEW_KEY_ID: &str = "engine-index-bridge-new";

#[derive(Default)]
pub(super) struct BridgeProvider {
    next: AtomicU8,
    generate_hook: std::sync::Mutex<Option<Arc<BridgeKeyHook>>>,
    decrypt_hook: std::sync::Mutex<Option<Arc<BridgeKeyHook>>>,
}

pub(super) type BridgeKeyHook =
    dyn Fn(&[u8; KMS_CONTEXT_BYTES]) -> std::result::Result<(), KeyProviderError> + Send + Sync;
impl BridgeProvider {
    pub(super) fn set_generate_hook(&self, hook: Arc<BridgeKeyHook>) {
        *self.generate_hook.lock().unwrap() = Some(hook);
    }

    pub(super) fn set_decrypt_hook(&self, hook: Arc<BridgeKeyHook>) {
        *self.decrypt_hook.lock().unwrap() = Some(hook);
    }
}

impl KeyProvider for BridgeProvider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        let marker = bridge_key_marker(expected_key_id)?;
        let hook = self.generate_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context)?;
        }
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        let value = marker ^ ordinal;
        GeneratedDataKey::new(
            expected_key_id.to_owned(),
            vec![value],
            Zeroizing::new([value; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        bridge_key_marker(expected_key_id)?;
        let hook = self.decrypt_hook.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(context)?;
        }
        let [value] = wrapped_key else {
            return Err(KeyProviderError::AccessDenied);
        };
        Ok(Zeroizing::new([*value; 32]))
    }
}

fn bridge_key_marker(key_id: &str) -> std::result::Result<u8, KeyProviderError> {
    match key_id {
        BRIDGE_OLD_KEY_ID => Ok(0xa5),
        BRIDGE_NEW_KEY_ID => Ok(0x5a),
        _ => Err(KeyProviderError::AccessDenied),
    }
}

pub(super) fn bridge_resources(
    governor: DeviceIoGovernor,
    provider: Arc<dyn KeyProvider>,
    active_key_id: &str,
    historical_key_ids: &[&str],
) -> EncryptedBootstrapResources {
    let mut resources = resources(governor, provider, DATABASE_ID);
    resources.root.active_key_id = active_key_id.to_owned();
    resources.root.historical_key_ids = historical_key_ids
        .iter()
        .map(|key_id| (*key_id).to_owned())
        .collect();
    resources
}

#[test]
fn encrypted_index_artifact_errors_preserve_startup_taxonomy() {
    assert!(matches!(
        encrypted_index_artifact_error(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "wrong namespace",
        )),
        Error::IncompatibleFormat(message) if message == "wrong namespace"
    ));
    assert!(matches!(
        encrypted_index_artifact_error(StableError {
            code: "ARTIFACT_MEMORY".into(),
            message: "memory unavailable".into(),
            retryable: true,
        }),
        Error::Backpressure { code, message }
            if code == "ARTIFACT_MEMORY" && message == "memory unavailable"
    ));
    assert!(matches!(
        encrypted_index_artifact_error(StableError::new(
            "ARTIFACT_CORRUPT",
            "digest differs",
        )),
        Error::Corruption { offset: 0, reason }
            if reason == "encrypted index artifact ARTIFACT_CORRUPT: digest differs"
    ));
}

#[test]
fn replayed_catalog_reclaims_only_the_authenticated_encrypted_generation() {
    let directory = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let resources = resources(governor, provider, DATABASE_ID);
    let load_memory = resources.artifact_load_memory.clone();
    let bootstrap = EncryptedBootstrap::open_empty(directory.path(), resources).unwrap();

    let mut retired = publish_encrypted_index_generation(&bootstrap.artifact_store, 7);
    let mut active = publish_encrypted_index_generation(&bootstrap.artifact_store, 8);
    retired.watermark.delta_seq = CommitSeq(10);
    active.watermark.delta_seq = CommitSeq(10);
    let retired_key = ArtifactKey {
        index_id: retired.descriptor.id.clone(),
        generation: retired.descriptor.generation,
    };
    let active_key = ArtifactKey {
        index_id: active.descriptor.id.clone(),
        generation: active.descriptor.generation,
    };
    let active_outer = active
        .artifact
        .as_ref()
        .unwrap()
        .encrypted_manifest_digest()
        .unwrap()
        .clone();
    let mut state = State::default();
    state.catalog.index_catalog.publish_ready(retired).unwrap();
    state
        .catalog
        .index_catalog
        .activate(
            &retired_key.index_id,
            retired_key.generation,
            None,
            CommitSeq(1),
        )
        .unwrap();
    state.catalog.index_catalog.publish_ready(active).unwrap();
    state
        .catalog
        .index_catalog
        .activate(
            &active_key.index_id,
            active_key.generation,
            Some(retired_key.generation),
            CommitSeq(2),
        )
        .unwrap();
    state
        .catalog
        .index_catalog
        .reclaim(
            &retired_key.index_id,
            &[retired_key.generation],
            CommitSeq(3),
        )
        .unwrap();
    state.commit_seq = 3;

    let report =
        reconcile_reclaimed_encrypted_index_artifacts(&state, &bootstrap.artifact_store).unwrap();
    assert_eq!((report.examined, report.quarantined), (1, 1));
    assert!(report.quarantined_bytes > 0);
    let artifact_root = directory.path().join("index-artifacts");
    let physical_name = |key: &ArtifactKey| {
        format!(
            "i-{}-g-{:020}",
            Digest::blake3(key.index_id.as_str().as_bytes()).value,
            key.generation.0
        )
    };
    assert!(
        !artifact_root
            .join("generations")
            .join(physical_name(&retired_key))
            .exists()
    );
    assert!(
        artifact_root
            .join("generations")
            .join(physical_name(&active_key))
            .is_dir()
    );
    bootstrap
        .artifact_store
        .open_range(&active_key, &active_outer)
        .unwrap();
    assert_eq!(
        std::fs::read_dir(artifact_root.join("quarantine"))
            .unwrap()
            .count(),
        1
    );
    drop(bootstrap);
    assert_eq!(load_memory.snapshot().memory.used, 0);
}

#[test]
fn encrypted_restart_replays_terminal_catalog_before_reclaiming_physical_generation() {
    let directory = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let initial_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let initial_load_memory = initial_resources.artifact_load_memory.clone();
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let retired = publish_encrypted_index_generation(&bootstrap.artifact_store, 17);
    let active = publish_encrypted_index_generation(&bootstrap.artifact_store, 18);
    let index_id = retired.descriptor.id.clone();
    let retired_generation = retired.descriptor.generation;
    let active_generation = active.descriptor.generation;
    let active_outer = active
        .artifact
        .as_ref()
        .unwrap()
        .encrypted_manifest_digest()
        .unwrap()
        .clone();
    let operations = [
        IntegrationOperation::PublishIndexGeneration {
            generation: retired,
        },
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: index_id.clone(),
                previous: None,
                current: retired_generation,
                commit_seq: CommitSeq(2),
            },
        },
        IntegrationOperation::PublishIndexGeneration { generation: active },
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: index_id.clone(),
                previous: Some(retired_generation),
                current: active_generation,
                commit_seq: CommitSeq(4),
            },
        },
        IntegrationOperation::ReclaimIndexGenerations {
            reclamation: Reclamation {
                index_id: index_id.clone(),
                generations: vec![retired_generation],
                commit_seq: CommitSeq(5),
            },
        },
    ];
    for (offset, operation) in operations.into_iter().enumerate() {
        let seq = u64::try_from(offset).unwrap() + 1;
        let record = index_operation_record(seq, operation);
        assert_eq!(
            bootstrap
                .wal
                .append(&serde_json::to_vec(&record).unwrap())
                .unwrap(),
            seq
        );
    }
    drop(bootstrap);
    assert_eq!(initial_load_memory.snapshot().memory.used, 0);

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let reopened_resources = resources(governor, provider, DATABASE_ID);
    let reopened_load_memory = reopened_resources.artifact_load_memory.clone();
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        reopened_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    let physical_name = |generation: Generation| {
        format!(
            "i-{}-g-{:020}",
            Digest::blake3(index_id.as_str().as_bytes()).value,
            generation.0
        )
    };
    assert!(
        !artifact_root
            .join("generations")
            .join(physical_name(retired_generation))
            .exists()
    );
    assert!(
        artifact_root
            .join("generations")
            .join(physical_name(active_generation))
            .is_dir()
    );
    replayed
        .artifact_store
        .open_range(
            &ArtifactKey {
                index_id,
                generation: active_generation,
            },
            &active_outer,
        )
        .unwrap();
    assert_eq!(
        std::fs::read_dir(artifact_root.join("quarantine"))
            .unwrap()
            .count(),
        1
    );
    drop(replayed);
    assert_eq!(reopened_load_memory.snapshot().memory.used, 0);
}

#[test]
fn v2_catalog_binding_drives_restart_backup_audit_restore_and_reclaimed_recovery() {
    let directory = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(BridgeProvider::default());
    let mut initial = EncryptedBootstrap::open_empty(
        directory.path(),
        bridge_resources(governor.clone(), provider.clone(), BRIDGE_OLD_KEY_ID, &[]),
    )
    .unwrap();
    let generation = publish_encrypted_index_generation(&initial.artifact_store, 7);
    let publication = index_publication_record(1, generation.clone());
    assert_eq!(
        initial
            .wal
            .append(&serde_json::to_vec(&publication).unwrap())
            .unwrap(),
        1
    );
    drop(initial);

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let rotated_resources = || {
        bridge_resources(
            governor.clone(),
            provider.clone(),
            BRIDGE_NEW_KEY_ID,
            &[BRIDGE_OLD_KEY_ID],
        )
    };
    let mut rotated = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        rotated_resources(),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let replacement = publish_v2_revision_and_append_rebinding(&mut rotated, &generation, 2);
    let index_digest = Digest::blake3(generation.descriptor.id.as_str().as_bytes());
    let legacy_path = directory
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            index_digest.value, generation.descriptor.generation.0
        ));
    let revision_path = directory
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}-r-{}",
            index_digest.value,
            generation.descriptor.generation.0,
            replacement.encrypted_manifest_digest.value
        ));
    assert!(legacy_path.is_dir());
    assert!(revision_path.is_dir());
    drop(rotated);

    let mut rebound = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        rotated_resources(),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(rebound.state.commit_seq, 2);
    let rebound_generation = rebound
        .state
        .catalog
        .index_catalog
        .get(&generation.descriptor.id, generation.descriptor.generation)
        .unwrap()
        .unwrap();
    assert_eq!(
        rebound_generation
            .artifact
            .as_ref()
            .unwrap()
            .encryption
            .as_deref(),
        Some(&replacement)
    );
    assert!(!legacy_path.exists());
    assert!(revision_path.is_dir());

    let backup_parent = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let backup_path = backup_parent.path().join("v2-backup");
    let backup_manifest = rebound
        .publish_private_backup(
            &config,
            &replay_resources(&config, &catalog_memory, &replay_memory),
            &backup_path,
            governor.clone(),
            None,
        )
        .unwrap();
    assert_eq!(backup_manifest.commit_seq, 2);
    assert!(backup_manifest.files.keys().any(|name| {
        name.contains(&format!(
            "-r-{}",
            replacement.encrypted_manifest_digest.value
        ))
    }));
    drop(rebound);

    let inspected = EncryptedBootstrap::inspect_key_dependencies(
        &config,
        &rotated_resources(),
        &replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(inspected.snapshot_seq, 2);
    assert_eq!(inspected.index_historical_generations, 0);
    assert_eq!(inspected.index_historical_files, 0);

    let backup_config = DatabaseConfig::new(&backup_path);
    let backup_resources = rotated_resources();
    let backup_replay = replay_resources(&backup_config, &catalog_memory, &replay_memory);
    assert_eq!(
        EncryptedBootstrap::verify_published_backup_target(
            &backup_config,
            &backup_resources,
            &backup_replay,
        )
        .unwrap(),
        backup_manifest
    );
    let restore_parent = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let restore_path = restore_parent.path().join("v2-restored");
    let restore_config = DatabaseConfig::new(&restore_path);
    EncryptedBootstrap::restore_published_backup_privately(
        &backup_path,
        &restore_config,
        &backup_resources,
        rotated_resources(),
        backup_replay,
    )
    .unwrap();
    let restored = EncryptedBootstrap::open_nonempty_replayed(
        &restore_config,
        rotated_resources(),
        replay_resources(&restore_config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(
        restored
            .state
            .catalog
            .index_catalog
            .get(&generation.descriptor.id, generation.descriptor.generation)
            .unwrap()
            .unwrap()
            .artifact
            .unwrap()
            .encryption
            .unwrap()
            .as_ref(),
        &replacement
    );
    drop(restored);

    let retiring = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        rotated_resources(),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let successor = publish_encrypted_index_generation(&retiring.artifact_store, 8);
    let successor_path = directory
        .path()
        .join("index-artifacts/generations")
        .join(format!(
            "i-{}-g-{:020}",
            index_digest.value, successor.descriptor.generation.0
        ));
    let operations = [
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: generation.descriptor.id.clone(),
                previous: None,
                current: generation.descriptor.generation,
                commit_seq: CommitSeq(3),
            },
        },
        IntegrationOperation::PublishIndexGeneration {
            generation: successor.clone(),
        },
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: generation.descriptor.id.clone(),
                previous: Some(generation.descriptor.generation),
                current: successor.descriptor.generation,
                commit_seq: CommitSeq(5),
            },
        },
        IntegrationOperation::ReclaimIndexGenerations {
            reclamation: Reclamation {
                index_id: generation.descriptor.id.clone(),
                generations: vec![generation.descriptor.generation],
                commit_seq: CommitSeq(6),
            },
        },
    ];
    for (seq, operation) in (3_u64..=6).zip(operations) {
        let durable = index_operation_record(seq, operation);
        assert_eq!(
            retiring
                .wal
                .access()
                .unwrap()
                .append(&serde_json::to_vec(&durable).unwrap())
                .unwrap(),
            seq
        );
    }
    drop(retiring);

    let reclaimed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        rotated_resources(),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(reclaimed.state.commit_seq, 6);
    assert!(!revision_path.exists());
    assert!(successor_path.is_dir());
    assert_eq!(
        reclaimed
            .state
            .catalog
            .index_catalog
            .get(&generation.descriptor.id, generation.descriptor.generation)
            .unwrap()
            .unwrap()
            .state,
        LifecycleState::Reclaimed
    );
}

pub(super) fn publish_encrypted_index_generation(
    store: &EncryptedLocalArtifactStore,
    generation: u64,
) -> GenerationRecord {
    let (prepared, record) = prepare_encrypted_index_generation(store, generation);
    prepared.begin_catalog_commit();
    record
}

pub(super) fn prepare_encrypted_index_generation(
    store: &EncryptedLocalArtifactStore,
    generation: u64,
) -> (PreparedEncryptedArtifactPublication<'_>, GenerationRecord) {
    let provider_config = b"{}".to_vec();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-fulltext").unwrap(),
        provider: ProviderId::parse("builtin.bm25.paged").unwrap(),
        domain: Domain::Claim,
        capabilities: CapabilitySet {
            queries: BTreeSet::from([QueryCapability::FullText, QueryCapability::Phrase]),
            consistency: ConsistencyCapability::DeltaAware,
            supports_pre_filter: true,
            supports_delete: true,
        },
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(generation),
        config_digest: Digest::blake3(&provider_config),
    };
    let watermark = IndexWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(0),
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    let prepared = store
        .publish_buffered_for_catalog(
            ArtifactManifestSeed {
                format: descriptor.format,
                key: ArtifactKey {
                    index_id: descriptor.id.clone(),
                    generation: descriptor.generation,
                },
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            BTreeMap::from([
                (
                    "directory.bin".into(),
                    b"encrypted index directory".to_vec(),
                ),
                ("data.bin".into(), b"encrypted index data".to_vec()),
            ]),
        )
        .unwrap();
    let receipt = prepared.receipt();
    let record = GenerationRecord {
        descriptor,
        provider_config,
        state: LifecycleState::Ready,
        target_seq: CommitSeq(0),
        watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: receipt.logical_manifest_digest().clone(),
            encryption: Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: receipt.encrypted_manifest_digest().clone(),
            })),
            watermark,
            total_bytes: receipt.logical_body().total_bytes,
            verification: IndexVerificationReport {
                checked_files: 2,
                checked_entries: 2,
                ..IndexVerificationReport::default()
            },
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    (prepared, record)
}

fn index_publication_record(seq: u64, generation: GenerationRecord) -> DurableRecord {
    index_operation_record(
        seq,
        IntegrationOperation::PublishIndexGeneration { generation },
    )
}

fn index_operation_record(seq: u64, operation: IntegrationOperation) -> DurableRecord {
    let timestamp = i64::try_from(seq).unwrap();
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: "system".into(),
        idempotency_key: format!("encrypted-index-{seq}"),
        request_digest: None,
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: format!("audit:encrypted-index:{seq}"),
            tenant_id: "system".into(),
            action: "index.generation.publish".into(),
            subject: "test".into(),
            object_ids: vec!["claim-fulltext".into()],
            outcome: "ok".into(),
            timestamp,
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    }))
}

fn index_rebinding_record(
    seq: u64,
    generation: &GenerationRecord,
    expected_encryption: GenerationArtifactEncryption,
    replacement_encryption: GenerationArtifactEncryption,
) -> DurableRecord {
    let timestamp = i64::try_from(seq).unwrap();
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 5,
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: "system".into(),
        idempotency_key: format!("encrypted-index-rebind-{seq}"),
        request_digest: Some(Digest::blake3(b"encrypted-index-rebind").value),
        hook_stamp: None,
        operation: IntegrationOperation::RebindIndexGenerationArtifact {
            rebinding: IndexGenerationArtifactRebinding {
                index_id: generation.descriptor.id.clone(),
                generation: generation.descriptor.generation,
                logical_manifest_digest: generation
                    .artifact
                    .as_ref()
                    .unwrap()
                    .manifest_digest
                    .clone(),
                expected_encryption,
                replacement_encryption,
                commit_seq: CommitSeq(seq),
            },
        },
        audit: AuditEvent {
            id: format!("audit:encrypted-index-rebind:{seq}"),
            tenant_id: "system".into(),
            action: "index.artifact.rebind".into(),
            subject: "test".into(),
            object_ids: vec![generation.descriptor.id.as_str().to_owned()],
            outcome: "ok".into(),
            timestamp,
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    }))
}

fn publish_v2_revision_and_append_rebinding(
    replayed: &mut EncryptedReplayedBootstrap,
    generation: &GenerationRecord,
    seq: u64,
) -> GenerationArtifactEncryption {
    let artifact = generation.artifact.as_ref().unwrap();
    let expected = artifact.encryption.as_deref().unwrap().clone();
    let source = encrypted_index_artifact_physical_binding(artifact).unwrap();
    let candidate = replayed
        .artifact_store
        .prepare_reencryption_candidate(
            &ArtifactKey {
                index_id: generation.descriptor.id.clone(),
                generation: generation.descriptor.generation,
            },
            &source,
        )
        .unwrap()
        .unwrap();
    let replacement = GenerationArtifactEncryption {
        format_version: candidate.receipt().replacement_binding().format_version(),
        encrypted_manifest_digest: candidate
            .receipt()
            .replacement_binding()
            .encrypted_manifest_digest()
            .clone(),
    };
    let prepared = candidate.publish().unwrap();
    let durable = index_rebinding_record(seq, generation, expected, replacement.clone());
    prepared.begin_catalog_commit();
    assert_eq!(
        replayed
            .wal
            .access()
            .unwrap()
            .append(&serde_json::to_vec(&durable).unwrap())
            .unwrap(),
        seq
    );
    replacement
}

#[test]
fn encrypted_index_catalog_binding_authenticates_before_private_handoff_and_backup() {
    let directory = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let initial_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let initial_load_memory = initial_resources.artifact_load_memory.clone();
    let initial_frame_memory = initial_resources.artifact_encryption_memory.clone();
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let artifact_root = directory.path().join("index-artifacts");
    assert!(artifact_root.join("FORMAT").is_file());
    assert_eq!(
        LocalArtifactStore::open_existing_read_only_with_resources(
            &artifact_root,
            governor.clone(),
            ArtifactLoadMemory::isolated(1024 * 1024),
        )
        .unwrap_err()
        .code,
        "INCOMPATIBLE_FORMAT"
    );

    let generation = publish_encrypted_index_generation(&bootstrap.artifact_store, 2);

    let mut plaintext = generation.clone();
    plaintext.artifact.as_mut().unwrap().encryption = None;
    let plaintext_state = State::default();
    plaintext_state
        .catalog
        .index_catalog
        .publish_ready(plaintext)
        .unwrap();
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    assert!(matches!(
        require_encrypted_index_artifact_bindings(&plaintext_state),
        Err(Error::IncompatibleFormat(_))
    ));
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut wrong_outer = generation.clone();
    wrong_outer
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap()
        .encrypted_manifest_digest = Digest::blake3(b"wrong encrypted parent manifest");
    let wrong_outer_state = State::default();
    wrong_outer_state
        .catalog
        .index_catalog
        .publish_ready(wrong_outer)
        .unwrap();
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    assert!(matches!(
        authenticate_encrypted_index_artifacts(&wrong_outer_state, &bootstrap.artifact_store,),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut wrong_logical = generation.clone();
    wrong_logical.artifact.as_mut().unwrap().manifest_digest =
        Digest::blake3(b"wrong logical manifest");
    let wrong_logical_state = State::default();
    wrong_logical_state
        .catalog
        .index_catalog
        .publish_ready(wrong_logical)
        .unwrap();
    assert!(matches!(
        authenticate_encrypted_index_artifacts(&wrong_logical_state, &bootstrap.artifact_store,),
        Err(Error::Corruption { .. })
    ));

    let valid_state = State::default();
    valid_state
        .catalog
        .index_catalog
        .publish_ready(generation.clone())
        .unwrap();
    authenticate_encrypted_index_artifacts(&valid_state, &bootstrap.artifact_store).unwrap();

    let durable = index_publication_record(1, generation.clone());
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&durable).unwrap())
            .unwrap(),
        1
    );
    let orphan = publish_encrypted_index_generation(&bootstrap.artifact_store, 3);
    let orphan_name = format!(
        "i-{}-g-{:020}",
        Digest::blake3(orphan.descriptor.id.as_str().as_bytes()).value,
        orphan.descriptor.generation.0
    );
    let orphan_path = artifact_root.join("generations").join(orphan_name);
    assert!(orphan_path.is_dir());
    drop(bootstrap);
    assert_eq!(initial_load_memory.snapshot().memory.used, 0);
    assert_eq!(initial_frame_memory.usage().used, 0);

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let reopened_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let reopened_load_memory = reopened_resources.artifact_load_memory.clone();
    let reopened_frame_memory = reopened_resources.artifact_encryption_memory.clone();
    let mut replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        reopened_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert!(!orphan_path.exists());
    assert_eq!(
        std::fs::read_dir(artifact_root.join("quarantine"))
            .unwrap()
            .count(),
        1
    );
    let recovered = replayed
        .state
        .catalog
        .index_catalog
        .get(&generation.descriptor.id, generation.descriptor.generation)
        .unwrap()
        .unwrap();
    assert_eq!(
        recovered
            .artifact
            .as_ref()
            .unwrap()
            .encrypted_manifest_digest(),
        generation
            .artifact
            .as_ref()
            .unwrap()
            .encrypted_manifest_digest()
    );

    let output_parent = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let output = output_parent.path().join("encrypted-index-backup");
    let manifest = replayed
        .publish_private_backup(
            &config,
            &replay_resources(&config, &catalog_memory, &replay_memory),
            &output,
            governor.clone(),
            None,
        )
        .unwrap();
    assert_eq!(manifest.commit_seq, 1);
    assert!(manifest.files.contains_key("index-artifacts/FORMAT"));
    assert!(
        manifest
            .files
            .keys()
            .any(|name| name.starts_with("index-artifacts/generations/")
                && name.ends_with("/MANIFEST.json"))
    );
    assert!(manifest.files.keys().any(
        |name| name.starts_with("index-artifacts/generations/") && name.ends_with("/data.bin")
    ));
    drop(replayed);
    assert_eq!(reopened_load_memory.snapshot().memory.used, 0);
    assert_eq!(reopened_frame_memory.usage().used, 0);

    let backup_config = DatabaseConfig::new(&output);
    let backup_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let backup_replay = replay_resources(&backup_config, &catalog_memory, &replay_memory);
    assert_eq!(
        EncryptedBootstrap::verify_published_backup_target(
            &backup_config,
            &backup_resources,
            &backup_replay,
        )
        .unwrap(),
        manifest
    );
    let unknown_generation = output.join("index-artifacts/generations").join(format!(
        "i-{}-g-{:020}",
        Digest::blake3(b"unbound-backup-index").value,
        77
    ));
    std::fs::create_dir(&unknown_generation).unwrap();
    assert!(matches!(
        EncryptedBootstrap::verify_published_backup_target(
            &backup_config,
            &backup_resources,
            &backup_replay,
        ),
        Err(Error::Corruption { .. })
    ));
    std::fs::remove_dir(&unknown_generation).unwrap();
    let forbidden_runtime = output.join("index-artifacts/staging");
    std::fs::create_dir(&forbidden_runtime).unwrap();
    assert!(matches!(
        EncryptedBootstrap::verify_published_backup_target(
            &backup_config,
            &backup_resources,
            &backup_replay,
        ),
        Err(Error::Corruption { .. })
    ));
    std::fs::remove_dir(&forbidden_runtime).unwrap();

    let restore_parent = super::captured_storage_prefix::Input::from(tempfile::tempdir().unwrap());
    let restored_path = restore_parent.path().join("restored");
    let restored_config = DatabaseConfig::new(&restored_path);
    assert_eq!(
        EncryptedBootstrap::restore_published_backup_privately(
            &output,
            &restored_config,
            &backup_resources,
            resources(governor.clone(), provider.clone(), DATABASE_ID),
            backup_replay,
        )
        .unwrap(),
        manifest
    );
    let restored = EncryptedBootstrap::open_nonempty_replayed(
        &restored_config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&restored_config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let restored_generation = restored
        .state
        .catalog
        .index_catalog
        .get(&generation.descriptor.id, generation.descriptor.generation)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_vec(&restored_generation).unwrap(),
        serde_json::to_vec(&recovered).unwrap()
    );
    assert!(restored_path.join("index-artifacts/FORMAT").is_file());
}
