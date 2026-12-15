use crate::engine::test_tempdir as tempfile;
use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, FullTextMode, IndexDeltaSource, IndexDescriptor, IndexQuery,
    IndexRegistry, MutableIndex, descriptor_digest,
};
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_catalog::{
    Activation, GenerationArtifact, GenerationArtifactEncryption, GenerationRecord, LifecycleState,
};
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, TenantId};

use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use crate::engine::indexes::artifact_open::{
    PersistentOpenFailure, open_encrypted_persistent_generation,
};
use crate::engine::indexes::external_source::EngineExternalDeltaSource;
use crate::engine::persistence::load_checkpoint_records;
use crate::engine::{Database, IndexReencryptionPhase};
use crate::model::{AuditEvent, DurableRecord, IntegrationOperation, IntegrationRecord};

use super::index_artifacts::{
    BRIDGE_NEW_KEY_ID, BRIDGE_OLD_KEY_ID, BridgeProvider, bridge_resources,
};
use super::*;

#[path = "index_artifact_backup.rs"]
mod artifact_backup;
#[path = "index_artifact_snapshot.rs"]
mod artifact_snapshot;
#[path = "index_build_compatibility.rs"]
mod build_compatibility;
#[path = "index_build_open.rs"]
mod build_open;
#[path = "index_commit_rotation.rs"]
mod commit_rotation;
#[path = "index_kms.rs"]
mod kms;
#[path = "index_publication_commit.rs"]
mod publication_commit;
#[path = "index_rebinding_commit.rs"]
mod rebinding_commit;
#[path = "index_rebinding_open.rs"]
mod rebinding_open;
#[path = "index_reclamation_commit.rs"]
mod reclamation_commit;
#[path = "index_reclamation_open.rs"]
mod reclamation_open;
#[path = "index_storage_pressure.rs"]
mod storage_pressure;
#[path = "index_transition_open.rs"]
mod transition_open;
#[path = "index_wal_backup_inputs.rs"]
mod wal_backup_inputs;

#[test]
fn encrypted_v2_catalog_generation_opens_and_queries_real_paged_bm25() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut input = crate::engine::tests::input();
    input.subject = "entity:encrypted-v2-open".into();
    input.text = "encrypted v2 physical revision bridgequeryneedle".into();
    let claim = database
        .ingest("tenant-live", "encrypted-v2-open", input)
        .unwrap()
        .claim_ids[0]
        .clone();

    let encrypted_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(BridgeProvider::default());
    let bootstrap = EncryptedBootstrap::open_empty(
        encrypted_root.path(),
        bridge_resources(governor.clone(), provider.clone(), BRIDGE_OLD_KEY_ID, &[]),
    )
    .unwrap();
    let mut generation = publish_encrypted_generation(&database, &bootstrap.artifact_store);
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let source =
        encrypted_index_artifact_physical_binding(generation.artifact.as_ref().unwrap()).unwrap();
    drop(bootstrap);

    let rotated_resources =
        bridge_resources(governor, provider, BRIDGE_NEW_KEY_ID, &[BRIDGE_OLD_KEY_ID]);
    let rotated_store = rotated_resources
        .open_artifact_store(encrypted_root.path())
        .unwrap();
    let candidate = rotated_store
        .prepare_reencryption_candidate(&key, &source)
        .unwrap()
        .unwrap();
    let replacement_binding = candidate.receipt().replacement_binding().clone();
    let replacement = GenerationArtifactEncryption {
        format_version: replacement_binding.format_version(),
        encrypted_manifest_digest: replacement_binding.encrypted_manifest_digest().clone(),
    };
    let prepared = candidate.publish().unwrap();
    prepared.begin_catalog_commit();
    let mut selected = rotated_store.prepare_catalog_snapshot(1).unwrap();
    selected.bind_encrypted(&key, &replacement_binding).unwrap();
    let reconcile = selected.reconcile().unwrap();
    assert_eq!(reconcile.quarantined, 1);
    generation.artifact.as_mut().unwrap().encryption = Some(Box::new(replacement));

    let state = state_with_generation(&database, generation);
    state
        .catalog
        .index_catalog
        .activate(
            &key.index_id,
            key.generation,
            None,
            CommitSeq(state.commit_seq),
        )
        .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let index = open_live(
        &state,
        &database.index_registry,
        &rotated_store,
        &index_memory,
        &key,
    )
    .unwrap();
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-live").unwrap(),
                terms: vec!["bridgequeryneedle".into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(state.commit_seq),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .any(|candidate| candidate.as_str() == claim)
    );
    drop(index);
    assert_eq!(index_memory.snapshot().memory.used, 0);
}

#[test]
fn encrypted_catalog_generation_reopens_queries_and_catches_up_suffix() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    database
        .ingest(
            "tenant-live",
            "encrypted-live-base",
            crate::engine::tests::input(),
        )
        .unwrap();

    let encrypted_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let encrypted_resources = resources(governor, provider.clone(), DATABASE_ID);
    let load_memory = encrypted_resources.artifact_load_memory.clone();
    let frame_memory = encrypted_resources.artifact_encryption_memory.clone();
    let bootstrap =
        EncryptedBootstrap::open_empty(encrypted_root.path(), encrypted_resources).unwrap();
    let encrypted_generation = publish_encrypted_generation(&database, &bootstrap.artifact_store);
    let key = ArtifactKey {
        index_id: encrypted_generation.descriptor.id.clone(),
        generation: encrypted_generation.descriptor.generation,
    };
    let outer = encrypted_generation
        .artifact
        .as_ref()
        .unwrap()
        .encrypted_manifest_digest()
        .unwrap()
        .clone();

    let mut suffix = crate::engine::tests::input();
    suffix.subject = "entity:encrypted-live-suffix".into();
    suffix.text = "encrypted live suffixneedle".into();
    let suffix_claim = database
        .ingest("tenant-live", "encrypted-live-suffix", suffix)
        .unwrap()
        .claim_ids[0]
        .clone();
    let state = state_with_generation(&database, encrypted_generation.clone());
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let index = open_live(
        &state,
        &database.index_registry,
        &bootstrap.artifact_store,
        &index_memory,
        &key,
    )
    .unwrap();
    assert_eq!(index.watermark().delta_seq, CommitSeq(state.commit_seq));
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-live").unwrap(),
                terms: vec!["suffixneedle".into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(state.commit_seq),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .any(|candidate| candidate.as_str() == suffix_claim)
    );
    assert!(index_memory.snapshot().memory.used > 0);
    drop(index);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(frame_memory.usage().used, 0);

    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    let mut missing_binding = encrypted_generation.clone();
    missing_binding.artifact.as_mut().unwrap().encryption = None;
    let missing_state = state_with_generation(&database, missing_binding);
    let error = open_live(
        &missing_state,
        &database.index_registry,
        &bootstrap.artifact_store,
        &index_memory,
        &key,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Corruption { .. }));
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut eager = encrypted_generation.clone();
    let eager_provider = database
        .index_registry
        .provider(&ProviderId::parse("builtin.bm25").unwrap())
        .unwrap();
    eager.descriptor.provider = eager_provider.provider_id();
    eager.descriptor.format = eager_provider.preferred_format();
    eager.descriptor.capabilities = eager_provider.capabilities();
    eager.provider_config = b"{}".to_vec();
    eager.descriptor.config_digest = eager_provider.validate(&eager.provider_config).unwrap();
    let eager_state = state_with_generation(&database, eager);
    let error = open_live(
        &eager_state,
        &database.index_registry,
        &bootstrap.artifact_store,
        &index_memory,
        &key,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Corruption { .. }));
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut wrong_outer = encrypted_generation.clone();
    wrong_outer
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap()
        .encrypted_manifest_digest = Digest::blake3(b"wrong encrypted manifest");
    let wrong_outer_state = state_with_generation(&database, wrong_outer);
    assert!(
        open_live(
            &wrong_outer_state,
            &database.index_registry,
            &bootstrap.artifact_store,
            &index_memory,
            &key,
        )
        .is_err()
    );
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), decrypts);

    let mut wrong_logical = encrypted_generation.clone();
    wrong_logical.artifact.as_mut().unwrap().manifest_digest =
        Digest::blake3(b"wrong logical manifest");
    let wrong_logical_state = state_with_generation(&database, wrong_logical);
    assert!(
        open_live(
            &wrong_logical_state,
            &database.index_registry,
            &bootstrap.artifact_store,
            &index_memory,
            &key,
        )
        .is_err()
    );

    let constrained = IndexMemoryRuntime::isolated(1);
    let error = open_live(
        &state,
        &database.index_registry,
        &bootstrap.artifact_store,
        &constrained,
        &key,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }));
    assert_eq!(constrained.snapshot().memory.used, 0);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(frame_memory.usage().used, 0);
    bootstrap.artifact_store.open_range(&key, &outer).unwrap();
    assert_eq!(generation_count(encrypted_root.path()), 1);
    assert_eq!(quarantine_count(encrypted_root.path()), 0);
}

#[test]
fn encrypted_catalog_generation_rejects_provider_semantics_without_moving_binding() {
    let encrypted_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let encrypted_resources = resources(governor, provider.clone(), DATABASE_ID);
    let load_memory = encrypted_resources.artifact_load_memory.clone();
    let frame_memory = encrypted_resources.artifact_encryption_memory.clone();
    let bootstrap =
        EncryptedBootstrap::open_empty(encrypted_root.path(), encrypted_resources).unwrap();
    let registry_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let registry_owner = Database::open(DatabaseConfig::new(registry_root.path())).unwrap();
    let generation = publish_semantically_invalid_generation(
        &bootstrap.artifact_store,
        &registry_owner.index_registry,
        "claim-fulltext",
        Domain::Claim,
        Generation(2),
        cognivium_index_api::IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(0),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    );
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let outer = generation
        .artifact
        .as_ref()
        .unwrap()
        .encrypted_manifest_digest()
        .unwrap()
        .clone();
    let state = State::default();
    state
        .catalog
        .index_catalog
        .publish_ready(generation.clone())
        .unwrap();

    let registered = registry_owner
        .index_registry
        .provider(&generation.descriptor.provider)
        .unwrap();
    assert_eq!(
        registered.validate(&generation.provider_config).unwrap(),
        generation.descriptor.config_digest
    );
    assert_eq!(
        registered
            .capabilities_for_format(generation.descriptor.format)
            .unwrap(),
        generation.descriptor.capabilities
    );
    let memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let decrypts = provider.decrypts.load(Ordering::SeqCst);
    let error = open_live(
        &state,
        &registry_owner.index_registry,
        &bootstrap.artifact_store,
        &memory,
        &key,
    )
    .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)));
    assert!(provider.decrypts.load(Ordering::SeqCst) > decrypts);
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(frame_memory.usage().used, 0);
    bootstrap.artifact_store.open_range(&key, &outer).unwrap();
    assert_eq!(generation_count(encrypted_root.path()), 1);
    assert_eq!(quarantine_count(encrypted_root.path()), 0);
}

#[test]
fn encrypted_replay_hands_off_complete_active_set_and_queries_caught_up_suffix() {
    let fixture = active_index_fixture(false);
    let constrained_metadata = SharedMemoryBudget::new(1);
    let decrypts = fixture.provider.decrypts.load(Ordering::SeqCst);
    let error = fixture
        .open_active_with_metadata(&constrained_metadata)
        .err()
        .expect("metadata admission must fail");
    assert!(matches!(error, Error::Backpressure { .. }));
    assert_eq!(fixture.provider.decrypts.load(Ordering::SeqCst), decrypts);
    assert_eq!(constrained_metadata.usage().used, 0);
    assert_eq!(fixture.index_memory.snapshot().memory.used, 0);

    let active = fixture.open_active().unwrap();
    let id = IndexId::parse("claim-fulltext").unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active.generation(&id), Some(Generation(2)));
    assert!(
        active
            .registry()
            .provider(&ProviderId::parse("builtin.bm25.paged").unwrap())
            .is_ok()
    );
    let index = active.get(&id).unwrap();
    assert_eq!(index.watermark().delta_seq, CommitSeq(fixture.state_head));
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-live-set").unwrap(),
                terms: vec!["activehandoffneedle".into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(fixture.state_head),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .any(|candidate| candidate.as_str() == fixture.suffix_claim)
    );
    assert!(fixture.index_memory.snapshot().memory.used > 0);
    assert!(fixture.metadata_memory.usage().used > 0);
    drop(active);
    assert_eq!(fixture.index_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.metadata_memory.usage().used, 0);
    assert_eq!(fixture.load_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.frame_memory.usage().used, 0);
    assert_eq!(generation_count(fixture.directory.path()), 1);
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
}

#[test]
fn encrypted_replay_discards_whole_active_set_when_later_provider_open_fails() {
    let fixture = active_index_fixture(true);
    let decrypts = fixture.provider.decrypts.load(Ordering::SeqCst);
    let error = fixture.open_active().err().expect("active set must fail");
    assert!(matches!(error, Error::Conflict(_)));
    assert!(fixture.provider.decrypts.load(Ordering::SeqCst) > decrypts);
    assert_eq!(fixture.index_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.metadata_memory.usage().used, 0);
    assert_eq!(fixture.load_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.frame_memory.usage().used, 0);
    assert_eq!(generation_count(fixture.directory.path()), 2);
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
}

#[test]
fn encrypted_replay_rejects_unknown_active_authority_before_artifact_io() {
    let fixture = active_index_fixture(false);
    let active = fixture.open_active().unwrap();
    let provider = active
        .registry()
        .provider(&ProviderId::parse("builtin.memory.hybrid").unwrap())
        .unwrap();
    let provider_config = b"{}".to_vec();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("unknown-active-index").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: provider.preferred_format(),
        generation: Generation(2),
        config_digest: provider.validate(&provider_config).unwrap(),
    };
    drop(active);
    let watermark = cognivium_index_api::IndexWatermark {
        base_seq: CommitSeq(fixture.state_head),
        delta_seq: CommitSeq(fixture.state_head),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    fixture
        .replayed
        .state
        .catalog
        .index_catalog
        .publish_ready(GenerationRecord {
            descriptor: descriptor.clone(),
            provider_config,
            state: LifecycleState::Ready,
            target_seq: CommitSeq(fixture.state_head),
            watermark,
            artifact: None,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        })
        .unwrap();
    fixture
        .replayed
        .state
        .catalog
        .index_catalog
        .activate(
            &descriptor.id,
            descriptor.generation,
            None,
            CommitSeq(fixture.state_head),
        )
        .unwrap();
    let decrypts = fixture.provider.decrypts.load(Ordering::SeqCst);
    let error = fixture
        .open_active()
        .err()
        .expect("unknown active must fail");
    assert!(matches!(error, Error::IncompatibleFormat(_)));
    assert_eq!(fixture.provider.decrypts.load(Ordering::SeqCst), decrypts);
    assert_eq!(fixture.index_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.metadata_memory.usage().used, 0);
    assert_eq!(fixture.load_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.frame_memory.usage().used, 0);
    assert_eq!(generation_count(fixture.directory.path()), 1);
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
}

#[test]
fn encrypted_online_transition_activates_replays_and_rolls_back_real_generation() {
    let mut fixture = transition_fixture();
    let mut active = fixture.open_active();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    assert_eq!(active.generation(&index_id), Some(Generation(2)));
    fixture
        .replayed
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(5))
        .unwrap();
    let old_lease = active.get(&index_id).unwrap().clone();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let activation = Activation {
        index_id: index_id.clone(),
        previous: Some(Generation(2)),
        current: Generation(3),
        commit_seq: CommitSeq(6),
    };
    let activate_record = transition_record(activation.clone(), false);
    let mut coordinator = EncryptedCommitCoordinator::default();
    let response = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &memory,
            None,
            activate_record.clone(),
        )
        .unwrap();
    assert_eq!(response.commit_seq, 6);
    assert_eq!(active.generation(&index_id), Some(Generation(3)));
    assert_eq!(fixture.replayed.wal.head(), 6);
    assert_eq!(fixture.replayed.storage.head().unwrap(), CommitSeq(6));
    assert_eq!(fixture.replayed.state.commit_seq, 6);
    assert_eq!(
        fixture
            .replayed
            .state
            .catalog
            .index_catalog
            .active(&index_id)
            .unwrap()
            .unwrap()
            .descriptor
            .generation,
        Generation(3)
    );
    assert_query_hit(
        active.get(&index_id).unwrap(),
        6,
        "transitionneedle",
        &fixture.new_claim,
    );
    assert_query_hit(&old_lease, 5, "transitionbase", &fixture.base_claim);

    let decrypts = fixture.provider.decrypts.load(Ordering::SeqCst);
    let replay = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &memory,
            None,
            activate_record,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(fixture.provider.decrypts.load(Ordering::SeqCst), decrypts);
    assert_eq!(fixture.replayed.wal.head(), 6);

    let rollback = Activation {
        index_id: index_id.clone(),
        previous: Some(Generation(3)),
        current: Generation(2),
        commit_seq: CommitSeq(7),
    };
    let response = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &memory,
            None,
            transition_record(rollback, true),
        )
        .unwrap();
    assert_eq!(response.commit_seq, 7);
    assert_eq!(active.generation(&index_id), Some(Generation(2)));
    assert_eq!(fixture.replayed.wal.head(), 7);
    assert_eq!(fixture.replayed.storage.head().unwrap(), CommitSeq(7));
    assert_eq!(fixture.replayed.state.commit_seq, 7);
    assert_query_hit(
        active.get(&index_id).unwrap(),
        7,
        "transitionbase",
        &fixture.base_claim,
    );
    assert_eq!(generation_count(fixture.directory.path()), 2);
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
    assert_eq!(memory.usage().used, 0);
    drop(old_lease);
    drop(active);
    assert_eq!(fixture.index_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.metadata_memory.usage().used, 0);
    assert_eq!(fixture.load_memory.snapshot().memory.used, 0);
    assert_eq!(fixture.frame_memory.usage().used, 0);
}

#[test]
fn encrypted_online_transition_faults_reopen_to_durable_generation() {
    for after_state in [false, true] {
        let mut fixture = transition_fixture();
        let mut active = fixture.open_active();
        fixture
            .replayed
            .storage
            .finish_encrypted_writable_replay_verified(CommitSeq(5))
            .unwrap();
        let index_id = IndexId::parse("claim-fulltext").unwrap();
        let activation = Activation {
            index_id: index_id.clone(),
            previous: Some(Generation(2)),
            current: Generation(3),
            commit_seq: CommitSeq(6),
        };
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let mut coordinator = EncryptedCommitCoordinator::default();
        let error = coordinator
            .commit_transition_with_fault(
                &mut fixture.replayed.wal.access().unwrap(),
                &fixture.replayed.storage,
                &mut fixture.replayed.state,
                &fixture.replayed.artifact_store,
                &fixture.index_memory,
                &mut active,
                &memory,
                None,
                transition_record(activation, false),
                after_state,
            )
            .unwrap_err();
        assert!(matches!(error, Error::RecoveryRequired { .. }));
        assert!(coordinator.is_fenced());
        assert_eq!(active.generation(&index_id), Some(Generation(2)));
        assert_eq!(fixture.replayed.wal.head(), 6);
        assert_eq!(
            fixture.replayed.storage.head().unwrap(),
            CommitSeq(if after_state { 6 } else { 5 })
        );
        assert_eq!(
            fixture.replayed.state.commit_seq,
            if after_state { 6 } else { 5 }
        );
        assert_eq!(memory.usage().used, 0);

        let TransitionFixture {
            replayed,
            directory,
            governor,
            provider,
            load_memory,
            frame_memory,
            index_memory,
            metadata_memory,
            paged_vector: _,
            paged_fulltext: _,
            base_claim: _,
            new_claim,
        } = fixture;
        drop(active);
        drop(replayed);
        assert_eq!(index_memory.snapshot().memory.used, 0);
        assert_eq!(metadata_memory.usage().used, 0);
        assert_eq!(load_memory.snapshot().memory.used, 0);
        assert_eq!(frame_memory.usage().used, 0);

        let config = DatabaseConfig::new(directory.path());
        let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
        let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
        let reopened_resources = resources(governor, provider, DATABASE_ID);
        let reopened = EncryptedBootstrap::open_nonempty_replayed(
            &config,
            reopened_resources,
            replay_resources(&config, &catalog_memory, &replay_memory),
        )
        .unwrap();
        assert_eq!(reopened.wal.head(), 6);
        assert_eq!(reopened.storage.head().unwrap(), CommitSeq(6));
        assert_eq!(reopened.state.commit_seq, 6);
        let reopened_index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
        let reopened_metadata = SharedMemoryBudget::new(64 * 1024);
        let reopened_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
        let reopened_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
        let reopened_active = reopened
            .open_active_indexes(EncryptedIndexRuntimeResources {
                index_memory: &reopened_index_memory,
                metadata_memory: &reopened_metadata,
                paged_vector: &reopened_vector,
                paged_fulltext: &reopened_fulltext,
                learned_sparse: None,
            })
            .unwrap();
        assert_eq!(reopened_active.generation(&index_id), Some(Generation(3)));
        assert_query_hit(
            reopened_active.get(&index_id).unwrap(),
            6,
            "transitionneedle",
            &new_claim,
        );
        assert_eq!(generation_count(directory.path()), 2);
        assert_eq!(quarantine_count(directory.path()), 0);
    }
}

#[test]
fn encrypted_online_transition_rejects_before_wal_and_remains_retryable() {
    let mut fixture = transition_fixture();
    let mut active = fixture.open_active();
    fixture
        .replayed
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(5))
        .unwrap();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let activation = Activation {
        index_id: index_id.clone(),
        previous: Some(Generation(2)),
        current: Generation(3),
        commit_seq: CommitSeq(6),
    };
    let valid = transition_record(activation.clone(), false);
    let mut bad_digest = valid.clone();
    let DurableRecord::Integration(record) = &mut bad_digest else {
        unreachable!()
    };
    record.request_digest = Some("A".repeat(64));
    let mut coordinator = EncryptedCommitCoordinator::default();
    let decrypts = fixture.provider.decrypts.load(Ordering::SeqCst);
    let error = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &SharedMemoryBudget::new(16 * 1024 * 1024),
            None,
            bad_digest,
        )
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput(_)));
    assert_eq!(fixture.provider.decrypts.load(Ordering::SeqCst), decrypts);

    let stale = transition_record(
        Activation {
            previous: None,
            ..activation.clone()
        },
        false,
    );
    let error = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &SharedMemoryBudget::new(16 * 1024 * 1024),
            None,
            stale,
        )
        .unwrap_err();
    assert!(matches!(error, Error::Conflict(_)));
    assert_eq!(fixture.provider.decrypts.load(Ordering::SeqCst), decrypts);

    let active_memory = fixture.index_memory.snapshot().memory.used;
    let constrained = SharedMemoryBudget::new(1);
    let error = coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &constrained,
            None,
            valid.clone(),
        )
        .unwrap_err();
    assert!(matches!(error, Error::Backpressure { .. }));
    assert_eq!(constrained.usage().used, 0);
    assert_eq!(fixture.index_memory.snapshot().memory.used, active_memory);
    assert_eq!(fixture.replayed.wal.head(), 5);
    assert_eq!(fixture.replayed.storage.head().unwrap(), CommitSeq(5));
    assert_eq!(fixture.replayed.state.commit_seq, 5);
    assert_eq!(active.generation(&index_id), Some(Generation(2)));
    assert!(!coordinator.is_fenced());

    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    coordinator
        .commit_transition(
            &mut fixture.replayed.wal.access().unwrap(),
            &fixture.replayed.storage,
            &mut fixture.replayed.state,
            &fixture.replayed.artifact_store,
            &fixture.index_memory,
            &mut active,
            &memory,
            None,
            valid,
        )
        .unwrap();
    assert_eq!(fixture.replayed.wal.head(), 6);
    assert_eq!(active.generation(&index_id), Some(Generation(3)));
    assert_eq!(memory.usage().used, 0);
}

struct TransitionFixture {
    replayed: EncryptedReplayedBootstrap,
    directory: tempfile::TempDir,
    governor: cognivium_resource_governor::DeviceIoGovernor,
    provider: Arc<FakeProvider>,
    load_memory: cognivium_index_artifact_local::ArtifactLoadMemory,
    frame_memory: SharedMemoryBudget,
    index_memory: IndexMemoryRuntime,
    metadata_memory: SharedMemoryBudget,
    paged_vector: PagedVectorResources,
    paged_fulltext: PagedFullTextResources,
    base_claim: String,
    new_claim: String,
}

impl TransitionFixture {
    fn open_active(&self) -> crate::engine::indexes::encrypted_active::EncryptedActiveIndexSet {
        self.replayed
            .open_active_indexes(EncryptedIndexRuntimeResources {
                index_memory: &self.index_memory,
                metadata_memory: &self.metadata_memory,
                paged_vector: &self.paged_vector,
                paged_fulltext: &self.paged_fulltext,
                learned_sparse: None,
            })
            .unwrap()
    }
}

fn transition_fixture() -> TransitionFixture {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut base = crate::engine::tests::input();
    base.subject = "entity:encrypted-transition-base".into();
    base.text = "encrypted transition transitionbase".into();
    let base_claim = database
        .ingest("tenant-live-set", "encrypted-transition-base", base)
        .unwrap()
        .claim_ids[0]
        .clone();

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let initial_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let old_generation =
        publish_encrypted_generation_number(&database, &bootstrap.artifact_store, Generation(2));

    let mut new = crate::engine::tests::input();
    new.subject = "entity:encrypted-transition-new".into();
    new.text = "encrypted transition transitionneedle".into();
    let new_claim = database
        .ingest("tenant-live-set", "encrypted-transition-new", new)
        .unwrap()
        .claim_ids[0]
        .clone();
    let new_generation =
        publish_encrypted_generation_number(&database, &bootstrap.artifact_store, Generation(3));
    let business = load_checkpoint_records(&database.storage, 2).unwrap();
    assert_eq!(business.len(), 2);
    for record in business {
        let seq = record.commit_seq();
        assert_eq!(
            bootstrap
                .wal
                .append(&serde_json::to_vec(&record).unwrap())
                .unwrap(),
            seq
        );
    }
    append_index_operation(
        &mut bootstrap,
        3,
        IntegrationOperation::PublishIndexGeneration {
            generation: old_generation.clone(),
        },
    );
    append_index_operation(
        &mut bootstrap,
        4,
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: old_generation.descriptor.id.clone(),
                previous: None,
                current: old_generation.descriptor.generation,
                commit_seq: CommitSeq(4),
            },
        },
    );
    append_index_operation(
        &mut bootstrap,
        5,
        IntegrationOperation::PublishIndexGeneration {
            generation: new_generation,
        },
    );
    drop(bootstrap);
    drop(database);

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let reopened_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let load_memory = reopened_resources.artifact_load_memory.clone();
    let frame_memory = reopened_resources.artifact_encryption_memory.clone();
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        reopened_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(replayed.state.commit_seq, 5);
    TransitionFixture {
        replayed,
        directory,
        governor,
        provider,
        load_memory,
        frame_memory,
        index_memory: IndexMemoryRuntime::isolated(256 * 1024 * 1024),
        metadata_memory: SharedMemoryBudget::new(64 * 1024),
        paged_vector: PagedVectorResources::isolated(64 * 1024 * 1024),
        paged_fulltext: PagedFullTextResources::isolated(64 * 1024 * 1024),
        base_claim,
        new_claim,
    }
}

fn transition_record(activation: Activation, rollback: bool) -> DurableRecord {
    let seq = activation.commit_seq.0;
    let operation = if rollback {
        IntegrationOperation::RollbackIndexGeneration {
            activation: activation.clone(),
        }
    } else {
        IntegrationOperation::ActivateIndexGeneration {
            activation: activation.clone(),
        }
    };
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: i64::try_from(seq).unwrap(),
        tenant_id: "system".into(),
        idempotency_key: format!(
            "encrypted-index-{}-{seq}",
            if rollback { "rollback" } else { "activate" }
        ),
        request_digest: Some(if rollback { "b" } else { "a" }.repeat(64)),
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: format!("audit:encrypted-index-transition:{seq}"),
            tenant_id: "system".into(),
            action: if rollback {
                "index.generation.rollback".into()
            } else {
                "index.generation.activate".into()
            },
            subject: "system".into(),
            object_ids: vec![activation.index_id.as_str().to_owned()],
            outcome: "committed".into(),
            timestamp: i64::try_from(seq).unwrap(),
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    }))
}

fn assert_query_hit(
    index: &Arc<dyn MutableIndex>,
    snapshot: u64,
    term: &str,
    expected_claim: &str,
) {
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-live-set").unwrap(),
                terms: vec![term.into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(snapshot),
            },
            &mut budget,
        )
        .unwrap();
    assert!(
        result
            .ids
            .iter()
            .any(|candidate| candidate.as_str() == expected_claim)
    );
}

struct ActiveIndexFixture {
    replayed: EncryptedReplayedBootstrap,
    directory: tempfile::TempDir,
    provider: Arc<FakeProvider>,
    load_memory: cognivium_index_artifact_local::ArtifactLoadMemory,
    frame_memory: SharedMemoryBudget,
    index_memory: IndexMemoryRuntime,
    metadata_memory: SharedMemoryBudget,
    paged_vector: PagedVectorResources,
    paged_fulltext: PagedFullTextResources,
    suffix_claim: String,
    state_head: u64,
}

impl ActiveIndexFixture {
    fn open_active(
        &self,
    ) -> Result<crate::engine::indexes::encrypted_active::EncryptedActiveIndexSet> {
        self.open_active_with_metadata(&self.metadata_memory)
    }

    fn open_active_with_metadata(
        &self,
        metadata_memory: &SharedMemoryBudget,
    ) -> Result<crate::engine::indexes::encrypted_active::EncryptedActiveIndexSet> {
        self.replayed
            .open_active_indexes(EncryptedIndexRuntimeResources {
                index_memory: &self.index_memory,
                metadata_memory,
                paged_vector: &self.paged_vector,
                paged_fulltext: &self.paged_fulltext,
                learned_sparse: None,
            })
    }
}

fn active_index_fixture(include_invalid: bool) -> ActiveIndexFixture {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut base = crate::engine::tests::input();
    base.subject = "entity:active-handoff-base".into();
    base.text = "encrypted active handoff base".into();
    database
        .ingest("tenant-live-set", "active-handoff-base", base)
        .unwrap();

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let initial_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let valid = publish_encrypted_generation(&database, &bootstrap.artifact_store);

    let mut suffix = crate::engine::tests::input();
    suffix.subject = "entity:active-handoff-suffix".into();
    suffix.text = "encrypted active activehandoffneedle".into();
    let suffix_claim = database
        .ingest("tenant-live-set", "active-handoff-suffix", suffix)
        .unwrap()
        .claim_ids[0]
        .clone();
    let business = load_checkpoint_records(&database.storage, 2).unwrap();
    assert_eq!(business.len(), 2);
    for record in business {
        let seq = record.commit_seq();
        assert_eq!(
            bootstrap
                .wal
                .append(&serde_json::to_vec(&record).unwrap())
                .unwrap(),
            seq
        );
    }
    append_index_operation(
        &mut bootstrap,
        3,
        IntegrationOperation::PublishIndexGeneration {
            generation: valid.clone(),
        },
    );
    append_index_operation(
        &mut bootstrap,
        4,
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: valid.descriptor.id.clone(),
                previous: None,
                current: valid.descriptor.generation,
                commit_seq: CommitSeq(4),
            },
        },
    );
    let state_head = if include_invalid {
        let invalid = publish_semantically_invalid_generation(
            &bootstrap.artifact_store,
            &database.index_registry,
            "memory-fulltext",
            Domain::Memory,
            Generation(2),
            cognivium_index_api::IndexWatermark {
                base_seq: CommitSeq(2),
                delta_seq: CommitSeq(2),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        );
        append_index_operation(
            &mut bootstrap,
            5,
            IntegrationOperation::PublishIndexGeneration {
                generation: invalid.clone(),
            },
        );
        append_index_operation(
            &mut bootstrap,
            6,
            IntegrationOperation::ActivateIndexGeneration {
                activation: Activation {
                    index_id: invalid.descriptor.id.clone(),
                    previous: None,
                    current: invalid.descriptor.generation,
                    commit_seq: CommitSeq(6),
                },
            },
        );
        6
    } else {
        4
    };
    drop(bootstrap);
    drop(database);

    let config = DatabaseConfig::new(directory.path());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let reopened_resources = resources(governor, provider.clone(), DATABASE_ID);
    let load_memory = reopened_resources.artifact_load_memory.clone();
    let frame_memory = reopened_resources.artifact_encryption_memory.clone();
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        reopened_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(replayed.state.commit_seq, state_head);
    ActiveIndexFixture {
        replayed,
        directory,
        provider,
        load_memory,
        frame_memory,
        index_memory: IndexMemoryRuntime::isolated(256 * 1024 * 1024),
        metadata_memory: SharedMemoryBudget::new(64 * 1024),
        paged_vector: PagedVectorResources::isolated(64 * 1024 * 1024),
        paged_fulltext: PagedFullTextResources::isolated(64 * 1024 * 1024),
        suffix_claim,
        state_head,
    }
}

#[test]
fn encrypted_runtime_rebinds_one_active_generation_and_preserves_query_watermark() {
    let fixture = reencryption_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let before = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    assert_query_hit(&before, 3, "reencryptionneedle", &fixture.claim_id);
    let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 1);
    assert!(dependencies.index_historical_files > 0);

    let progress = fixture
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap();
    assert!(progress.scanned);
    assert!(progress.migrated);
    assert!(progress.source_historical_files > 0);
    assert!(progress.replacement_files > 0);
    assert!(progress.replacement_physical_bytes > 0);
    assert!(progress.active_handle_replaced);
    assert_eq!(progress.commit_seq, Some(4));
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));

    let after = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    assert!(!Arc::ptr_eq(&before, &after));
    assert_eq!(after.watermark().delta_seq, CommitSeq(4));
    assert_query_hit(&after, 4, "reencryptionneedle", &fixture.claim_id);
    let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 0);
    assert_eq!(dependencies.index_historical_files, 0);

    let no_op = fixture
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap();
    assert!(no_op.scanned);
    assert!(!no_op.migrated);
    assert_eq!(no_op.commit_seq, None);
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
    assert_eq!(
        fixture
            .runtime
            .active_index_for_test(&index_id)
            .unwrap()
            .unwrap()
            .watermark()
            .delta_seq,
        CommitSeq(4)
    );
}

#[test]
fn encrypted_background_reencryption_bounds_audit_migration_and_reader_cleanup() {
    let fixture = reencryption_scheduler_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let old_reader = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();

    let audit = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert_eq!(audit.phase, IndexReencryptionPhase::Audit);
    assert!(audit.scanned);
    assert!(audit.source_historical_files > 0);
    assert!(!audit.migrated);
    assert_eq!(fixture.runtime.heads().unwrap(), (3, 3, 3));

    let mut audit_catalog_ticks = 0usize;
    let audit_complete = loop {
        let progress = fixture
            .runtime
            .run_background_maintenance()
            .unwrap()
            .unwrap()
            .index
            .unwrap();
        if progress.phase == IndexReencryptionPhase::Migration {
            break progress;
        }
        assert_eq!(progress.phase, IndexReencryptionPhase::Audit);
        assert!(!progress.scanned);
        assert!(!progress.migrated);
        audit_catalog_ticks += 1;
        assert!(audit_catalog_ticks <= 8);
    };
    assert_eq!(audit_catalog_ticks, 0);
    assert_eq!(audit_complete.phase, IndexReencryptionPhase::Migration);
    assert_eq!(audit_complete.remaining_historical_generations, Some(1));
    assert_eq!(
        audit_complete.remaining_historical_files,
        Some(u64::try_from(audit.source_historical_files).unwrap())
    );

    let migration = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert_eq!(migration.phase, IndexReencryptionPhase::Migration);
    assert!(migration.scanned);
    assert!(migration.migrated);
    assert!(migration.active_handle_replaced);
    assert!(migration.cleanup_pending);
    assert_eq!(migration.remaining_historical_generations, Some(0));
    assert_eq!(migration.remaining_historical_files, Some(0));
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));

    let blocked_cleanup = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert_eq!(blocked_cleanup.phase, IndexReencryptionPhase::Cleanup);
    assert_eq!(blocked_cleanup.deferred_busy, 1);
    assert!(blocked_cleanup.cleanup_pending);
    assert!(!blocked_cleanup.cleanup_quarantined);
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));

    drop(old_reader);
    let cleanup = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert_eq!(cleanup.phase, IndexReencryptionPhase::Cleanup);
    assert!(cleanup.cleanup_quarantined);
    assert!(!cleanup.cleanup_pending);
    assert_eq!(quarantine_count(fixture.directory.path()), 1);

    let mut migration_catalog_ticks = 0usize;
    let ready = loop {
        let progress = fixture
            .runtime
            .run_background_maintenance()
            .unwrap()
            .unwrap()
            .index
            .unwrap();
        if progress.phase == IndexReencryptionPhase::Ready {
            break progress;
        }
        assert_eq!(progress.phase, IndexReencryptionPhase::Migration);
        assert!(!progress.scanned);
        assert!(!progress.migrated);
        migration_catalog_ticks += 1;
        assert!(migration_catalog_ticks <= 8);
    };
    assert_eq!(migration_catalog_ticks, 0);
    assert_eq!(ready.phase, IndexReencryptionPhase::Ready);
    assert!(ready.retirement_ready);
    assert!(!ready.cleanup_pending);
    let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 0);
    assert_eq!(dependencies.index_historical_files, 0);
}

#[test]
fn encrypted_background_reencryption_poison_requires_restart_without_commit() {
    let fixture = reencryption_scheduler_runtime_fixture();
    let runtime = fixture.runtime.clone();
    assert!(
        std::thread::spawn(move || runtime.poison_index_reencryption_coordinator_for_test())
            .join()
            .is_err()
    );

    let error = match fixture.runtime.run_background_maintenance() {
        Err(error) => error,
        Ok(_) => panic!("poisoned index coordinator unexpectedly ran maintenance"),
    };
    assert!(matches!(
        error,
        Error::RecoveryRequired { ref code, .. }
            if code == "ENCRYPTED_INDEX_REENCRYPT_COORDINATOR_POISONED"
    ));
    assert_eq!(fixture.runtime.heads().unwrap(), (3, 3, 3));
    let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 1);
    assert!(dependencies.index_historical_files > 0);
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
}

#[test]
fn encrypted_background_reencryption_defers_insufficient_io_without_progress() {
    let fixture = reencryption_scheduler_runtime_fixture_with_io(1);
    for _ in 0..2 {
        let progress = fixture
            .runtime
            .run_background_maintenance()
            .unwrap()
            .unwrap()
            .index
            .unwrap();
        assert_eq!(progress.phase, IndexReencryptionPhase::Audit);
        assert_eq!(progress.deferred_resource, 1);
        assert!(!progress.scanned);
        assert!(!progress.migrated);
        assert_eq!(progress.remaining_historical_generations, None);
        assert_eq!(progress.remaining_historical_files, None);
    }
    assert_eq!(fixture.runtime.heads().unwrap(), (3, 3, 3));
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
}

#[test]
fn encrypted_background_reencryption_restarts_audit_after_external_epoch_change() {
    let fixture = reencryption_scheduler_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let first = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert!(first.scanned);
    assert!(first.source_historical_files > 0);

    let external = fixture
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap();
    assert!(external.migrated);
    let restarted = fixture
        .runtime
        .run_background_maintenance()
        .unwrap()
        .unwrap()
        .index
        .unwrap();
    assert_eq!(restarted.phase, IndexReencryptionPhase::Audit);
    assert!(restarted.scanned);
    assert_eq!(restarted.source_historical_files, 0);
    assert_eq!(restarted.deferred_stale, 1);
    assert_eq!(restarted.remaining_historical_generations, None);
    assert_eq!(restarted.remaining_historical_files, None);
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
}

#[test]
fn encrypted_background_reencryption_orders_active_before_ready_and_retired() {
    for layout in [ReencryptionTarget::Ready, ReencryptionTarget::Retired] {
        let fixture = reencryption_scheduler_runtime_fixture_for(layout);
        let initial_head = fixture.runtime.heads().unwrap().0;
        let mut replacements = Vec::new();
        let mut ready = false;
        for _ in 0..64 {
            let progress = fixture
                .runtime
                .run_background_maintenance()
                .unwrap()
                .unwrap()
                .index
                .unwrap();
            if progress.migrated {
                replacements.push(progress.active_handle_replaced);
            }
            if progress.phase == IndexReencryptionPhase::Ready {
                ready = true;
                break;
            }
        }
        assert!(ready);
        assert_eq!(replacements, [true, false]);
        assert_eq!(
            fixture.runtime.heads().unwrap(),
            (initial_head + 2, initial_head + 2, initial_head + 2)
        );
        assert_eq!(quarantine_count(fixture.directory.path()), 2);
        let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
        assert_eq!(dependencies.index_historical_generations, 0);
        assert_eq!(dependencies.index_historical_files, 0);
    }
}

#[test]
fn encrypted_runtime_rebinding_stale_head_quarantines_revision_without_rebind_wal() {
    let fixture = reencryption_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let before = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    let runtime = fixture.runtime.clone();
    let error = fixture
        .runtime
        .reencrypt_index_generation_with_owner_hook(&index_id, Generation(2), move || {
            let mut input = crate::engine::tests::input();
            input.subject = "entity:index-reencryption-stale".into();
            input.text = "index reencryption concurrent commit".into();
            runtime
                .ingest("tenant-live-set", "index-reencryption-stale", input)
                .unwrap();
        })
        .unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "ENCRYPTED_INDEX_REENCRYPT_STALE"
    ));
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
    let after = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(after.watermark().delta_seq, CommitSeq(4));
    let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 1);
    assert!(dependencies.index_historical_files > 0);
    assert_eq!(quarantine_count(fixture.directory.path()), 1);

    let retry = fixture
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap();
    assert!(retry.migrated);
    assert_eq!(retry.commit_seq, Some(5));
    assert_eq!(fixture.runtime.heads().unwrap(), (5, 5, 5));
}

#[test]
fn encrypted_runtime_rebinding_busy_and_memory_rejection_are_zero_commit() {
    let fixture = reencryption_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let runtime = fixture.runtime.clone();
    fixture
        .runtime
        .hold_background_maintenance_with_hook_for_test(|| {
            let error = runtime
                .reencrypt_index_generation_once(&index_id, Generation(2))
                .unwrap_err();
            assert!(matches!(
                error,
                Error::Backpressure { ref code, .. } if code == "ENCRYPTED_MAINTENANCE_BUSY"
            ));
        })
        .unwrap();
    assert_eq!(fixture.runtime.heads().unwrap(), (3, 3, 3));

    let constrained = reencryption_runtime_fixture();
    let usage = constrained.encryption_memory.usage();
    let pressure = constrained
        .encryption_memory
        .reserve(usage.limit - usage.used - 1)
        .unwrap();
    let error = constrained
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Backpressure { ref code, .. } if code == "ARTIFACT_ENCRYPTION_RETRY"
        ),
        "{error:?}"
    );
    assert_eq!(constrained.runtime.heads().unwrap(), (3, 3, 3));
    assert_eq!(quarantine_count(constrained.directory.path()), 0);
    let dependencies = constrained.runtime.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 1);
    assert!(dependencies.index_historical_files > 0);
    drop(pressure);
}

#[test]
fn encrypted_reencryption_capture_refuses_original_transaction_pressure_before_artifact_publication()
 {
    let fixture = reencryption_runtime_fixture();
    let account = fixture
        .runtime
        .test_reencryption_transaction_account()
        .unwrap();
    let usage = account.usage();
    let pressure = account.reserve(usage.limit - usage.used - 1).unwrap();
    let after_publication = std::sync::atomic::AtomicBool::new(false);
    let error = fixture
        .runtime
        .reencrypt_index_generation_with_owner_hook(
            &IndexId::parse("claim-fulltext").unwrap(),
            Generation(2),
            || after_publication.store(true, Ordering::SeqCst),
        )
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "MEMORY_BUDGET_EXCEEDED"),
        "{error:?}"
    );
    assert!(
        !after_publication.load(Ordering::SeqCst),
        "unfunded generation capture reached artifact publication: {error:?}"
    );
    assert_eq!(fixture.runtime.heads().unwrap(), (3, 3, 3));
    assert_eq!(quarantine_count(fixture.directory.path()), 0);
    assert_eq!(account.usage().used, usage.limit - 1);
    drop(pressure);
    assert_eq!(account.usage().used, usage.used);
    let retry = fixture
        .runtime
        .reencrypt_index_generation_once(&IndexId::parse("claim-fulltext").unwrap(), Generation(2))
        .unwrap();
    assert!(retry.migrated);
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
    assert_eq!(account.usage().used, usage.used);
}

#[test]
fn encrypted_runtime_rebinds_ready_and_retired_without_replacing_active_handle() {
    for layout in [ReencryptionTarget::Ready, ReencryptionTarget::Retired] {
        let fixture = reencryption_runtime_fixture_for(layout);
        let index_id = IndexId::parse("claim-fulltext").unwrap();
        let before = fixture
            .runtime
            .active_index_for_test(&index_id)
            .unwrap()
            .unwrap();
        let initial_head = fixture.runtime.heads().unwrap().0;
        let before_dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
        assert_eq!(before_dependencies.index_historical_generations, 2);

        let progress = fixture
            .runtime
            .reencrypt_index_generation_once(&index_id, fixture.target_generation)
            .unwrap();
        assert!(progress.migrated);
        assert!(!progress.active_handle_replaced);
        assert_eq!(progress.commit_seq, Some(initial_head + 1));
        assert_eq!(
            fixture.runtime.heads().unwrap(),
            (initial_head + 1, initial_head + 1, initial_head + 1)
        );
        let after = fixture
            .runtime
            .active_index_for_test(&index_id)
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&before, &after));
        assert_eq!(after.watermark().delta_seq, CommitSeq(initial_head + 1));
        let dependencies = fixture.runtime.key_dependency_snapshot().unwrap();
        assert_eq!(dependencies.index_historical_generations, 1);
    }
}

#[test]
fn encrypted_runtime_rebinding_state_boundary_fences_old_active_handle() {
    let fixture = reencryption_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let before = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    let error = fixture
        .runtime
        .reencrypt_index_generation_with_state_apply_fault(&index_id, Generation(2))
        .unwrap_err();
    assert!(matches!(
        error,
        Error::RecoveryRequired { ref code, .. }
            if code == "ENCRYPTED_COMMIT_DERIVED_STATE_PENDING"
    ));
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
    let after = fixture
        .runtime
        .active_index_for_test(&index_id)
        .unwrap()
        .unwrap();
    assert!(Arc::ptr_eq(&before, &after));
    assert_eq!(after.watermark().delta_seq, CommitSeq(3));
    let mut input = crate::engine::tests::input();
    input.subject = "entity:index-reencryption-fenced".into();
    let error = fixture
        .runtime
        .ingest("tenant-live-set", "index-reencryption-fenced", input)
        .unwrap_err();
    assert!(matches!(
        error,
        Error::RecoveryRequired { ref code, .. } if code == "ENCRYPTED_COMMIT_FENCED"
    ));
    assert_eq!(fixture.runtime.heads().unwrap(), (4, 4, 4));
}

#[test]
fn encrypted_runtime_rebinding_durable_replay_reopens_replacement() {
    let fixture = reencryption_runtime_fixture();
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let progress = fixture
        .runtime
        .reencrypt_index_generation_once(&index_id, Generation(2))
        .unwrap();
    assert_eq!(progress.commit_seq, Some(4));
    let ReencryptionRuntimeFixture {
        runtime,
        directory,
        claim_id,
        ..
    } = fixture;
    drop(runtime);

    let config = DatabaseConfig::new(directory.path()).with_encryption(
        crate::engine::DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            BRIDGE_NEW_KEY_ID,
            vec![BRIDGE_OLD_KEY_ID.to_owned()],
        )
        .unwrap(),
    );
    let governor = governor();
    let provider = Arc::new(BridgeProvider::default());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        bridge_resources(governor, provider, BRIDGE_NEW_KEY_ID, &[BRIDGE_OLD_KEY_ID]),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_eq!(replayed.state.commit_seq, 4);
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let reopened = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            SharedMemoryBudget::new(16 * 1024 * 1024),
        )
        .unwrap();
    let active = reopened.active_index_for_test(&index_id).unwrap().unwrap();
    assert_eq!(active.watermark().delta_seq, CommitSeq(4));
    assert_query_hit(&active, 4, "reencryptionneedle", &claim_id);
    let dependencies = reopened.key_dependency_snapshot().unwrap();
    assert_eq!(dependencies.index_historical_generations, 0);
    assert_eq!(dependencies.index_historical_files, 0);
}

#[derive(Clone, Copy)]
enum ReencryptionTarget {
    Active,
    Ready,
    Retired,
}

struct ReencryptionRuntimeFixture {
    runtime: Arc<
        crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime,
    >,
    directory: tempfile::TempDir,
    claim_id: String,
    _index_memory: IndexMemoryRuntime,
    _metadata_memory: SharedMemoryBudget,
    _paged_vector: PagedVectorResources,
    _paged_fulltext: PagedFullTextResources,
    encryption_memory: SharedMemoryBudget,
    catalog_memory: SharedMemoryBudget,
    provider: Arc<BridgeProvider>,
    device_io: cognivium_resource_governor::DeviceIoGovernor,
    target_generation: Generation,
}

fn reencryption_runtime_fixture() -> ReencryptionRuntimeFixture {
    reencryption_runtime_fixture_for(ReencryptionTarget::Active)
}

fn reencryption_runtime_fixture_for(layout: ReencryptionTarget) -> ReencryptionRuntimeFixture {
    reencryption_runtime_fixture_with_scheduler(
        layout,
        false,
        crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
    )
}

fn reencryption_scheduler_runtime_fixture() -> ReencryptionRuntimeFixture {
    reencryption_scheduler_runtime_fixture_for(ReencryptionTarget::Active)
}

fn reencryption_scheduler_runtime_fixture_for(
    layout: ReencryptionTarget,
) -> ReencryptionRuntimeFixture {
    reencryption_scheduler_runtime_fixture_for_with_io(
        layout,
        crate::engine::DEFAULT_INDEX_REENCRYPTION_IO_BUDGET_BYTES,
    )
}

fn reencryption_scheduler_runtime_fixture_with_io(
    io_budget_bytes: u64,
) -> ReencryptionRuntimeFixture {
    reencryption_scheduler_runtime_fixture_for_with_io(ReencryptionTarget::Active, io_budget_bytes)
}

fn reencryption_scheduler_runtime_fixture_for_with_io(
    layout: ReencryptionTarget,
    io_budget_bytes: u64,
) -> ReencryptionRuntimeFixture {
    reencryption_runtime_fixture_with_scheduler(layout, true, io_budget_bytes)
}

fn reencryption_runtime_fixture_with_scheduler(
    layout: ReencryptionTarget,
    scheduler_enabled: bool,
    io_budget_bytes: u64,
) -> ReencryptionRuntimeFixture {
    reencryption_runtime_fixture_with_wal(layout, scheduler_enabled, io_budget_bytes, None)
}

fn reencryption_runtime_fixture_with_wal(
    layout: ReencryptionTarget,
    scheduler_enabled: bool,
    io_budget_bytes: u64,
    segment_bytes: Option<u64>,
) -> ReencryptionRuntimeFixture {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut input = crate::engine::tests::input();
    input.subject = "entity:index-reencryption-base".into();
    input.text = "encrypted index online reencryptionneedle".into();
    let claim_id = database
        .ingest("tenant-live-set", "index-reencryption-base", input)
        .unwrap()
        .claim_ids[0]
        .clone();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);

    // Keep retained failure data under the caller's persistent TMPDIR. It
    // must not become an untracked source file in the worktree root.
    let directory = tempfile::tempdir().unwrap();
    let governor = governor();
    let provider = Arc::new(BridgeProvider::default());
    let mut initial_resources =
        bridge_resources(governor.clone(), provider.clone(), BRIDGE_OLD_KEY_ID, &[]);
    if let Some(bytes) = segment_bytes {
        initial_resources.wal_config.segment_bytes = bytes;
    }
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let generation =
        publish_encrypted_generation_number(&database, &bootstrap.artifact_store, Generation(2));
    let successor = (!matches!(layout, ReencryptionTarget::Active)).then(|| {
        publish_encrypted_generation_number(&database, &bootstrap.artifact_store, Generation(3))
    });
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    append_index_operation(
        &mut bootstrap,
        2,
        IntegrationOperation::PublishIndexGeneration {
            generation: generation.clone(),
        },
    );
    append_index_operation(
        &mut bootstrap,
        3,
        IntegrationOperation::ActivateIndexGeneration {
            activation: Activation {
                index_id: generation.descriptor.id,
                previous: None,
                current: generation.descriptor.generation,
                commit_seq: CommitSeq(3),
            },
        },
    );
    if let Some(successor) = successor {
        append_index_operation(
            &mut bootstrap,
            4,
            IntegrationOperation::PublishIndexGeneration {
                generation: successor.clone(),
            },
        );
        if matches!(layout, ReencryptionTarget::Retired) {
            append_index_operation(
                &mut bootstrap,
                5,
                IntegrationOperation::ActivateIndexGeneration {
                    activation: Activation {
                        index_id: successor.descriptor.id,
                        previous: Some(generation.descriptor.generation),
                        current: successor.descriptor.generation,
                        commit_seq: CommitSeq(5),
                    },
                },
            );
        }
    }
    drop(bootstrap);
    drop(database);

    let mut config = DatabaseConfig::new(directory.path()).with_encryption(
        crate::engine::DatabaseEncryptionConfig::from_key_policy(
            DATABASE_ID,
            SECURITY_DOMAIN,
            BRIDGE_NEW_KEY_ID,
            vec![BRIDGE_OLD_KEY_ID.to_owned()],
        )
        .unwrap(),
    );
    config.index_reencryption.enabled = scheduler_enabled;
    config.index_reencryption.catalog_scan_candidates = 1;
    config.index_reencryption.io_budget_bytes = io_budget_bytes;
    if let Some(bytes) = segment_bytes {
        config.wal.segment_bytes = bytes;
    }
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let device_io = governor.clone();
    let mut rotated_resources = bridge_resources(
        governor,
        provider.clone(),
        BRIDGE_NEW_KEY_ID,
        &[BRIDGE_OLD_KEY_ID],
    );
    if let Some(bytes) = segment_bytes {
        rotated_resources.wal_config.segment_bytes = bytes;
    }
    let encryption_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    rotated_resources.artifact_encryption_memory = encryption_memory.clone();
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        rotated_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let runtime = Arc::new(
        replayed
            .into_database_runtime(
                EncryptedIndexRuntimeResources {
                    index_memory: &index_memory,
                    metadata_memory: &metadata_memory,
                    paged_vector: &paged_vector,
                    paged_fulltext: &paged_fulltext,
                    learned_sparse: None,
                },
                SharedMemoryBudget::new(16 * 1024 * 1024),
            )
            .unwrap(),
    );
    let expected_head = match layout {
        ReencryptionTarget::Active => 3,
        ReencryptionTarget::Ready => 4,
        ReencryptionTarget::Retired => 5,
    };
    assert_eq!(
        runtime.heads().unwrap(),
        (expected_head, expected_head, expected_head)
    );
    ReencryptionRuntimeFixture {
        runtime,
        directory,
        claim_id,
        _index_memory: index_memory,
        _metadata_memory: metadata_memory,
        _paged_vector: paged_vector,
        _paged_fulltext: paged_fulltext,
        encryption_memory,
        catalog_memory,
        provider,
        device_io,
        target_generation: match layout {
            ReencryptionTarget::Ready => Generation(3),
            ReencryptionTarget::Active | ReencryptionTarget::Retired => Generation(2),
        },
    }
}

fn append_index_operation(
    bootstrap: &mut EncryptedBootstrap,
    seq: u64,
    operation: IntegrationOperation,
) {
    let record = index_operation_record(seq, operation);
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&record).unwrap())
            .unwrap(),
        seq
    );
}

fn index_operation_record(seq: u64, operation: IntegrationOperation) -> DurableRecord {
    let timestamp = i64::try_from(seq).unwrap();
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: "system".into(),
        idempotency_key: format!("encrypted-live-index-{seq}"),
        request_digest: None,
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: format!("audit:encrypted-live-index:{seq}"),
            tenant_id: "system".into(),
            action: "index.generation.live".into(),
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

fn publish_semantically_invalid_generation(
    store: &EncryptedLocalArtifactStore,
    registry: &IndexRegistry,
    index_id: &str,
    domain: Domain,
    generation: Generation,
    watermark: cognivium_index_api::IndexWatermark,
) -> GenerationRecord {
    let provider_id = ProviderId::parse("builtin.bm25.paged").unwrap();
    let provider = registry.provider(&provider_id).unwrap();
    let provider_config = serde_json::to_vec(&paged_fulltext_config()).unwrap();
    let format = provider.preferred_format();
    let descriptor = IndexDescriptor {
        id: IndexId::parse(index_id).unwrap(),
        provider: provider_id,
        domain,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation,
        config_digest: provider.validate(&provider_config).unwrap(),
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
            BTreeMap::from([(
                "not-a-paged-index.bin".into(),
                b"authenticated garbage".to_vec(),
            )]),
        )
        .unwrap();
    let receipt = prepared.receipt();
    let generation = GenerationRecord {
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
            verification: cognivium_index_api::IndexVerificationReport {
                checked_files: 1,
                checked_entries: 1,
                ..Default::default()
            },
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    prepared.begin_catalog_commit();
    generation
}

fn publish_encrypted_generation(
    database: &Database,
    encrypted_store: &EncryptedLocalArtifactStore,
) -> GenerationRecord {
    publish_encrypted_generation_number(database, encrypted_store, Generation(2))
}

fn publish_encrypted_generation_number(
    database: &Database,
    encrypted_store: &EncryptedLocalArtifactStore,
    generation: Generation,
) -> GenerationRecord {
    let provider_id = ProviderId::parse("builtin.bm25.paged").unwrap();
    let provider = database.index_registry.provider(&provider_id).unwrap();
    let provider_config = serde_json::to_vec(&paged_fulltext_config()).unwrap();
    let format = provider.preferred_format();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-fulltext").unwrap(),
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation,
        config_digest: provider.validate(&provider_config).unwrap(),
    };
    let source_state = database.state.read().unwrap();
    let mut source = EngineExternalDeltaSource::new(&source_state, &descriptor.id, None).unwrap();
    let shape = source.shape();
    let plan = provider
        .external_build_plan_with_projection(
            &descriptor,
            &provider_config,
            shape,
            source.projection(),
        )
        .unwrap()
        .validate(shape)
        .unwrap();
    let builder = provider
        .create_external(descriptor.clone(), &provider_config, plan)
        .unwrap();
    let watermark = cognivium_index_api::IndexWatermark {
        base_seq: shape.snapshot,
        delta_seq: shape.snapshot,
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    let key = ArtifactKey {
        index_id: descriptor.id.clone(),
        generation: descriptor.generation,
    };
    let prepared = encrypted_store
        .publish_external_for_catalog(
            ArtifactManifestSeed {
                format: descriptor.format,
                key,
                provider: descriptor.provider.clone(),
                descriptor_digest: descriptor_digest(&descriptor).unwrap(),
                config_digest: descriptor.config_digest.clone(),
                watermark,
            },
            &mut source,
            plan,
            builder,
        )
        .unwrap();
    let receipt = prepared.receipt();
    let generation = GenerationRecord {
        descriptor,
        provider_config,
        state: LifecycleState::Ready,
        target_seq: watermark.delta_seq,
        watermark: prepared.output().watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: receipt.logical_manifest_digest().clone(),
            encryption: Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: receipt.encrypted_manifest_digest().clone(),
            })),
            watermark: prepared.output().watermark,
            total_bytes: receipt.logical_body().total_bytes,
            verification: prepared.output().verification.clone(),
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    };
    prepared.begin_catalog_commit();
    drop(source);
    drop(source_state);
    generation
}

fn state_with_generation(database: &Database, generation: GenerationRecord) -> State {
    let source = database.state.read().unwrap();
    let mut state = State {
        commit_seq: source.commit_seq,
        ..State::default()
    };
    state.knowledge.claims = source.knowledge.claims.clone();
    drop(source);
    state
        .catalog
        .index_catalog
        .publish_ready(generation)
        .unwrap();
    state
}

fn open_live(
    state: &State,
    registry: &IndexRegistry,
    store: &EncryptedLocalArtifactStore,
    memory: &IndexMemoryRuntime,
    key: &ArtifactKey,
) -> Result<Arc<dyn MutableIndex>> {
    open_encrypted_persistent_generation(
        state,
        registry,
        store,
        memory,
        &key.index_id,
        key.generation,
        None,
    )
    .map_err(PersistentOpenFailure::into_error)
}

pub(super) fn paged_fulltext_config() -> serde_json::Value {
    serde_json::json!({
        "data_page_bytes": 16 * 1024,
        "directory_leaf_bytes": 16 * 1024,
        "max_document_metadata_bytes": 1024 * 1024,
        "compression": "adaptive_lz4_fast",
        "max_query_io_bytes": 64 * 1024 * 1024,
        "max_query_candidates": 100_000,
        "max_apply_io_bytes": 4 * 1024 * 1024,
        "max_buffered_build_bytes": 64 * 1024 * 1024,
        "max_documents": 100_000,
        "max_positions_per_document": 100_000
    })
}

fn generation_count(database_dir: &std::path::Path) -> usize {
    std::fs::read_dir(database_dir.join("index-artifacts/generations"))
        .unwrap()
        .count()
}

fn quarantine_count(database_dir: &std::path::Path) -> usize {
    std::fs::read_dir(database_dir.join("index-artifacts/quarantine"))
        .unwrap()
        .count()
}
