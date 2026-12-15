use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_index_api::ArtifactKey;

use crate::engine::encrypted_index_commit::EncryptedCommitCoordinator;
use crate::model::{AuditEvent, DurableRecord, IntegrationOperation, IntegrationRecord};

use super::*;

#[test]
fn encrypted_index_transaction_commits_wal_storage_catalog_and_idempotency() {
    let directory = super::captured_storage_prefix::Input::from(
        tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap(),
    );
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let initial_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    let load_memory = initial_resources.artifact_load_memory.clone();
    let frame_memory = initial_resources.artifact_encryption_memory.clone();
    let mut bootstrap =
        EncryptedBootstrap::open_empty(directory.path(), initial_resources).unwrap();
    let mut state = State::default();
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let (publication, generation) =
        index_artifacts::prepare_encrypted_index_generation(&bootstrap.artifact_store, 2);
    let outer = generation
        .artifact
        .as_ref()
        .unwrap()
        .encrypted_manifest_digest()
        .unwrap()
        .clone();
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let record = publication_record(1, generation);
    let digest = record_request_digest(&record).to_owned();
    let mut coordinator = EncryptedCommitCoordinator::default();
    let response = coordinator
        .commit(
            &mut bootstrap.wal,
            &bootstrap.storage,
            &mut state,
            &transaction_memory,
            publication,
            record,
        )
        .unwrap();
    assert_eq!(
        (bootstrap.wal.head(), bootstrap.storage.head().unwrap().0),
        (1, 1)
    );
    assert_eq!(state.commit_seq, 1);
    assert_eq!(response.commit_seq, 1);
    assert!(!response.idempotent_replay);
    assert!(bootstrap.artifact_store.open_range(&key, &outer).is_ok());
    let replay = coordinator
        .replay_for_request(&state, "system", "encrypted-index-build-1", &digest)
        .unwrap()
        .unwrap();
    assert_eq!(replay.commit_seq, response.commit_seq);
    assert!(replay.idempotent_replay);
    assert!(
        coordinator
            .replay_for_request(&state, "system", "encrypted-index-build-1", &"b".repeat(64),)
            .is_err()
    );
    assert_eq!(transaction_memory.usage().used, 0);
    drop(bootstrap);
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
    assert_eq!(reopened.wal.head(), 1);
    assert_eq!(reopened.storage.head().unwrap(), CommitSeq(1));
    assert_eq!(reopened.state.commit_seq, 1);
    assert!(reopened.artifact_store.open_range(&key, &outer).is_ok());
}

#[test]
fn encrypted_index_transaction_rejects_bad_binding_before_wal_and_remains_retryable() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor, provider.clone(), DATABASE_ID),
    )
    .unwrap();
    let mut state = State::default();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let (publication, mut generation) =
        index_artifacts::prepare_encrypted_index_generation(&bootstrap.artifact_store, 2);
    generation
        .artifact
        .as_mut()
        .unwrap()
        .encryption
        .as_mut()
        .unwrap()
        .encrypted_manifest_digest = Digest::blake3(b"wrong outer manifest");
    let mut coordinator = EncryptedCommitCoordinator::default();
    let error = coordinator
        .commit(
            &mut bootstrap.wal,
            &bootstrap.storage,
            &mut state,
            &memory,
            publication,
            publication_record(1, generation),
        )
        .unwrap_err();
    assert!(matches!(error, Error::Corruption { .. }));
    assert!(!coordinator.is_fenced());
    assert_eq!(
        (bootstrap.wal.head(), bootstrap.storage.head().unwrap().0),
        (0, 0)
    );
    assert_eq!(state.commit_seq, 0);
    assert_eq!(generation_count(directory.path()), 0);
    assert_eq!(quarantine_count(directory.path()), 1);

    let (retry, generation) =
        index_artifacts::prepare_encrypted_index_generation(&bootstrap.artifact_store, 3);
    coordinator
        .commit(
            &mut bootstrap.wal,
            &bootstrap.storage,
            &mut state,
            &memory,
            retry,
            publication_record(1, generation),
        )
        .unwrap();
    assert_eq!(
        (bootstrap.wal.head(), bootstrap.storage.head().unwrap().0),
        (1, 1)
    );
    assert_eq!(state.commit_seq, 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn encrypted_index_transaction_storage_prepare_failure_is_before_wal_and_retryable() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut constrained = resources(governor.clone(), provider.clone(), DATABASE_ID);
    constrained.storage_config.memtable_retained_hard_bytes = 1;
    constrained.storage_resources = StorageResources::new_with_memory_domains(
        SharedMemoryBudget::new(1),
        SharedMemoryBudget::new(2 * 1024 * 1024 * 1024),
        SharedMemoryBudget::new(constrained.storage_config.metadata_scan_memory_hard_bytes),
        Arc::new(ColumnCodecRegistry::with_builtins()),
        governor,
    );
    let mut bootstrap = EncryptedBootstrap::open_empty(directory.path(), constrained).unwrap();
    let mut state = State::default();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let (publication, generation) =
        index_artifacts::prepare_encrypted_index_generation(&bootstrap.artifact_store, 2);
    let mut coordinator = EncryptedCommitCoordinator::default();
    let error = coordinator
        .commit(
            &mut bootstrap.wal,
            &bootstrap.storage,
            &mut state,
            &memory,
            publication,
            publication_record(1, generation),
        )
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "STORAGE_BACKPRESSURE")
    );
    assert!(!coordinator.is_fenced());
    assert_eq!(
        (bootstrap.wal.head(), bootstrap.storage.head().unwrap().0),
        (0, 0)
    );
    assert_eq!(state.commit_seq, 0);
    assert_eq!(generation_count(directory.path()), 0);
    assert_eq!(quarantine_count(directory.path()), 1);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn encrypted_index_transaction_restart_decides_both_wal_boundary_failures() {
    for after_wal in [false, true] {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = governor();
        let provider = Arc::new(FakeProvider::default());
        let mut bootstrap = EncryptedBootstrap::open_empty(
            directory.path(),
            resources(governor.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        let mut state = State::default();
        let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
        let (publication, generation) =
            index_artifacts::prepare_encrypted_index_generation(&bootstrap.artifact_store, 2);
        let outer = generation
            .artifact
            .as_ref()
            .unwrap()
            .encrypted_manifest_digest()
            .unwrap()
            .clone();
        let key = ArtifactKey {
            index_id: generation.descriptor.id.clone(),
            generation: generation.descriptor.generation,
        };
        let mut coordinator = EncryptedCommitCoordinator::default();
        let error = coordinator
            .commit_with_fault(
                &mut bootstrap.wal,
                &bootstrap.storage,
                &mut state,
                &memory,
                publication,
                publication_record(1, generation),
                after_wal,
            )
            .unwrap_err();
        assert!(matches!(error, Error::RecoveryRequired { .. }));
        assert!(coordinator.is_fenced());
        assert!(
            coordinator
                .replay_for_request(&state, "system", "encrypted-index-build-1", &"a".repeat(64),)
                .is_err()
        );
        assert_eq!(state.commit_seq, 0);
        assert_eq!(generation_count(directory.path()), 1);
        assert_eq!(memory.usage().used, 0);
        drop(bootstrap);

        if after_wal {
            let config = DatabaseConfig::new(directory.path());
            let catalog_memory =
                SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
            let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
            let reopened = EncryptedBootstrap::open_nonempty_replayed(
                &config,
                resources(governor, provider, DATABASE_ID),
                replay_resources(&config, &catalog_memory, &replay_memory),
            )
            .unwrap();
            assert_eq!(reopened.wal.head(), 1);
            assert_eq!(reopened.storage.head().unwrap(), CommitSeq(1));
            assert_eq!(reopened.state.commit_seq, 1);
            assert!(reopened.artifact_store.open_range(&key, &outer).is_ok());
            assert_eq!(generation_count(directory.path()), 1);
            assert_eq!(quarantine_count(directory.path()), 0);
        } else {
            let reopened = EncryptedBootstrap::open_empty(
                directory.path(),
                resources(governor, provider, DATABASE_ID),
            )
            .unwrap();
            assert_eq!(reopened.wal.head(), 0);
            assert_eq!(generation_count(directory.path()), 0);
            assert_eq!(quarantine_count(directory.path()), 1);
        }
    }
}

fn publication_record(seq: u64, generation: GenerationRecord) -> DurableRecord {
    DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: 1,
        commit_seq: seq,
        committed_at: i64::try_from(seq).unwrap(),
        tenant_id: "system".into(),
        idempotency_key: format!("encrypted-index-build-{seq}"),
        request_digest: Some("a".repeat(64)),
        hook_stamp: None,
        operation: IntegrationOperation::PublishIndexGeneration { generation },
        audit: AuditEvent {
            id: format!("audit:encrypted-index-build:{seq}"),
            tenant_id: "system".into(),
            action: "index.generation.build".into(),
            subject: "system".into(),
            object_ids: vec!["claim-fulltext".into()],
            outcome: "committed".into(),
            timestamp: i64::try_from(seq).unwrap(),
            commit_seq: seq,
            hook: None,
        },
        outbox: None,
    }))
}

fn record_request_digest(record: &DurableRecord) -> &str {
    let DurableRecord::Integration(record) = record else {
        unreachable!()
    };
    record.request_digest.as_deref().unwrap()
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
