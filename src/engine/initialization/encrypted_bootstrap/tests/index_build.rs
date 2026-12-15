use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::{FullTextMode, IndexQuery};
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_catalog::Activation;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_types::{CommitSeq, Generation, IndexId, TenantId};

use crate::engine::Database;
use crate::engine::encrypted_index_commit::{CommitFault, EncryptedCommitCoordinator};
use crate::engine::indexes::encrypted_build::build_encrypted_external_generation;
use crate::engine::persistence::load_checkpoint_records;
use crate::model::{
    ClaimBatchTransitionItem, ClaimBatchTransitionRequest, ClaimStatus, ClaimTransitionRequest,
    ContextRegistrationRequest, ContradictionClaimRef, ContradictionEvidenceLink,
    ContradictionEvidencePolarity, ContradictionPageRequest, ContradictionResolution,
    ContradictionResolutionKind, ContradictionResolver, ContradictionResolverKind,
    ContradictionStatus, IndexActivationRequest, IndexBuildRequest, IndexReclaimRequest,
    IndexRollbackRequest, ObservationExpiryTransition, ObservationQuarantineReapRequest,
    ObservationStatus, OntologyRegistrationRequest, OpenContradictionRequest,
    ProjectionGenerationStatus, ProjectionSetBuildRequest, PromotionRequest,
    ResolveContradictionRequest, ShapeSetRegistrationRequest, TypedValue,
};

use super::index_build_support::*;
use super::index_semantic::{EncryptedSemanticFixture, assert_encrypted_semantic_lifecycle};
use super::*;

#[test]
fn encrypted_online_build_replays_restarts_and_first_activates_real_paged_bm25() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut input = crate::engine::tests::input();
    input.subject = "entity:encrypted-online-build".into();
    input.text = "encrypted online build uniquebuildneedle".into();
    let claim = database
        .ingest("tenant-build", "encrypted-online-build", input)
        .unwrap()
        .claim_ids[0]
        .clone();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);
    drop(database);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    const ARTIFACT_MEMORY_LIMIT: usize = 64 * 1024 * 1024;
    let artifact_parent = SharedMemoryBudget::new(ARTIFACT_MEMORY_LIMIT);
    let constrained_artifact_memory = ArtifactLoadMemory::new(artifact_parent.clone());
    let mut constrained_resources = resources(governor.clone(), provider.clone(), DATABASE_ID);
    constrained_resources.artifact_load_memory = constrained_artifact_memory.clone();
    let mut replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        constrained_resources,
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    assert_heads(&replayed, 1);

    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let active = replayed
        .open_active_indexes(EncryptedIndexRuntimeResources {
            index_memory: &index_memory,
            metadata_memory: &metadata_memory,
            paged_vector: &paged_vector,
            paged_fulltext: &paged_fulltext,
            learned_sparse: None,
        })
        .unwrap();
    assert_eq!(active.len(), 0);
    replayed
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();

    let request = paged_request();
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let mut coordinator = EncryptedCommitCoordinator::default();
    let before_mode = key_activity(&provider);
    for (idempotency_key, request) in [
        (
            "encrypted-build-eager",
            IndexBuildRequest {
                provider: "builtin.bm25".into(),
                ..request.clone()
            },
        ),
        (
            "encrypted-build-nonpersistent",
            IndexBuildRequest {
                index_id: "memory-fulltext".into(),
                provider: "builtin.memory.hybrid".into(),
                config: serde_json::json!({}),
            },
        ),
    ] {
        assert!(
            build_encrypted_external_generation(
                &mut coordinator,
                &mut replayed.wal.access().unwrap(),
                &replayed.storage,
                &mut replayed.state,
                &replayed.artifact_store,
                active.registry(),
                &index_memory,
                &transaction_memory,
                "system",
                idempotency_key,
                &request,
            )
            .is_err()
        );
    }
    assert_eq!(key_activity(&provider), before_mode);
    assert_heads(&replayed, 1);
    assert_eq!(generation_count(directory.path()), 0);

    let constrained_index_memory = IndexMemoryRuntime::isolated(1);
    let before_memory = key_activity(&provider);
    assert!(
        build_encrypted_external_generation(
            &mut coordinator,
            &mut replayed.wal.access().unwrap(),
            &replayed.storage,
            &mut replayed.state,
            &replayed.artifact_store,
            active.registry(),
            &constrained_index_memory,
            &transaction_memory,
            "system",
            "encrypted-build-index-memory",
            &request,
        )
        .is_err()
    );
    assert_eq!(key_activity(&provider), before_memory);
    assert_eq!(constrained_index_memory.snapshot().memory.used, 0);
    assert_heads(&replayed, 1);
    assert_eq!(generation_count(directory.path()), 0);

    let artifact_starvation = artifact_parent.reserve(ARTIFACT_MEMORY_LIMIT - 1).unwrap();
    let before_artifact_memory = key_activity(&provider);
    assert!(
        build_encrypted_external_generation(
            &mut coordinator,
            &mut replayed.wal.access().unwrap(),
            &replayed.storage,
            &mut replayed.state,
            &replayed.artifact_store,
            active.registry(),
            &index_memory,
            &transaction_memory,
            "system",
            "encrypted-build-artifact-memory",
            &request,
        )
        .is_err()
    );
    assert_eq!(key_activity(&provider), before_artifact_memory);
    assert_heads(&replayed, 1);
    assert_eq!(generation_count(directory.path()), 0);
    assert_eq!(quarantine_count(directory.path()), 0);
    assert_eq!(
        constrained_artifact_memory.snapshot().memory.used,
        ARTIFACT_MEMORY_LIMIT - 1
    );
    drop(artifact_starvation);
    assert_eq!(constrained_artifact_memory.snapshot().memory.used, 0);
    drop(active);
    drop(replayed);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(metadata_memory.usage().used, 0);

    let writable_catalog_memory =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let writable_replay_memory =
        MemoryConsolidationMemory::new_replay(writable_catalog_memory.clone());
    let mut replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &writable_catalog_memory, &writable_replay_memory),
    )
    .unwrap();
    assert_heads(&replayed, 1);
    let active = replayed
        .open_active_indexes(EncryptedIndexRuntimeResources {
            index_memory: &index_memory,
            metadata_memory: &metadata_memory,
            paged_vector: &paged_vector,
            paged_fulltext: &paged_fulltext,
            learned_sparse: None,
        })
        .unwrap();
    assert_eq!(active.len(), 0);
    replayed
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(1))
        .unwrap();

    let constrained_transaction_memory = SharedMemoryBudget::new(1);
    let before_transaction_memory = key_activity(&provider);
    assert!(
        build_encrypted_external_generation(
            &mut coordinator,
            &mut replayed.wal.access().unwrap(),
            &replayed.storage,
            &mut replayed.state,
            &replayed.artifact_store,
            active.registry(),
            &index_memory,
            &constrained_transaction_memory,
            "system",
            "encrypted-build-transaction-memory",
            &request,
        )
        .is_err()
    );
    assert!(!coordinator.is_fenced());
    assert_heads(&replayed, 1);
    assert_eq!(generation_count(directory.path()), 0);
    assert_eq!(quarantine_count(directory.path()), 0);
    assert_eq!(key_activity(&provider), before_transaction_memory);
    assert_eq!(index_memory.snapshot().memory.used, 0);

    let response = build_encrypted_external_generation(
        &mut coordinator,
        &mut replayed.wal.access().unwrap(),
        &replayed.storage,
        &mut replayed.state,
        &replayed.artifact_store,
        active.registry(),
        &index_memory,
        &transaction_memory,
        "system",
        "encrypted-build-success",
        &request,
    )
    .unwrap();
    assert_eq!(response.commit_seq, 2);
    assert_eq!(response.version, 2);
    assert!(!response.idempotent_replay);
    assert_heads(&replayed, 2);
    let index_id = IndexId::parse("claim-fulltext").unwrap();
    let ready = replayed
        .state
        .catalog
        .index_catalog
        .get(&index_id, Generation(2))
        .unwrap()
        .unwrap();
    assert_eq!(ready.state, cognivium_index_catalog::LifecycleState::Ready);
    assert_eq!(ready.target_seq, CommitSeq(2));
    assert_eq!(ready.watermark.delta_seq, CommitSeq(2));
    assert_eq!(
        ready.artifact.as_ref().unwrap().watermark.delta_seq,
        CommitSeq(1)
    );
    assert!(
        replayed
            .state
            .catalog
            .index_catalog
            .active(&index_id)
            .unwrap()
            .is_none()
    );
    assert_eq!(generation_count(directory.path()), 1);

    let before_replay = key_activity(&provider);
    let replay = build_encrypted_external_generation(
        &mut coordinator,
        &mut replayed.wal.access().unwrap(),
        &replayed.storage,
        &mut replayed.state,
        &replayed.artifact_store,
        active.registry(),
        &index_memory,
        &transaction_memory,
        "system",
        "encrypted-build-success",
        &request,
    )
    .unwrap();
    assert_eq!(replay.commit_seq, 2);
    assert!(replay.idempotent_replay);
    assert_eq!(key_activity(&provider), before_replay);
    assert_heads(&replayed, 2);

    let mut changed = request.clone();
    changed.config["max_documents"] = serde_json::Value::from(99_999_u64);
    assert!(
        build_encrypted_external_generation(
            &mut coordinator,
            &mut replayed.wal.access().unwrap(),
            &replayed.storage,
            &mut replayed.state,
            &replayed.artifact_store,
            active.registry(),
            &index_memory,
            &transaction_memory,
            "system",
            "encrypted-build-success",
            &changed,
        )
        .is_err()
    );
    assert_eq!(key_activity(&provider), before_replay);
    assert_heads(&replayed, 2);
    drop(active);
    drop(replayed);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(metadata_memory.usage().used, 0);

    let reopened_catalog_memory =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let reopened_replay_memory =
        MemoryConsolidationMemory::new_replay(reopened_catalog_memory.clone());
    let mut reopened = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &reopened_catalog_memory, &reopened_replay_memory),
    )
    .unwrap();
    assert_heads(&reopened, 2);
    let reopened_index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let reopened_metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let reopened_paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let reopened_paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let mut reopened_active = reopened
        .open_active_indexes(EncryptedIndexRuntimeResources {
            index_memory: &reopened_index_memory,
            metadata_memory: &reopened_metadata_memory,
            paged_vector: &reopened_paged_vector,
            paged_fulltext: &reopened_paged_fulltext,
            learned_sparse: None,
        })
        .unwrap();
    assert_eq!(reopened_active.len(), 0);
    reopened
        .storage
        .finish_encrypted_writable_replay_verified(CommitSeq(2))
        .unwrap();
    let mut reopened_coordinator = EncryptedCommitCoordinator::default();
    let activation = Activation {
        index_id: index_id.clone(),
        previous: None,
        current: Generation(2),
        commit_seq: CommitSeq(3),
    };
    let activated = reopened_coordinator
        .commit_transition(
            &mut reopened.wal.access().unwrap(),
            &reopened.storage,
            &mut reopened.state,
            &reopened.artifact_store,
            &reopened_index_memory,
            &mut reopened_active,
            &transaction_memory,
            None,
            activation_record(activation),
        )
        .unwrap();
    assert_eq!(activated.commit_seq, 3);
    assert_heads(&reopened, 3);
    assert_eq!(reopened_active.generation(&index_id), Some(Generation(2)));
    let index = reopened_active.get(&index_id).unwrap();
    let mut budget = ResourceBudget::new(
        100_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    );
    let result = index
        .search(
            &IndexQuery::FullText {
                tenant: TenantId::parse("tenant-build").unwrap(),
                terms: vec!["uniquebuildneedle".into()],
                mode: FullTextMode::Any,
                limit: 10,
                snapshot: CommitSeq(3),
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
    drop(reopened_active);
    drop(reopened);
    assert_eq!(reopened_index_memory.snapshot().memory.used, 0);
    assert_eq!(reopened_metadata_memory.usage().used, 0);
}

#[test]
fn encrypted_database_runtime_owns_handoff_and_serializes_concurrent_builds() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut input = crate::engine::tests::input();
    input.subject = "entity:encrypted-runtime-owner".into();
    input.text = "encrypted runtime owner runtimeownerneedle".into();
    let claim = database
        .ingest("tenant-build", "encrypted-runtime-owner", input)
        .unwrap()
        .claim_ids[0]
        .clone();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);
    drop(database);

    let rejected_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let rejected_replay = MemoryConsolidationMemory::new_replay(rejected_catalog.clone());
    let rejected = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &rejected_catalog, &rejected_replay),
    )
    .unwrap();
    let rejected_index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let rejected_metadata = SharedMemoryBudget::new(1);
    let rejected_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let rejected_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    assert!(
        rejected
            .into_database_runtime(
                EncryptedIndexRuntimeResources {
                    index_memory: &rejected_index_memory,
                    metadata_memory: &rejected_metadata,
                    paged_vector: &rejected_vector,
                    paged_fulltext: &rejected_fulltext,
                    learned_sparse: None,
                },
                SharedMemoryBudget::new(16 * 1024 * 1024),
            )
            .is_err()
    );
    assert_eq!(rejected_index_memory.snapshot().memory.used, 0);
    assert_eq!(rejected_metadata.usage().used, 0);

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
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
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
                transaction_memory.clone(),
            )
            .unwrap(),
    );
    assert_eq!(runtime.heads().unwrap(), (1, 1, 1));

    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let runtime = runtime.clone();
        let barrier = barrier.clone();
        let request = paged_request();
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            runtime
                .build_index_generation("system", "encrypted-runtime-concurrent-build", &request)
                .unwrap()
        }));
    }
    barrier.wait();
    let mut responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    responses.sort_by_key(|response| response.idempotent_replay);
    assert!(!responses[0].idempotent_replay);
    assert!(responses[1].idempotent_replay);
    assert_eq!(responses[0].commit_seq, 2);
    assert_eq!(responses[1].commit_seq, 2);
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(generation_count(directory.path()), 1);

    let key_counts = key_activity(&provider);
    assert!(
        runtime
            .build_index_generation(
                "system",
                "encrypted-runtime-concurrent-build",
                &paged_request(),
            )
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(key_activity(&provider), key_counts);

    let activated = runtime
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "encrypted-runtime-first-activation",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(activated.commit_seq, 3);
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));
    assert_eq!(
        runtime.active_generation("claim-fulltext").unwrap(),
        Some(Generation(2))
    );
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 3, "runtimeownerneedle", &claim);

    let second = runtime
        .build_index_generation("system", "encrypted-runtime-second-build", &paged_request())
        .unwrap();
    assert_eq!((second.commit_seq, second.version), (4, 3));
    let switched = runtime
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "encrypted-runtime-second-activation",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
    assert_eq!(switched.commit_seq, 5);
    assert_eq!(
        runtime.active_generation("claim-fulltext").unwrap(),
        Some(Generation(3))
    );
    let retired_lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 4, "runtimeownerneedle", &claim);
    let rolled_back = runtime
        .rollback_index_generation(
            "system",
            "claim-fulltext",
            "encrypted-runtime-rollback",
            &IndexRollbackRequest {
                target_generation: 2,
                expected_active_generation: 3,
            },
        )
        .unwrap();
    assert_eq!(rolled_back.commit_seq, 6);
    assert_eq!(runtime.heads().unwrap(), (6, 6, 6));
    assert_eq!(
        runtime.active_generation("claim-fulltext").unwrap(),
        Some(Generation(2))
    );
    let current = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&current, 6, "runtimeownerneedle", &claim);
    drop(current);

    let reclaim = IndexReclaimRequest {
        retain_retired_generations: 0,
        minimum_retired_commits: 0,
        max_reclaims: 1,
        quarantine_grace_seconds: 3_600,
    };
    let skipped = runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "encrypted-runtime-reclaim-busy",
            &reclaim,
        )
        .unwrap();
    assert_eq!(skipped.transaction.commit_seq, 7);
    assert!(skipped.reclaimed_generations.is_empty());
    assert_eq!(skipped.leased_generations, [3]);
    assert_eq!(skipped.physical_pending, 0);
    assert_reclamation_metrics(&runtime, [0, 1, 0, 0, 0, 0, 0]);
    assert_query_hit(&retired_lease, 5, "runtimeownerneedle", &claim);
    drop(retired_lease);

    let reclaimed = runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "encrypted-runtime-reclaim",
            &reclaim,
        )
        .unwrap();
    assert_eq!(reclaimed.transaction.commit_seq, 8);
    assert_eq!(reclaimed.reclaimed_generations, [3]);
    assert!(reclaimed.leased_generations.is_empty());
    assert_eq!(reclaimed.physical_pending, 0);
    assert!(reclaimed.quarantined_bytes > 0);
    assert_eq!(reclaimed.quarantine_purged, 0);
    assert_reclamation_metrics(&runtime, [1, 1, 1, reclaimed.quarantined_bytes, 0, 0, 0]);
    assert_eq!(generation_count(directory.path()), 1);
    let before_replay = key_activity(&provider);
    let replay_pressure = reserve_all_but_one(&transaction_memory);
    let replay = runtime
        .reclaim_index_generations(
            "system",
            "claim-fulltext",
            "encrypted-runtime-reclaim",
            &reclaim,
        )
        .unwrap();
    assert!(replay.transaction.idempotent_replay);
    assert_eq!(replay.transaction.trace_id, reclaimed.transaction.trace_id);
    assert_eq!(replay.reclaimed_generations, [3]);
    assert_eq!(replay.physical_pending, 0);
    assert_eq!(key_activity(&provider), before_replay);
    assert_reclamation_metrics(&runtime, [1, 1, 1, reclaimed.quarantined_bytes, 0, 0, 0]);
    drop(replay_pressure);
    assert_eq!(transaction_memory.usage().used, 0);
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));

    drop(runtime);
    assert_eq!(metadata_memory.usage().used, 0);
    assert!(index_memory.snapshot().memory.used > 0);
    assert_query_hit(&lease, 4, "runtimeownerneedle", &claim);
    drop(lease);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(load_memory.snapshot().memory.used, 0);
    assert_eq!(frame_memory.usage().used, 0);

    let reopened_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let reopened_replay = MemoryConsolidationMemory::new_replay(reopened_catalog.clone());
    let reopened = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &reopened_catalog, &reopened_replay),
    )
    .unwrap();
    assert_heads(&reopened, 8);
    let generations = reopened
        .state
        .catalog
        .index_catalog
        .records(&IndexId::parse("claim-fulltext").unwrap())
        .unwrap();
    assert_eq!(
        reopened
            .state
            .catalog
            .index_catalog
            .active(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap()
            .descriptor
            .generation,
        Generation(2)
    );
    assert!(generations.iter().any(|record| {
        record.descriptor.generation == Generation(3)
            && record.state == cognivium_index_catalog::LifecycleState::Reclaimed
            && record.reclaimed_at == Some(CommitSeq(8))
    }));
    assert_eq!(generation_count(directory.path()), 1);
}

#[test]
fn encrypted_database_runtime_commits_knowledge_and_synchronizes_active_index() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut seed = crate::engine::tests::input();
    seed.subject = "entity:encrypted-runtime-seed".into();
    seed.text = "encrypted runtime seed seedneedle".into();
    database
        .ingest("tenant-build", "encrypted-runtime-seed", seed)
        .unwrap();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);
    drop(database);

    let rejected_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let rejected_replay = MemoryConsolidationMemory::new_replay(rejected_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &rejected_catalog, &rejected_replay),
    )
    .unwrap();
    let rejected_index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let rejected_metadata = SharedMemoryBudget::new(64 * 1024);
    let rejected_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let rejected_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let rejected_transaction_memory = SharedMemoryBudget::new(1);
    let rejected = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &rejected_index_memory,
                metadata_memory: &rejected_metadata,
                paged_vector: &rejected_vector,
                paged_fulltext: &rejected_fulltext,
                learned_sparse: None,
            },
            rejected_transaction_memory.clone(),
        )
        .unwrap();
    assert!(
        rejected
            .ingest(
                "tenant-build",
                "encrypted-runtime-memory-rejected",
                crate::engine::tests::input(),
            )
            .is_err()
    );
    assert_eq!(rejected.heads().unwrap(), (1, 1, 1));
    assert_eq!(rejected_transaction_memory.usage().used, 0);
    drop(rejected);
    assert_eq!(rejected_index_memory.snapshot().memory.used, 0);
    assert_eq!(rejected_metadata.usage().used, 0);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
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
                transaction_memory.clone(),
            )
            .unwrap(),
    );
    assert!(
        runtime
            .ingest(
                "",
                "encrypted-runtime-invalid",
                crate::engine::tests::input()
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (1, 1, 1));

    let mut online_input = crate::engine::tests::input();
    online_input.subject = "entity:encrypted-runtime-online".into();
    online_input.text = "encrypted runtime online onlineingestneedle".into();
    let barrier = Arc::new(Barrier::new(3));
    let mut workers = Vec::new();
    for _ in 0..2 {
        let runtime = runtime.clone();
        let barrier = barrier.clone();
        let input = online_input.clone();
        workers.push(std::thread::spawn(move || {
            barrier.wait();
            runtime
                .ingest("tenant-build", "encrypted-runtime-online", input)
                .unwrap()
        }));
    }
    barrier.wait();
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    assert_eq!(responses[0].commit_seq, 2);
    assert_eq!(responses[0].trace_id, responses[1].trace_id);
    assert_eq!(responses[0].claim_ids, responses[1].claim_ids);
    let online_claim = responses[0].claim_ids[0].clone();
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(transaction_memory.usage().used, 0);
    let mut faulted_input = crate::engine::tests::input();
    faulted_input.subject = "entity:encrypted-runtime-faulted".into();
    faulted_input.text = "encrypted runtime faulted faultedneedle".into();
    assert!(
        runtime
            .ingest_with_fault(
                "tenant-build",
                "encrypted-runtime-faulted",
                faulted_input.clone(),
                CommitFault::AfterWalAppend,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (3, 2, 2));
    let metrics = runtime.metrics_snapshot().unwrap();
    assert!(!metrics.ready);
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (3, 2, 2)
    );
    assert!(
        runtime
            .ingest(
                "tenant-build",
                "encrypted-runtime-fenced",
                crate::engine::tests::input(),
            )
            .is_err()
    );
    drop(runtime);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(metadata_memory.usage().used, 0);

    let reopened_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let reopened_replay = MemoryConsolidationMemory::new_replay(reopened_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &reopened_catalog, &reopened_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));
    let faulted_replay = runtime
        .ingest("tenant-build", "encrypted-runtime-faulted", faulted_input)
        .unwrap();
    assert!(faulted_replay.idempotent_replay);
    assert_eq!(faulted_replay.commit_seq, 3);
    let before_replay = key_activity(&provider);
    let replay = runtime
        .ingest("tenant-build", "encrypted-runtime-online", online_input)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, responses[0].trace_id);
    assert_eq!(key_activity(&provider), before_replay);
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));

    let built = runtime
        .build_index_generation("system", "encrypted-runtime-ingest-build", &paged_request())
        .unwrap();
    assert_eq!(built.commit_seq, 4);
    let activated = runtime
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "encrypted-runtime-ingest-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(activated.commit_seq, 5);
    let mut synchronized_input = crate::engine::tests::input();
    synchronized_input.subject = "entity:encrypted-runtime-synchronized".into();
    synchronized_input.text = "encrypted runtime synchronized syncneedle".into();
    let synchronized = runtime
        .ingest(
            "tenant-build",
            "encrypted-runtime-synchronized",
            synchronized_input.clone(),
        )
        .unwrap();
    assert_eq!(synchronized.commit_seq, 6);
    assert_eq!(runtime.heads().unwrap(), (6, 6, 6));
    let synchronized_claim = synchronized.claim_ids[0].clone();
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 6, "onlineingestneedle", &online_claim);
    assert_query_hit(&lease, 6, "syncneedle", &synchronized_claim);
    let replay = runtime
        .ingest(
            "tenant-build",
            "encrypted-runtime-synchronized",
            synchronized_input,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, synchronized.trace_id);
    assert_eq!(runtime.heads().unwrap(), (6, 6, 6));
    let second_build = runtime
        .build_index_generation(
            "system",
            "encrypted-runtime-post-active-build",
            &paged_request(),
        )
        .unwrap();
    assert_eq!((second_build.commit_seq, second_build.version), (7, 3));
    let mut post_build_input = crate::engine::tests::input();
    post_build_input.subject = "entity:encrypted-runtime-post-build".into();
    post_build_input.text = "encrypted runtime post build postbuildneedle".into();
    let post_build = runtime
        .ingest(
            "tenant-build",
            "encrypted-runtime-post-build",
            post_build_input,
        )
        .unwrap();
    assert_eq!(post_build.commit_seq, 8);
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));
    assert_query_hit(&lease, 8, "postbuildneedle", &post_build.claim_ids[0]);
    drop(lease);
    drop(runtime);

    let final_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let final_replay = MemoryConsolidationMemory::new_replay(final_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &final_catalog, &final_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 8, "syncneedle", &synchronized_claim);
    assert_query_hit(&lease, 8, "postbuildneedle", &post_build.claim_ids[0]);
    drop(lease);
    drop(runtime);
    assert_eq!(transaction_memory.usage().used, 0);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(metadata_memory.usage().used, 0);
}

#[test]
fn encrypted_database_runtime_promotes_and_transitions_claims() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let mut review_input = crate::engine::tests::input();
    review_input.subject = "entity:encrypted-review".into();
    review_input.text = "encrypted review promotionneedlex".into();
    review_input.confidence = 0.1;
    let review = database
        .ingest("tenant-build", "encrypted-review", review_input)
        .unwrap();
    assert_eq!(review.status, ObservationStatus::ReviewRequired);
    assert!(review.claim_ids.is_empty());
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let mut config = DatabaseConfig::new(directory.path());
    config.history_directory_memory_hard_bytes = Some(15 * 1024);
    config.observation_quarantine = crate::engine::ObservationQuarantineConfig {
        review_ttl: Some(Duration::from_secs(1)),
        rejected_ttl: Some(Duration::from_secs(1)),
    };
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);
    drop(database);

    let constrained_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_replay = MemoryConsolidationMemory::new_replay(constrained_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &constrained_catalog, &constrained_replay),
    )
    .unwrap();
    let constrained_index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let constrained_metadata = SharedMemoryBudget::new(64 * 1024);
    let constrained_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let constrained_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let constrained_transaction = SharedMemoryBudget::new(1);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &constrained_index_memory,
                metadata_memory: &constrained_metadata,
                paged_vector: &constrained_vector,
                paged_fulltext: &constrained_fulltext,
                learned_sparse: None,
            },
            constrained_transaction.clone(),
        )
        .unwrap();
    let promotion = PromotionRequest {
        expected_commit_seq: 1,
        reviewer: "encrypted-reviewer".into(),
        reason: "review passed".into(),
    };
    assert!(
        runtime
            .promote(
                "tenant-build",
                &review.external_observation_id,
                "encrypted-promote",
                &promotion,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (1, 1, 1));
    assert_eq!(constrained_transaction.usage().used, 0);
    drop(runtime);
    assert_eq!(constrained_index_memory.snapshot().memory.used, 0);
    assert_eq!(constrained_metadata.usage().used, 0);

    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let built = runtime
        .build_index_generation("system", "encrypted-review-build", &paged_request())
        .unwrap();
    assert_eq!(built.commit_seq, 2);
    let activated = runtime
        .activate_index_generation(
            "system",
            "claim-fulltext",
            "encrypted-review-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(activated.commit_seq, 3);

    let invalid = PromotionRequest {
        expected_commit_seq: 1,
        reviewer: " ".into(),
        reason: "review passed".into(),
    };
    assert!(
        runtime
            .promote(
                "tenant-build",
                &review.external_observation_id,
                "encrypted-promote-invalid",
                &invalid,
            )
            .is_err()
    );
    let stale = PromotionRequest {
        expected_commit_seq: 2,
        ..promotion.clone()
    };
    assert!(
        runtime
            .promote(
                "tenant-build",
                &review.external_observation_id,
                "encrypted-promote-stale",
                &stale,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));

    let promoted = runtime
        .promote(
            "tenant-build",
            &review.external_observation_id,
            "encrypted-promote",
            &promotion,
        )
        .unwrap();
    assert_eq!(promoted.commit_seq, 4);
    assert_eq!(promoted.status, ObservationStatus::Committed);
    let claim_id = promoted.claim_ids[0].clone();
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 4, "promotionneedlex", &claim_id);
    let before_replay = key_activity(&provider);
    let replay = runtime
        .promote(
            "tenant-build",
            &review.external_observation_id,
            "encrypted-promote",
            &promotion,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, promoted.trace_id);
    assert_eq!(key_activity(&provider), before_replay);

    let stale_transition = ClaimTransitionRequest {
        expected_system_from: 3,
        new_status: ClaimStatus::Expired,
        superseded_by: None,
        actor: "encrypted-reviewer".into(),
        reason: "claim expired".into(),
    };
    assert!(
        runtime
            .transition_claim(
                "tenant-build",
                &claim_id,
                "encrypted-transition-stale",
                &stale_transition,
            )
            .is_err()
    );
    let invalid_transition = ClaimTransitionRequest {
        expected_system_from: 4,
        new_status: ClaimStatus::Verified,
        superseded_by: None,
        actor: "encrypted-reviewer".into(),
        reason: "illegal self transition".into(),
    };
    assert!(
        runtime
            .transition_claim(
                "tenant-build",
                &claim_id,
                "encrypted-transition-invalid",
                &invalid_transition,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (4, 4, 4));

    let transition = ClaimTransitionRequest {
        expected_system_from: 4,
        new_status: ClaimStatus::Expired,
        superseded_by: None,
        actor: "encrypted-reviewer".into(),
        reason: "claim expired".into(),
    };
    let transitioned = runtime
        .transition_claim(
            "tenant-build",
            &claim_id,
            "encrypted-transition",
            &transition,
        )
        .unwrap();
    assert_eq!(transitioned.commit_seq, 5);
    assert_eq!(runtime.heads().unwrap(), (5, 5, 5));
    assert_query_miss(&lease, 5, "promotionneedlex", &claim_id);
    let replay = runtime
        .transition_claim(
            "tenant-build",
            &claim_id,
            "encrypted-transition",
            &transition,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, transitioned.trace_id);
    let mut fenced_input = crate::engine::tests::input();
    fenced_input.subject = "entity:encrypted-fenced-replay".into();
    fenced_input.text = "encrypted fenced replay fencedreplayneedle".into();
    assert!(
        runtime
            .ingest_with_fault(
                "tenant-build",
                "encrypted-fenced-replay",
                fenced_input.clone(),
                CommitFault::AfterStateApply,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (6, 6, 6));
    assert!(
        runtime
            .ingest(
                "tenant-build",
                "encrypted-fenced-replay",
                fenced_input.clone(),
            )
            .is_err()
    );
    drop(lease);
    drop(runtime);

    let reopened_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let reopened_replay = MemoryConsolidationMemory::new_replay(reopened_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &reopened_catalog, &reopened_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (6, 6, 6));
    let fenced_replay = runtime
        .ingest("tenant-build", "encrypted-fenced-replay", fenced_input)
        .unwrap();
    assert!(fenced_replay.idempotent_replay);
    assert_eq!(fenced_replay.commit_seq, 6);
    let promotion_replay = runtime
        .promote(
            "tenant-build",
            &review.external_observation_id,
            "encrypted-promote",
            &promotion,
        )
        .unwrap();
    assert!(promotion_replay.idempotent_replay);
    assert_eq!(promotion_replay.trace_id, promoted.trace_id);
    let transition_replay = runtime
        .transition_claim(
            "tenant-build",
            &claim_id,
            "encrypted-transition",
            &transition,
        )
        .unwrap();
    assert!(transition_replay.idempotent_replay);
    assert_eq!(transition_replay.trace_id, transitioned.trace_id);
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_miss(&lease, 6, "promotionneedlex", &claim_id);
    assert_query_hit(&lease, 6, "fencedreplayneedle", &fenced_replay.claim_ids[0]);

    let mut batch_first_input = crate::engine::tests::input();
    batch_first_input.subject = "entity:encrypted-batch-first".into();
    batch_first_input.text = "encrypted batch first batchfirstneedle".into();
    let batch_first = runtime
        .ingest("tenant-build", "encrypted-batch-first", batch_first_input)
        .unwrap();
    assert_eq!(batch_first.commit_seq, 7);
    let mut batch_second_input = crate::engine::tests::input();
    batch_second_input.subject = "entity:encrypted-batch-second".into();
    batch_second_input.text = "encrypted batch second batchsecondneedle".into();
    let batch_second = runtime
        .ingest("tenant-build", "encrypted-batch-second", batch_second_input)
        .unwrap();
    assert_eq!(batch_second.commit_seq, 8);
    let first_claim = batch_first.claim_ids[0].clone();
    let second_claim = batch_second.claim_ids[0].clone();
    assert_query_hit(&lease, 8, "batchfirstneedle", &first_claim);
    assert_query_hit(&lease, 8, "batchsecondneedle", &second_claim);
    let duplicate_batch = ClaimBatchTransitionRequest {
        items: vec![
            ClaimBatchTransitionItem {
                claim_id: first_claim.clone(),
                expected_system_from: 7,
            },
            ClaimBatchTransitionItem {
                claim_id: first_claim.clone(),
                expected_system_from: 7,
            },
        ],
        new_status: ClaimStatus::Expired,
        actor: "encrypted-batch-reviewer".into(),
        reason: "batch expiry".into(),
    };
    assert!(
        runtime
            .transition_claims_batch(
                "tenant-build",
                "encrypted-batch-duplicate",
                &duplicate_batch,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));
    let batch_request = ClaimBatchTransitionRequest {
        items: vec![
            ClaimBatchTransitionItem {
                claim_id: second_claim.clone(),
                expected_system_from: 8,
            },
            ClaimBatchTransitionItem {
                claim_id: first_claim.clone(),
                expected_system_from: 7,
            },
        ],
        new_status: ClaimStatus::Expired,
        actor: "encrypted-batch-reviewer".into(),
        reason: "batch expiry".into(),
    };
    drop(lease);
    drop(runtime);

    let constrained_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_replay = MemoryConsolidationMemory::new_replay(constrained_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &constrained_catalog, &constrained_replay),
    )
    .unwrap();
    let constrained_transaction = SharedMemoryBudget::new(1);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            constrained_transaction.clone(),
        )
        .unwrap();
    assert!(
        runtime
            .transition_claims_batch("tenant-build", "encrypted-batch-transition", &batch_request,)
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));
    assert_eq!(constrained_transaction.usage().used, 0);
    drop(runtime);

    let mut constrained_history_config = config.clone();
    constrained_history_config.history_directory_memory_hard_bytes = Some(6 * 1024);
    let constrained_history_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_history_replay =
        MemoryConsolidationMemory::new_replay(constrained_history_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &constrained_history_config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(
            &constrained_history_config,
            &constrained_history_catalog,
            &constrained_history_replay,
        ),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let history_error = runtime
        .transition_claims_batch(
            "tenant-build",
            "encrypted-batch-history-rejected",
            &batch_request,
        )
        .unwrap_err();
    assert!(matches!(
        history_error,
        Error::Backpressure { ref code, .. } if code == "HISTORY_DIRECTORY_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), (8, 8, 8));
    assert_eq!(transaction_memory.usage().used, 0);
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(&lease, 8, "batchfirstneedle", &first_claim);
    assert_query_hit(&lease, 8, "batchsecondneedle", &second_claim);
    drop(lease);
    drop(runtime);

    let mut batch_commit_config = config.clone();
    batch_commit_config.history_directory_memory_hard_bytes = Some(7 * 1024);
    let commit_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let commit_replay = MemoryConsolidationMemory::new_replay(commit_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &batch_commit_config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&batch_commit_config, &commit_catalog, &commit_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let batch = runtime
        .transition_claims_batch("tenant-build", "encrypted-batch-transition", &batch_request)
        .unwrap();
    assert_eq!(batch.commit_seq, 9);
    assert_eq!(runtime.heads().unwrap(), (9, 9, 9));
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_miss(&lease, 9, "batchfirstneedle", &first_claim);
    assert_query_miss(&lease, 9, "batchsecondneedle", &second_claim);
    drop(lease);
    drop(runtime);

    let final_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let final_replay = MemoryConsolidationMemory::new_replay(final_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &final_catalog, &final_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (9, 9, 9));
    let before_replay = key_activity(&provider);
    let batch_replay = runtime
        .transition_claims_batch("tenant-build", "encrypted-batch-transition", &batch_request)
        .unwrap();
    assert!(batch_replay.idempotent_replay);
    assert_eq!(batch_replay.trace_id, batch.trace_id);
    assert_eq!(batch_replay.resource_id, batch.resource_id);
    assert_eq!(key_activity(&provider), before_replay);
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_miss(&lease, 9, "batchfirstneedle", &first_claim);
    assert_query_miss(&lease, 9, "batchsecondneedle", &second_claim);

    let mut contradiction_first_input = crate::engine::tests::input();
    contradiction_first_input.subject = "entity:encrypted-contradiction".into();
    contradiction_first_input.predicate = "state".into();
    contradiction_first_input.object = TypedValue::String("online".into());
    contradiction_first_input.text =
        "encrypted contradiction online contradictionfirstneedle".into();
    contradiction_first_input.evidence.artifact_uri = "urn:encrypted-contradiction:first".into();
    contradiction_first_input.evidence.content_hash = "sha256:encrypted-contradiction-first".into();
    let contradiction_first = runtime
        .ingest(
            "tenant-build",
            "encrypted-contradiction-first",
            contradiction_first_input,
        )
        .unwrap();
    assert_eq!(contradiction_first.commit_seq, 10);
    let mut contradiction_second_input = crate::engine::tests::input();
    contradiction_second_input.subject = "entity:encrypted-contradiction".into();
    contradiction_second_input.predicate = "state".into();
    contradiction_second_input.object = TypedValue::String("offline".into());
    contradiction_second_input.text =
        "encrypted contradiction offline contradictionsecondneedle".into();
    contradiction_second_input.evidence.artifact_uri = "urn:encrypted-contradiction:second".into();
    contradiction_second_input.evidence.content_hash =
        "sha256:encrypted-contradiction-second".into();
    let contradiction_second = runtime
        .ingest(
            "tenant-build",
            "encrypted-contradiction-second",
            contradiction_second_input,
        )
        .unwrap();
    assert_eq!(contradiction_second.commit_seq, 11);
    let contradiction_first_id = contradiction_first.claim_ids[0].clone();
    let contradiction_second_id = contradiction_second.claim_ids[0].clone();
    assert_query_hit(
        &lease,
        11,
        "contradictionfirstneedle",
        &contradiction_first_id,
    );
    assert_query_hit(
        &lease,
        11,
        "contradictionsecondneedle",
        &contradiction_second_id,
    );
    let first_current = runtime
        .claim_snapshot("tenant-build", &contradiction_first_id)
        .unwrap();
    let second_current = runtime
        .claim_snapshot("tenant-build", &contradiction_second_id)
        .unwrap();
    let first_evidence = first_current.evidence_ids[0].clone();
    let second_evidence = second_current.evidence_ids[0].clone();
    let open_request = OpenContradictionRequest {
        claims: [
            ContradictionClaimRef {
                claim_id: contradiction_second_id.clone(),
                expected_system_from: second_current.system_from,
            },
            ContradictionClaimRef {
                claim_id: contradiction_first_id.clone(),
                expected_system_from: first_current.system_from,
            },
        ],
        evidence_links: vec![
            ContradictionEvidenceLink {
                claim_id: contradiction_second_id.clone(),
                evidence_id: first_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: contradiction_first_id.clone(),
                evidence_id: first_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
            ContradictionEvidenceLink {
                claim_id: contradiction_first_id.clone(),
                evidence_id: second_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Refute,
            },
            ContradictionEvidenceLink {
                claim_id: contradiction_second_id.clone(),
                evidence_id: second_evidence.clone(),
                polarity: ContradictionEvidencePolarity::Support,
            },
        ],
        expected_relation_system_from: None,
        actor: "encrypted-contradiction-reviewer".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "independent encrypted sources disagree".into(),
    };
    let mut invalid_links = open_request.clone();
    invalid_links
        .evidence_links
        .iter_mut()
        .find(|link| {
            link.claim_id == contradiction_first_id
                && link.polarity == ContradictionEvidencePolarity::Support
        })
        .unwrap()
        .evidence_id = second_evidence.clone();
    assert!(
        runtime
            .open_contradiction(
                "tenant-build",
                "encrypted-contradiction-invalid-links",
                &invalid_links,
            )
            .is_err()
    );
    let mut stale_open = open_request.clone();
    stale_open.claims[0].expected_system_from -= 1;
    assert!(
        runtime
            .open_contradiction("tenant-build", "encrypted-contradiction-stale", &stale_open,)
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (11, 11, 11));

    let opened = runtime
        .open_contradiction(
            "tenant-build",
            "encrypted-contradiction-open",
            &open_request,
        )
        .unwrap();
    assert_eq!(opened.commit_seq, 12);
    assert_eq!(runtime.heads().unwrap(), (12, 12, 12));
    let relation = runtime
        .contradiction_snapshot("tenant-build", &opened.resource_id)
        .unwrap();
    assert_eq!(relation.status, ContradictionStatus::Open);
    let contradiction_page_request = ContradictionPageRequest {
        claim_id: contradiction_first_id.clone(),
        snapshot_seq: Some(12),
        include_resolved: false,
        after: None,
        max_rows: 1,
        max_materialized_bytes: 1024 * 1024,
        deadline_ms: 5_000,
    };
    let open_page = runtime
        .contradictions_for_claim("tenant-build", &contradiction_page_request)
        .unwrap();
    assert_eq!(open_page.snapshot_seq, 12);
    assert_eq!(open_page.relations.len(), 1);
    assert_eq!(open_page.relations[0].id, relation.id);
    assert!(open_page.next_after.is_some());
    assert_eq!(open_page.read.operation.source_errors, 0);
    assert!(transaction_memory.usage().used > 0);
    drop(open_page);
    assert_eq!(transaction_memory.usage().used, 0);
    assert_eq!(
        runtime
            .claim_snapshot("tenant-build", &contradiction_first_id)
            .unwrap()
            .status,
        ClaimStatus::Contested
    );
    assert_eq!(
        runtime
            .claim_snapshot("tenant-build", &contradiction_second_id)
            .unwrap()
            .status,
        ClaimStatus::Contested
    );
    assert_query_hit(
        &lease,
        12,
        "contradictionfirstneedle",
        &contradiction_first_id,
    );
    assert_query_hit(
        &lease,
        12,
        "contradictionsecondneedle",
        &contradiction_second_id,
    );
    let before_open_replay = key_activity(&provider);
    let open_replay = runtime
        .open_contradiction(
            "tenant-build",
            "encrypted-contradiction-open",
            &open_request,
        )
        .unwrap();
    assert!(open_replay.idempotent_replay);
    assert_eq!(open_replay.resource_id, opened.resource_id);
    assert_eq!(open_replay.trace_id, opened.trace_id);
    assert_eq!(key_activity(&provider), before_open_replay);

    let current_first = runtime
        .claim_snapshot("tenant-build", &contradiction_first_id)
        .unwrap();
    let current_second = runtime
        .claim_snapshot("tenant-build", &contradiction_second_id)
        .unwrap();
    let resolution = ContradictionResolution {
        kind: ContradictionResolutionKind::DominantClaim,
        dominant_claim_id: Some(contradiction_first_id.clone()),
        resolver: ContradictionResolver {
            kind: ContradictionResolverKind::Reviewer,
            id: "encrypted-contradiction-reviewer".into(),
            version: None,
        },
        reason_code: "SOURCE_AUTHORITY".into(),
        reason: "first encrypted source is authoritative".into(),
    };
    let resolve_request = ResolveContradictionRequest {
        expected_relation_system_from: relation.system_from,
        claims: [
            ContradictionClaimRef {
                claim_id: contradiction_second_id.clone(),
                expected_system_from: current_second.system_from,
            },
            ContradictionClaimRef {
                claim_id: contradiction_first_id.clone(),
                expected_system_from: current_first.system_from,
            },
        ],
        resolution,
    };
    let mut stale_resolve = resolve_request.clone();
    stale_resolve.expected_relation_system_from -= 1;
    assert!(
        runtime
            .resolve_contradiction(
                "tenant-build",
                &relation.id,
                "encrypted-contradiction-resolve-stale",
                &stale_resolve,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (12, 12, 12));
    let resolved = runtime
        .resolve_contradiction(
            "tenant-build",
            &relation.id,
            "encrypted-contradiction-resolve",
            &resolve_request,
        )
        .unwrap();
    assert_eq!(resolved.commit_seq, 13);
    assert_eq!(runtime.heads().unwrap(), (13, 13, 13));
    assert_eq!(
        runtime
            .contradiction_snapshot("tenant-build", &relation.id)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
    assert_eq!(
        runtime
            .claim_snapshot("tenant-build", &contradiction_first_id)
            .unwrap()
            .status,
        ClaimStatus::Verified
    );
    assert_eq!(
        runtime
            .claim_snapshot("tenant-build", &contradiction_second_id)
            .unwrap()
            .status,
        ClaimStatus::Rejected
    );
    assert_query_hit(
        &lease,
        13,
        "contradictionfirstneedle",
        &contradiction_first_id,
    );
    assert_query_miss(
        &lease,
        13,
        "contradictionsecondneedle",
        &contradiction_second_id,
    );
    let before_resolve_replay = key_activity(&provider);
    let resolve_replay = runtime
        .resolve_contradiction(
            "tenant-build",
            &relation.id,
            "encrypted-contradiction-resolve",
            &resolve_request,
        )
        .unwrap();
    assert!(resolve_replay.idempotent_replay);
    assert_eq!(resolve_replay.resource_id, resolved.resource_id);
    assert_eq!(resolve_replay.trace_id, resolved.trace_id);
    assert_eq!(key_activity(&provider), before_resolve_replay);
    assert_eq!(
        runtime
            .contradiction_relation("tenant-build", &relation.id, Some(12))
            .unwrap()
            .status,
        ContradictionStatus::Open
    );
    assert_eq!(
        runtime
            .contradiction_relation("tenant-build", &relation.id, None)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
    assert!(matches!(
        runtime.contradiction_relation("tenant-other", &relation.id, None),
        Err(Error::NotFound)
    ));
    let historical_open = runtime
        .contradictions_for_claim("tenant-build", &contradiction_page_request)
        .unwrap();
    assert_eq!(historical_open.snapshot_seq, 12);
    assert_eq!(historical_open.relations.len(), 1);
    assert_eq!(
        historical_open.relations[0].status,
        ContradictionStatus::Open
    );
    drop(historical_open);
    let current_filtered = runtime
        .contradictions_for_claim(
            "tenant-build",
            &ContradictionPageRequest {
                snapshot_seq: None,
                ..contradiction_page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(current_filtered.snapshot_seq, 13);
    assert!(current_filtered.relations.is_empty());
    drop(current_filtered);
    let current_resolved = runtime
        .contradictions_for_claim(
            "tenant-build",
            &ContradictionPageRequest {
                snapshot_seq: None,
                include_resolved: true,
                ..contradiction_page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(current_resolved.relations.len(), 1);
    assert_eq!(
        current_resolved.relations[0].status,
        ContradictionStatus::Resolved
    );
    drop(current_resolved);
    let other_tenant = runtime
        .contradictions_for_claim(
            "tenant-other",
            &ContradictionPageRequest {
                snapshot_seq: None,
                ..contradiction_page_request.clone()
            },
        )
        .unwrap();
    assert!(other_tenant.relations.is_empty());
    drop(other_tenant);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(lease);
    drop(runtime);

    let constrained_query_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_query_replay =
        MemoryConsolidationMemory::new_replay(constrained_query_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(
            &config,
            &constrained_query_catalog,
            &constrained_query_replay,
        ),
    )
    .unwrap();
    let constrained_query_memory = SharedMemoryBudget::new(1);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            constrained_query_memory.clone(),
        )
        .unwrap();
    let before_query_memory_rejection = key_activity(&provider);
    let query_memory_error = runtime
        .contradictions_for_claim("tenant-build", &contradiction_page_request)
        .unwrap_err();
    assert!(matches!(
        query_memory_error,
        Error::Backpressure { ref code, .. } if code == "CONTRADICTION_QUERY_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), (13, 13, 13));
    assert_eq!(key_activity(&provider), before_query_memory_rejection);
    assert_eq!(constrained_query_memory.usage().used, 0);
    drop(runtime);

    let contradiction_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let contradiction_replay = MemoryConsolidationMemory::new_replay(contradiction_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &contradiction_catalog, &contradiction_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (13, 13, 13));
    let before_reopen_replay = key_activity(&provider);
    let reopened_page = runtime
        .contradictions_for_claim(
            "tenant-build",
            &ContradictionPageRequest {
                snapshot_seq: None,
                include_resolved: true,
                ..contradiction_page_request.clone()
            },
        )
        .unwrap();
    assert_eq!(reopened_page.snapshot_seq, 13);
    assert_eq!(reopened_page.relations.len(), 1);
    assert_eq!(
        reopened_page.relations[0].status,
        ContradictionStatus::Resolved
    );
    drop(reopened_page);
    assert_eq!(
        runtime
            .contradiction_relation("tenant-build", &relation.id, Some(12))
            .unwrap()
            .status,
        ContradictionStatus::Open
    );
    let reopened_open = runtime
        .open_contradiction(
            "tenant-build",
            "encrypted-contradiction-open",
            &open_request,
        )
        .unwrap();
    let reopened_resolve = runtime
        .resolve_contradiction(
            "tenant-build",
            &relation.id,
            "encrypted-contradiction-resolve",
            &resolve_request,
        )
        .unwrap();
    assert!(reopened_open.idempotent_replay);
    assert!(reopened_resolve.idempotent_replay);
    assert_eq!(reopened_open.trace_id, opened.trace_id);
    assert_eq!(reopened_resolve.trace_id, resolved.trace_id);
    assert_eq!(key_activity(&provider), before_reopen_replay);
    assert_eq!(
        runtime
            .contradiction_snapshot("tenant-build", &relation.id)
            .unwrap()
            .status,
        ContradictionStatus::Resolved
    );
    let lease = runtime.index_lease("claim-fulltext").unwrap();
    assert_query_hit(
        &lease,
        13,
        "contradictionfirstneedle",
        &contradiction_first_id,
    );
    assert_query_miss(
        &lease,
        13,
        "contradictionsecondneedle",
        &contradiction_second_id,
    );
    drop(lease);

    let clock = crate::engine::test_clock::ClockGuard::install(crate::engine::now_millis());
    let mut expiry_review_input = crate::engine::tests::input();
    expiry_review_input.subject = "entity:encrypted-expiry-review".into();
    expiry_review_input.text = "encrypted expiry review".into();
    expiry_review_input.confidence = 0.1;
    let expiry_review = runtime
        .ingest(
            "tenant-build",
            "encrypted-expiry-review",
            expiry_review_input,
        )
        .unwrap();
    assert_eq!(expiry_review.commit_seq, 14);
    assert_eq!(expiry_review.status, ObservationStatus::ReviewRequired);
    let mut expiry_rejected_input = crate::engine::tests::input();
    expiry_rejected_input.subject = "entity:encrypted-expiry-rejected".into();
    expiry_rejected_input.text = "encrypted expiry rejected".into();
    expiry_rejected_input.valid_to = Some(0);
    let expiry_rejected = runtime
        .ingest(
            "tenant-build",
            "encrypted-expiry-rejected",
            expiry_rejected_input,
        )
        .unwrap();
    assert_eq!(expiry_rejected.commit_seq, 15);
    assert_eq!(expiry_rejected.status, ObservationStatus::Rejected);
    let review_observation = runtime
        .observation_snapshot("tenant-build", &expiry_review.external_observation_id)
        .unwrap();
    let rejected_observation = runtime
        .observation_snapshot("tenant-build", &expiry_rejected.external_observation_id)
        .unwrap();
    let mut expiry_transitions = [&review_observation, &rejected_observation]
        .into_iter()
        .map(|observation| ObservationExpiryTransition {
            observation_id: observation.id.clone(),
            expected_commit_seq: observation.commit_seq,
            expected_status: observation.status,
            expected_expires_at: observation.quarantine.as_ref().unwrap().expires_at,
            expected_policy_version: observation.quarantine.as_ref().unwrap().policy_version,
        })
        .collect::<Vec<_>>();
    expiry_transitions.sort_by(|left, right| left.observation_id.cmp(&right.observation_id));
    let expiry_cutoff = expiry_transitions
        .iter()
        .map(|transition| transition.expected_expires_at)
        .max()
        .unwrap();
    clock.advance_to(expiry_cutoff);
    let mut stale_expiry = expiry_transitions.clone();
    stale_expiry[1].expected_commit_seq += 1;
    assert!(
        runtime
            .expire_observation_batch("tenant-build", expiry_cutoff, &stale_expiry)
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (15, 15, 15));
    assert_eq!(
        runtime
            .observation_snapshot("tenant-build", &expiry_review.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::ReviewRequired
    );
    assert_eq!(
        runtime
            .observation_snapshot("tenant-build", &expiry_rejected.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::Rejected
    );
    runtime.verify_observation_schedule().unwrap();
    let expired = runtime
        .expire_observation_batch("tenant-build", expiry_cutoff, &expiry_transitions)
        .unwrap();
    assert_eq!(expired.commit_seq, 16);
    assert_eq!(runtime.heads().unwrap(), (16, 16, 16));
    for observation_id in [
        &expiry_review.external_observation_id,
        &expiry_rejected.external_observation_id,
    ] {
        let observation = runtime
            .observation_snapshot("tenant-build", observation_id)
            .unwrap();
        assert_eq!(observation.status, ObservationStatus::Expired);
        assert!(observation.quarantine.is_none());
    }
    runtime.verify_observation_schedule().unwrap();
    let before_expiry_replay = key_activity(&provider);
    let expiry_replay = runtime
        .expire_observation_batch("tenant-build", expiry_cutoff, &expiry_transitions)
        .unwrap();
    assert!(expiry_replay.idempotent_replay);
    assert_eq!(expiry_replay.resource_id, expired.resource_id);
    assert_eq!(expiry_replay.trace_id, expired.trace_id);
    assert_eq!(key_activity(&provider), before_expiry_replay);
    drop(runtime);

    let expiry_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let expiry_replay_memory = MemoryConsolidationMemory::new_replay(expiry_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &expiry_catalog, &expiry_replay_memory),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (16, 16, 16));
    let before_reopen_expiry_replay = key_activity(&provider);
    let reopened_expiry = runtime
        .expire_observation_batch("tenant-build", expiry_cutoff, &expiry_transitions)
        .unwrap();
    assert!(reopened_expiry.idempotent_replay);
    assert_eq!(reopened_expiry.resource_id, expired.resource_id);
    assert_eq!(reopened_expiry.trace_id, expired.trace_id);
    assert_eq!(key_activity(&provider), before_reopen_expiry_replay);
    runtime.verify_observation_schedule().unwrap();
    for observation_id in [
        &expiry_review.external_observation_id,
        &expiry_rejected.external_observation_id,
    ] {
        assert_eq!(
            runtime
                .observation_snapshot("tenant-build", observation_id)
                .unwrap()
                .status,
            ObservationStatus::Expired
        );
    }

    let mut reaper_first_input = crate::engine::tests::input();
    reaper_first_input.subject = "entity:encrypted-reaper-first".into();
    reaper_first_input.text = "encrypted reaper first".into();
    reaper_first_input.confidence = 0.1;
    let reaper_first = runtime
        .ingest("tenant-build", "encrypted-reaper-first", reaper_first_input)
        .unwrap();
    assert_eq!(reaper_first.commit_seq, 17);
    let mut reaper_second_input = crate::engine::tests::input();
    reaper_second_input.subject = "entity:encrypted-reaper-second".into();
    reaper_second_input.text = "encrypted reaper second".into();
    reaper_second_input.valid_to = Some(0);
    let reaper_second = runtime
        .ingest(
            "tenant-build",
            "encrypted-reaper-second",
            reaper_second_input,
        )
        .unwrap();
    assert_eq!(reaper_second.commit_seq, 18);
    let mut reaper_other_input = crate::engine::tests::input();
    reaper_other_input.subject = "entity:encrypted-reaper-other".into();
    reaper_other_input.text = "encrypted reaper other tenant".into();
    reaper_other_input.confidence = 0.1;
    let reaper_other = runtime
        .ingest("tenant-other", "encrypted-reaper-other", reaper_other_input)
        .unwrap();
    assert_eq!(reaper_other.commit_seq, 19);
    let reaper_cutoff = [
        &reaper_first.external_observation_id,
        &reaper_second.external_observation_id,
        &reaper_other.external_observation_id,
    ]
    .into_iter()
    .map(|observation_id| {
        let tenant = if observation_id == &reaper_other.external_observation_id {
            "tenant-other"
        } else {
            "tenant-build"
        };
        runtime
            .observation_snapshot(tenant, observation_id)
            .unwrap()
            .quarantine
            .unwrap()
            .expires_at
    })
    .max()
    .unwrap();
    clock.advance_to(reaper_cutoff);
    drop(runtime);

    let constrained_reaper_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_reaper_replay =
        MemoryConsolidationMemory::new_replay(constrained_reaper_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(
            &config,
            &constrained_reaper_catalog,
            &constrained_reaper_replay,
        ),
    )
    .unwrap();
    let constrained_reaper_memory = SharedMemoryBudget::new(1);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            constrained_reaper_memory.clone(),
        )
        .unwrap();
    let page_request = ObservationQuarantineReapRequest {
        cutoff: Some(reaper_cutoff),
        max_items: 1,
        deadline_ms: 60_000,
        ..ObservationQuarantineReapRequest::default()
    };
    let before_reaper_memory_rejection = key_activity(&provider);
    let memory_error = runtime
        .reap_expired_observations("tenant-build", &page_request)
        .unwrap_err();
    assert!(matches!(
        memory_error,
        Error::Backpressure { ref code, .. } if code == "OBSERVATION_EXPIRY_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), (19, 19, 19));
    assert_eq!(key_activity(&provider), before_reaper_memory_rejection);
    assert_eq!(constrained_reaper_memory.usage().used, 0);
    drop(runtime);

    let reaper_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let reaper_replay = MemoryConsolidationMemory::new_replay(reaper_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &reaper_catalog, &reaper_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let first_page = runtime
        .reap_expired_observations("tenant-build", &page_request)
        .unwrap();
    assert_eq!(first_page.authority_head, 19);
    assert_eq!(first_page.scanned, 1);
    assert_eq!(first_page.reaped, 1);
    assert_eq!(first_page.concurrent_skips, 0);
    assert_eq!(first_page.last_commit_seq, Some(20));
    assert!(first_page.next_after.is_some());
    assert_eq!(first_page.read.operation.source_errors, 0);
    assert_eq!(first_page.read.work.payload_errors, 0);
    assert_eq!(first_page.read.work.payload_materializations, 0);
    assert_eq!(runtime.heads().unwrap(), (20, 20, 20));
    assert_eq!(transaction_memory.usage().used, 0);
    let second_request = ObservationQuarantineReapRequest {
        after: first_page.next_after,
        ..page_request.clone()
    };
    let second_page = runtime
        .reap_expired_observations("tenant-build", &second_request)
        .unwrap();
    assert_eq!(second_page.authority_head, 20);
    assert_eq!(second_page.scanned, 1);
    assert_eq!(second_page.reaped, 1);
    assert_eq!(second_page.concurrent_skips, 0);
    assert_eq!(second_page.last_commit_seq, Some(21));
    assert!(second_page.next_after.is_none());
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(transaction_memory.usage().used, 0);
    for observation_id in [
        &reaper_first.external_observation_id,
        &reaper_second.external_observation_id,
    ] {
        assert_eq!(
            runtime
                .observation_snapshot("tenant-build", observation_id)
                .unwrap()
                .status,
            ObservationStatus::Expired
        );
    }
    assert_eq!(
        runtime
            .observation_snapshot("tenant-other", &reaper_other.external_observation_id)
            .unwrap()
            .status,
        ObservationStatus::ReviewRequired
    );
    runtime.verify_observation_schedule().unwrap();
    let empty = runtime
        .reap_expired_observations("tenant-build", &page_request)
        .unwrap();
    assert_eq!(empty.authority_head, 21);
    assert_eq!(empty.scanned, 0);
    assert_eq!(empty.reaped, 0);
    assert_eq!(empty.last_commit_seq, None);
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    drop(runtime);

    let (context_request, shape_request, ontology_request, projection_request) =
        encrypted_semantic_schema_requests();
    let constrained_context_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let constrained_context_replay =
        MemoryConsolidationMemory::new_replay(constrained_context_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(
            &config,
            &constrained_context_catalog,
            &constrained_context_replay,
        ),
    )
    .unwrap();
    let constrained_context_memory = SharedMemoryBudget::new(1);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            constrained_context_memory.clone(),
        )
        .unwrap();
    let before_context_memory_rejection = key_activity(&provider);
    let context_memory_error = runtime
        .register_context(
            "tenant-build",
            "encrypted-context-register",
            &context_request,
        )
        .unwrap_err();
    assert!(matches!(context_memory_error, Error::Backpressure { .. }));
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_context_memory_rejection);
    assert_eq!(constrained_context_memory.usage().used, 0);
    let shape_memory_error = runtime
        .register_shape_set("tenant-build", "encrypted-shape-register", &shape_request)
        .unwrap_err();
    assert!(matches!(shape_memory_error, Error::Backpressure { .. }));
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_context_memory_rejection);
    assert_eq!(constrained_context_memory.usage().used, 0);
    let ontology_memory_error = runtime
        .register_ontology(
            "tenant-build",
            "encrypted-ontology-register",
            &ontology_request,
        )
        .unwrap_err();
    assert!(matches!(ontology_memory_error, Error::Backpressure { .. }));
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_context_memory_rejection);
    assert_eq!(constrained_context_memory.usage().used, 0);
    let projection_memory_error = runtime
        .register_projection_set(
            "tenant-build",
            "encrypted-projection-register",
            &projection_request,
        )
        .unwrap_err();
    assert!(matches!(
        projection_memory_error,
        Error::Backpressure { .. }
    ));
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_context_memory_rejection);
    assert_eq!(constrained_context_memory.usage().used, 0);
    drop(runtime);

    let final_reaper_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let final_reaper_replay = MemoryConsolidationMemory::new_replay(final_reaper_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &final_reaper_catalog, &final_reaper_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let before_empty_reopen = key_activity(&provider);
    let empty_reopen = runtime
        .reap_expired_observations("tenant-build", &page_request)
        .unwrap();
    assert_eq!(empty_reopen.authority_head, 21);
    assert_eq!(empty_reopen.scanned, 0);
    assert_eq!(empty_reopen.reaped, 0);
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_empty_reopen);
    runtime.verify_observation_schedule().unwrap();

    let remote_context = ContextRegistrationRequest {
        context_id: "urn:cognivium:context:remote".into(),
        document: serde_json::json!({"@context": "https://remote.example/context"}),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .register_context("tenant-build", "encrypted-context-remote", &remote_context)
            .is_err()
    );
    let protected_context = ContextRegistrationRequest {
        context_id: "urn:cognivium:context:protected".into(),
        document: serde_json::json!({
            "@context": {"tenant_id": "https://schema.example/tenant"}
        }),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .register_context(
                "tenant-build",
                "encrypted-context-protected",
                &protected_context,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    let catalog_pressure = reserve_all_but_one(&final_reaper_catalog);
    let before_catalog_rejection = key_activity(&provider);
    let catalog_error = runtime
        .register_context(
            "tenant-build",
            "encrypted-context-register",
            &context_request,
        )
        .unwrap_err();
    assert!(matches!(
        catalog_error,
        Error::Backpressure { ref code, .. } if code == "SEMANTIC_CATALOG_MEMORY"
    ));
    assert_eq!(runtime.heads().unwrap(), (21, 21, 21));
    assert_eq!(key_activity(&provider), before_catalog_rejection);
    assert_eq!(transaction_memory.usage().used, 0);
    drop(catalog_pressure);
    let registered = runtime
        .register_context(
            "tenant-build",
            "encrypted-context-register",
            &context_request,
        )
        .unwrap();
    assert_eq!(registered.commit_seq, 22);
    assert!(registered.resource_id.starts_with("blake3:"));
    assert_eq!(runtime.heads().unwrap(), (22, 22, 22));
    let context_state_memory = runtime
        .context_state_memory(
            "tenant-build",
            &registered.resource_id,
            &context_request.context_id,
        )
        .unwrap();
    assert!(context_state_memory.0 > 0);
    assert!(context_state_memory.1 > 0);
    let before_context_replay = key_activity(&provider);
    let transaction_pressure = reserve_all_but_one(&transaction_memory);
    let context_replay = runtime
        .register_context(
            "tenant-build",
            "encrypted-context-register",
            &context_request,
        )
        .unwrap();
    assert!(context_replay.idempotent_replay);
    assert_eq!(context_replay.resource_id, registered.resource_id);
    assert_eq!(context_replay.trace_id, registered.trace_id);
    assert_eq!(key_activity(&provider), before_context_replay);
    drop(transaction_pressure);
    assert_eq!(transaction_memory.usage().used, 0);

    let mut contextual = crate::engine::tests::input();
    contextual.subject = "entity:encrypted-contextual".into();
    contextual.text = "encrypted registered context contextualneedle".into();
    contextual.confidence = 0.1;
    contextual.context_hash = Some(registered.resource_id.clone());
    let contextual_ingest = runtime
        .ingest(
            "tenant-build",
            "encrypted-contextual-ingest",
            contextual.clone(),
        )
        .unwrap();
    assert_eq!(contextual_ingest.commit_seq, 23);
    assert_eq!(contextual_ingest.status, ObservationStatus::ReviewRequired);
    let cross_tenant = runtime
        .ingest(
            "tenant-other",
            "encrypted-contextual-cross-tenant",
            contextual,
        )
        .unwrap();
    assert_eq!(cross_tenant.commit_seq, 24);
    assert_eq!(cross_tenant.status, ObservationStatus::Rejected);
    assert_eq!(runtime.heads().unwrap(), (24, 24, 24));
    let invalid_shape = ShapeSetRegistrationRequest {
        shape_set_id: "encrypted-invalid-shape".into(),
        document: serde_json::json!({"shapes": []}),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .register_shape_set("tenant-build", "encrypted-shape-invalid", &invalid_shape,)
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (24, 24, 24));
    let (registered_shape, shape_state_memory) = register_shape_set_with_catalog_boundaries(
        &runtime,
        &provider,
        &final_reaper_catalog,
        &transaction_memory,
        &shape_request,
    );
    let shape = runtime
        .shape_set_snapshot("tenant-build", &shape_request.shape_set_id, 1)
        .unwrap();
    assert_eq!(shape.generation, 1);
    assert!(!shape.active);
    assert_eq!(shape.content_hash, shape.compiled_digest);
    assert_eq!(runtime.heads().unwrap(), (25, 25, 25));
    let (shape_activation, activated, active_shape_state_memory) =
        activate_shape_set_with_catalog_boundaries(
            &runtime,
            &provider,
            &final_reaper_catalog,
            &transaction_memory,
            &shape_request.shape_set_id,
        );
    let activated_shape = runtime
        .shape_set_snapshot("tenant-build", &shape_request.shape_set_id, 1)
        .unwrap();
    assert!(activated_shape.active);
    assert_eq!(
        runtime
            .active_shape_set_generation("tenant-build", &shape_request.shape_set_id)
            .unwrap(),
        Some(1)
    );
    assert_eq!(runtime.heads().unwrap(), (26, 26, 26));
    let cyclic_ontology = OntologyRegistrationRequest {
        ontology_id: "encrypted-cycle".into(),
        document: serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:A", "object": "urn:B"},
            {"kind": "subclass", "subject": "urn:B", "object": "urn:A"}
        ]}),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert!(
        runtime
            .register_ontology("tenant-build", "encrypted-ontology-cycle", &cyclic_ontology,)
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (26, 26, 26));
    let (registered_ontology, ontology_state_memory) = register_ontology_with_catalog_boundaries(
        &runtime,
        &provider,
        &final_reaper_catalog,
        &transaction_memory,
        &ontology_request,
    );
    let ontology = runtime
        .ontology_snapshot("tenant-build", &ontology_request.ontology_id, 1)
        .unwrap();
    assert_eq!(ontology.generation, 1);
    assert!(!ontology.active);
    assert_eq!(ontology.content_hash, ontology.compiled_digest);
    assert_eq!(runtime.heads().unwrap(), (27, 27, 27));
    let (ontology_activation, activated_ontology, active_ontology_state_memory) =
        activate_ontology_with_catalog_boundaries(
            &runtime,
            &provider,
            &final_reaper_catalog,
            &transaction_memory,
            &ontology_request.ontology_id,
        );
    assert_eq!(activated_ontology.commit_seq, 28);
    let active_ontology = runtime
        .ontology_snapshot("tenant-build", &ontology_request.ontology_id, 1)
        .unwrap();
    assert!(active_ontology.active);
    assert_eq!(
        runtime
            .active_ontology_generation("tenant-build", &ontology_request.ontology_id)
            .unwrap(),
        Some(1)
    );
    assert_eq!(runtime.heads().unwrap(), (28, 28, 28));
    let mut invalid_projection = projection_request.clone();
    invalid_projection.document = serde_json::json!({"rules": [{
        "rule_id": "missing-fields",
        "target_kind": "entity",
        "fields": []
    }]});
    assert!(
        runtime
            .register_projection_set(
                "tenant-build",
                "encrypted-projection-invalid",
                &invalid_projection,
            )
            .is_err()
    );
    assert_eq!(runtime.heads().unwrap(), (28, 28, 28));
    let (registered_projection, projection_state_memory) =
        register_projection_set_with_catalog_boundaries(
            &runtime,
            &provider,
            &final_reaper_catalog,
            &transaction_memory,
            &projection_request,
        );
    assert_eq!(registered_projection.commit_seq, 29);
    assert_eq!(
        registered_projection.resource_id,
        projection_request.projection_set_id
    );
    let projection = runtime
        .projection_set_snapshot("tenant-build", &projection_request.projection_set_id, 1)
        .unwrap();
    assert_eq!(projection.status, ProjectionGenerationStatus::Registered);
    assert_eq!(projection.content_hash, projection.compiled_digest);
    assert_eq!(projection.build_snapshot, None);
    assert_eq!(projection.row_count, 0);
    assert_eq!(projection.failure_count, 0);
    assert_eq!(projection.result_digest, None);
    assert_eq!(runtime.heads().unwrap(), (29, 29, 29));
    drop(runtime);

    let context_reopen_catalog =
        SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let context_reopen_replay =
        MemoryConsolidationMemory::new_replay(context_reopen_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &context_reopen_catalog, &context_reopen_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (29, 29, 29));
    let before_context_reopen_replay = key_activity(&provider);
    let reopened_context = runtime
        .register_context(
            "tenant-build",
            "encrypted-context-register",
            &context_request,
        )
        .unwrap();
    assert!(reopened_context.idempotent_replay);
    assert_eq!(reopened_context.resource_id, registered.resource_id);
    assert_eq!(reopened_context.trace_id, registered.trace_id);
    assert_eq!(
        runtime
            .context_state_memory(
                "tenant-build",
                &registered.resource_id,
                &context_request.context_id,
            )
            .unwrap(),
        context_state_memory
    );
    let reopened_shape = runtime
        .register_shape_set("tenant-build", "encrypted-shape-register", &shape_request)
        .unwrap();
    assert!(reopened_shape.idempotent_replay);
    assert_eq!(reopened_shape.resource_id, registered_shape.resource_id);
    assert_eq!(reopened_shape.trace_id, registered_shape.trace_id);
    assert_eq!(
        runtime
            .shape_set_state_memory("tenant-build", &shape_request.shape_set_id, 1)
            .unwrap(),
        shape_state_memory
    );
    let reopened_activation = runtime
        .activate_shape_set(
            "tenant-build",
            &shape_request.shape_set_id,
            "encrypted-shape-activate",
            &shape_activation,
        )
        .unwrap();
    assert!(reopened_activation.idempotent_replay);
    assert_eq!(reopened_activation.resource_id, activated.resource_id);
    assert_eq!(reopened_activation.trace_id, activated.trace_id);
    assert_eq!(
        runtime
            .shape_set_active_state_memory("tenant-build", &shape_request.shape_set_id)
            .unwrap(),
        active_shape_state_memory
    );
    let reopened_shape_record = runtime
        .shape_set_snapshot("tenant-build", &shape_request.shape_set_id, 1)
        .unwrap();
    assert_eq!(
        reopened_shape_record.content_hash,
        activated_shape.content_hash
    );
    assert_eq!(reopened_shape_record.document, activated_shape.document);
    assert_eq!(reopened_shape_record.generation, activated_shape.generation);
    assert!(reopened_shape_record.active);
    assert_eq!(
        runtime
            .active_shape_set_generation("tenant-build", &shape_request.shape_set_id)
            .unwrap(),
        Some(1)
    );
    let reopened_ontology = runtime
        .register_ontology(
            "tenant-build",
            "encrypted-ontology-register",
            &ontology_request,
        )
        .unwrap();
    assert!(reopened_ontology.idempotent_replay);
    assert_eq!(
        reopened_ontology.resource_id,
        registered_ontology.resource_id
    );
    assert_eq!(reopened_ontology.trace_id, registered_ontology.trace_id);
    assert_eq!(
        runtime
            .ontology_state_memory("tenant-build", &ontology_request.ontology_id, 1)
            .unwrap(),
        ontology_state_memory
    );
    let reopened_ontology_activation = runtime
        .activate_ontology(
            "tenant-build",
            &ontology_request.ontology_id,
            "encrypted-ontology-activate",
            &ontology_activation,
        )
        .unwrap();
    assert!(reopened_ontology_activation.idempotent_replay);
    assert_eq!(
        reopened_ontology_activation.resource_id,
        activated_ontology.resource_id
    );
    assert_eq!(
        reopened_ontology_activation.trace_id,
        activated_ontology.trace_id
    );
    let reopened_ontology_record = runtime
        .ontology_snapshot("tenant-build", &ontology_request.ontology_id, 1)
        .unwrap();
    assert_eq!(reopened_ontology_record.content_hash, ontology.content_hash);
    assert_eq!(reopened_ontology_record.document, ontology.document);
    assert_eq!(reopened_ontology_record.generation, 1);
    assert!(reopened_ontology_record.active);
    assert_eq!(
        runtime
            .active_ontology_generation("tenant-build", &ontology_request.ontology_id)
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        runtime
            .ontology_active_state_memory("tenant-build", &ontology_request.ontology_id)
            .unwrap(),
        active_ontology_state_memory
    );
    let reopened_projection = runtime
        .register_projection_set(
            "tenant-build",
            "encrypted-projection-register",
            &projection_request,
        )
        .unwrap();
    assert!(reopened_projection.idempotent_replay);
    assert_eq!(
        reopened_projection.resource_id,
        registered_projection.resource_id
    );
    assert_eq!(reopened_projection.trace_id, registered_projection.trace_id);
    assert_eq!(
        runtime
            .projection_set_state_memory("tenant-build", &projection_request.projection_set_id, 1,)
            .unwrap(),
        projection_state_memory
    );
    let reopened_projection_record = runtime
        .projection_set_snapshot("tenant-build", &projection_request.projection_set_id, 1)
        .unwrap();
    assert_eq!(reopened_projection_record.document, projection.document);
    assert_eq!(
        reopened_projection_record.content_hash,
        projection.content_hash
    );
    assert_eq!(
        reopened_projection_record.status,
        ProjectionGenerationStatus::Registered
    );
    assert_eq!(key_activity(&provider), before_context_reopen_replay);
    let projection_build_request = ProjectionSetBuildRequest {
        generation: 1,
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 30_000,
    };
    let built_projection = runtime
        .build_projection_set(
            "tenant-build",
            &projection_request.projection_set_id,
            "encrypted-projection-build",
            &projection_build_request,
        )
        .unwrap();
    assert_eq!(built_projection.commit_seq, 30);
    assert_eq!(runtime.heads().unwrap(), (30, 30, 30));
    let built_record = runtime
        .projection_set_snapshot("tenant-build", &projection_request.projection_set_id, 1)
        .unwrap();
    assert_eq!(built_record.status, ProjectionGenerationStatus::Ready);
    assert_eq!(built_record.build_snapshot, Some(29));
    assert_eq!(built_record.row_count, 0);
    assert_eq!(built_record.failure_count, 0);
    assert!(built_record.result_digest.is_some());
    assert_eq!(
        runtime
            .projection_set_state_memory("tenant-build", &projection_request.projection_set_id, 1,)
            .unwrap(),
        projection_state_memory
    );
    let before_build_replay = key_activity(&provider);
    let build_replay = runtime
        .build_projection_set(
            "tenant-build",
            &projection_request.projection_set_id,
            "encrypted-projection-build",
            &projection_build_request,
        )
        .unwrap();
    assert!(build_replay.idempotent_replay);
    assert_eq!(build_replay.trace_id, built_projection.trace_id);
    assert_eq!(key_activity(&provider), before_build_replay);
    let (projection_activation, activated_projection, active_projection_state_memory) =
        activate_projection_set_and_assert_replay(
            &runtime,
            &provider,
            &context_reopen_catalog,
            &transaction_memory,
            &projection_request.projection_set_id,
        );
    drop(runtime);

    let build_reopen_catalog = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let build_reopen_replay = MemoryConsolidationMemory::new_replay(build_reopen_catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        &config,
        resources(governor.clone(), provider.clone(), DATABASE_ID),
        replay_resources(&config, &build_reopen_catalog, &build_reopen_replay),
    )
    .unwrap();
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (31, 31, 31));
    let recovered_build = runtime
        .projection_set_snapshot("tenant-build", &projection_request.projection_set_id, 1)
        .unwrap();
    assert_eq!(recovered_build.status, ProjectionGenerationStatus::Active);
    assert_eq!(recovered_build.build_snapshot, Some(29));
    assert_eq!(recovered_build.result_digest, built_record.result_digest);
    assert_eq!(recovered_build.row_count, 0);
    assert_reopened_projection_activation(
        &runtime,
        &provider,
        &projection_request.projection_set_id,
        &projection_activation,
        &activated_projection,
        active_projection_state_memory,
    );
    assert_encrypted_semantic_lifecycle(
        runtime,
        EncryptedSemanticFixture {
            config: &config,
            governor,
            provider: &provider,
            index_memory: &index_memory,
            metadata_memory: &metadata_memory,
            paged_vector: &paged_vector,
            paged_fulltext: &paged_fulltext,
            transaction_memory: &transaction_memory,
            context_hash: &registered.resource_id,
            projection_set_id: &projection_request.projection_set_id,
        },
    );
    drop(clock);
    assert_eq!(transaction_memory.usage().used, 0);
    assert_eq!(index_memory.snapshot().memory.used, 0);
    assert_eq!(metadata_memory.usage().used, 0);
}
