use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;

use crate::engine::Database;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::persistence::load_checkpoint_records;
use crate::model::{MemoryKind, MemoryTtlReapRequest, MemoryWriteRequest};

use super::*;

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_000_000;

#[test]
fn encrypted_memory_ttl_wal_uncertainty_replays_to_one_atomic_batch() {
    let clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    let expiry = BUSINESS_EPOCH_MILLIS + 5_000;
    database
        .upsert_memory(
            "tenant-ttl-fault",
            "ttl-fault-create",
            &MemoryWriteRequest {
                id: Some("ttl-fault-memory".into()),
                kind: MemoryKind::Working,
                agent_id: "ttl-fault-agent".into(),
                content: serde_json::json!({"marker": "encrypted-ttl-fault-marker"}),
                text: "encrypted ttl fault marker".into(),
                source_digest: None,
                provenance_ids: Vec::new(),
                event_time: None,
                expires_at: Some(expiry),
                expected_version: None,
            },
        )
        .unwrap();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);
    drop(database);
    clock.advance_to(expiry);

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

    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = open_runtime(
        &config,
        governor.clone(),
        provider.clone(),
        transaction_memory.clone(),
    );
    let request = MemoryTtlReapRequest {
        cutoff: Some(expiry),
        max_items: 1,
        ..MemoryTtlReapRequest::default()
    };
    let error = runtime
        .reap_expired_memories_with_fault(
            "tenant-ttl-fault",
            "ttl-fault-batch",
            &request,
            CommitFault::AfterWalAppend,
        )
        .unwrap_err();
    assert!(matches!(error, Error::RecoveryRequired { .. }));
    assert_eq!(runtime.heads().unwrap(), (2, 1, 1));
    assert_eq!(transaction_memory.usage().used, 0);
    assert!(
        runtime
            .reap_expired_memories("tenant-ttl-fault", "ttl-fenced", &request)
            .is_err()
    );
    drop(runtime);

    let reopened_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let reopened = open_runtime(&config, governor, provider, reopened_memory.clone());
    assert_eq!(reopened.heads().unwrap(), (2, 2, 2));
    let replay = reopened
        .reap_expired_memories("tenant-ttl-fault", "ttl-fault-batch", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        (replay.scanned, replay.reaped, replay.commit_seq),
        (1, 1, 2)
    );
    assert_eq!(reopened.heads().unwrap(), (2, 2, 2));
    let query_memory = SharedMemoryBudget::new(1024 * 1024);
    assert!(
        reopened
            .memories("tenant-ttl-fault", None, &query_memory)
            .unwrap()
            .is_empty()
    );
    assert_eq!(query_memory.usage().used, 0);
    assert_eq!(reopened_memory.usage().used, 0);
}

pub(super) fn open_runtime(
    config: &DatabaseConfig,
    governor: cognivium_resource_governor::DeviceIoGovernor,
    provider: Arc<FakeProvider>,
    transaction_memory: SharedMemoryBudget,
) -> EncryptedDatabaseRuntime {
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(64 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory,
        )
        .unwrap()
}
