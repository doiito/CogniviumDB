#[path = "../src/engine/test_tempdir.rs"]
mod tempfile;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use cogniviumdb::api::{
    ApiKeys, PROTOCOL_VERSION_HEADER, encrypted_database_router, encrypted_knowledge_router,
};
use cogniviumdb::model::{
    DeleteRequest, EvidenceInput, ExecutionReceipt, ExecutionReceiptWriteRequest,
    ExternalProvenanceRef, IndexActivationRequest, IndexBuildRequest, LifecycleState,
    ManagedWriteResponse, MemoryConsolidationMode, MemoryConsolidationRecord,
    MemoryConsolidationRequest, MemoryFeedbackActorKind, MemoryFeedbackAdjudicationRequest,
    MemoryFeedbackAdjudicationSearchRequest, MemoryFeedbackAdjudicationSearchResponse,
    MemoryFeedbackAdjudicationState, MemoryFeedbackAuthority, MemoryFeedbackDisposition,
    MemoryFeedbackRecord, MemoryFeedbackSearchRequest, MemoryFeedbackSearchResponse,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind,
    MemoryRecord, MemorySearchRequest, MemorySearchResponse, MemoryTextMode, MemoryTtlReapRequest,
    MemoryTtlReapResponse, MemoryVersionRef, MemoryWriteRequest, ObservationInput,
    ProvenanceWriteRequest, TypedValue,
};
use cogniviumdb::{
    DatabaseConfig, DatabaseEncryptionConfig, DatabaseRuntime, EncryptedDatabase, GeneratedDataKey,
    KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, MemoryFeedbackPrincipal,
};
use tower::ServiceExt;
use zeroize::Zeroizing;

const DATABASE_ID: [u8; 16] = [101; 16];
const SECURITY_DOMAIN: [u8; 16] = [102; 16];
const KEY_ID: &str = "kms://encrypted-memory-public-test";

#[derive(Default)]
struct Provider {
    next: AtomicU8,
    generates: AtomicUsize,
    decrypts: AtomicUsize,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        expected_key_id: &str,
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<GeneratedDataKey, KeyProviderError> {
        if expected_key_id != KEY_ID {
            return Err(KeyProviderError::AccessDenied);
        }
        self.generates.fetch_add(1, Ordering::SeqCst);
        let ordinal = self.next.fetch_add(1, Ordering::SeqCst).wrapping_add(1);
        GeneratedDataKey::new(
            KEY_ID.to_owned(),
            vec![ordinal],
            Zeroizing::new([ordinal; 32]),
        )
    }

    fn decrypt_data_key(
        &self,
        expected_key_id: &str,
        wrapped_key: &[u8],
        _context: &[u8; KMS_CONTEXT_BYTES],
    ) -> Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        if expected_key_id != KEY_ID || wrapped_key.len() != 1 {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new([wrapped_key[0]; 32]))
    }
}

fn config(path: &std::path::Path) -> DatabaseConfig {
    let profile = DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap();
    let mut config = DatabaseConfig::new(path).with_encryption(profile);
    config.storage.freeze_rows = 1;
    config.storage.freeze_bytes = 1;
    config
}

fn runtime(provider: Arc<Provider>) -> DatabaseRuntime {
    DatabaseRuntime::default()
        .with_encryption_key_provider(provider)
        .unwrap()
}

fn memory(
    id: &str,
    kind: MemoryKind,
    agent: &str,
    text: &str,
    event_time: i64,
    expected_version: Option<u64>,
) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind,
        agent_id: agent.into(),
        content: serde_json::json!({"text": text, "bounded": true}),
        text: text.into(),
        source_digest: (kind != MemoryKind::Working).then(|| "sha256:12345678".into()),
        provenance_ids: Vec::new(),
        event_time: Some(event_time),
        expires_at: (kind == MemoryKind::Working).then_some(i64::MAX),
        expected_version,
    }
}

fn provider_activity(provider: &Provider) -> (usize, usize) {
    (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    )
}

fn epoch_millis() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn paged_fulltext_config() -> serde_json::Value {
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

fn assert_tree_not_plaintext(root: &std::path::Path, needle: &[u8]) {
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.is_file() {
                let bytes = std::fs::read(&path).unwrap();
                assert!(
                    !bytes.windows(needle.len()).any(|window| window == needle),
                    "plaintext found in {}",
                    path.display()
                );
            }
        }
    }
}

#[test]
fn encrypted_memory_authority_is_versioned_governed_restartable_and_ciphertext_only() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-authority-database");
    let provider = Arc::new(Provider::default());
    let database = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();

    let first = database
        .upsert_memory(
            "tenant-a",
            "memory-create",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 encrypted-memory-marker started",
                100,
                None,
            ),
        )
        .unwrap();
    assert_eq!((first.version, first.commit_seq), (1, 1));
    let replay = database
        .upsert_memory(
            "tenant-a",
            "memory-create",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 encrypted-memory-marker started",
                100,
                None,
            ),
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 1);

    let mut invalid_provenance = memory(
        "memory-provenance",
        MemoryKind::Reflective,
        "agent-a",
        "invalid provenance",
        101,
        None,
    );
    invalid_provenance.provenance_ids.push("absent".into());
    assert!(
        database
            .upsert_memory("tenant-a", "invalid-provenance", &invalid_provenance)
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);
    assert!(
        database
            .upsert_memory(
                "tenant-b",
                "foreign-id",
                &memory(
                    "memory-a",
                    MemoryKind::Episodic,
                    "agent-b",
                    "foreign",
                    100,
                    None,
                ),
            )
            .is_err()
    );

    let updated = database
        .upsert_memory(
            "tenant-a",
            "memory-update",
            &memory(
                "memory-a",
                MemoryKind::Episodic,
                "agent-a",
                "服务器 encrypted-memory-marker completed",
                200,
                Some(1),
            ),
        )
        .unwrap();
    assert_eq!((updated.version, updated.commit_seq), (2, 2));
    assert!(
        database
            .upsert_memory(
                "tenant-a",
                "stale-update",
                &memory(
                    "memory-a",
                    MemoryKind::Episodic,
                    "agent-a",
                    "stale",
                    201,
                    Some(1),
                ),
            )
            .is_err()
    );
    database
        .upsert_memory(
            "tenant-a",
            "working-create",
            &memory(
                "working-a",
                MemoryKind::Working,
                "agent-a",
                "ephemeral encrypted-memory-working",
                300,
                None,
            ),
        )
        .unwrap();

    let listed = database.memories("tenant-a", Some("agent-a")).unwrap();
    assert_eq!(listed.records().len(), 2);
    assert!(database.metrics().unwrap().query_result_memory.used > 0);
    drop(listed);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);

    let activity_before_reads = provider_activity(&provider);
    let historical = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(first.commit_seq),
                effective_at: Some(1_000),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.records.len(), 1);
    assert_eq!(historical.records[0].version, 1);
    assert_eq!(
        historical.trace.as_ref().unwrap().access_operator,
        "authority_version_scan"
    );
    assert_eq!(
        historical
            .trace
            .as_ref()
            .unwrap()
            .fallback_reason
            .as_deref(),
        Some("MEMORY_INDEX_HISTORICAL_SNAPSHOT")
    );
    drop(historical);

    let searched = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                agent_id: Some("agent-a".into()),
                kinds: vec![MemoryKind::Episodic],
                text: Some("服务器 completed missing".into()),
                text_mode: MemoryTextMode::Any,
                event_from: Some(200),
                event_to: Some(201),
                effective_at: Some(1_000),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(searched.records.len(), 1);
    assert_eq!(searched.records[0].version, 2);
    let trace = searched.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_FULLTEXT_INDEX_UNAVAILABLE")
    );
    assert_eq!(trace.authority_matched, 1);
    drop(searched);
    assert_eq!(provider_activity(&provider), activity_before_reads);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    let isolated = database
        .search_memories(
            "tenant-b",
            &MemorySearchRequest {
                agent_id: Some("agent-a".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert!(isolated.records.is_empty());
    let trace = isolated.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_TEMPORAL_INDEX_UNAVAILABLE")
    );
    drop(isolated);

    let expired = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                kinds: vec![MemoryKind::Working],
                effective_at: Some(i64::MAX),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert!(expired.records.is_empty());
    let trace = expired.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_TEMPORAL_INDEX_UNAVAILABLE")
    );
    assert_eq!((trace.authority_matched, trace.expired_filtered), (0, 1));
    drop(expired);
    let candidate_error = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                max_candidates: 1,
                effective_at: Some(1_000),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap_err();
    assert!(matches!(
        candidate_error,
        cogniviumdb::Error::Backpressure { .. }
    ));
    assert_eq!(database.commit_seq().unwrap(), 3);

    let deleted = database
        .delete_memory(
            "tenant-a",
            "memory-a",
            "memory-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "completed".into(),
            },
        )
        .unwrap();
    assert_eq!((deleted.version, deleted.commit_seq), (3, 4));
    let after_delete = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                text: Some("completed".into()),
                text_mode: MemoryTextMode::Any,
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert!(after_delete.records.is_empty());
    let trace = after_delete.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_FULLTEXT_INDEX_UNAVAILABLE")
    );
    drop(after_delete);
    assert!(database.memories("tenant-b", None).unwrap().is_empty());
    let prior = database
        .search_memories(
            "tenant-a",
            &MemorySearchRequest {
                snapshot_seq: Some(2),
                kinds: vec![MemoryKind::Episodic],
                effective_at: Some(1_000),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!((prior.records.len(), prior.records[0].version), (1, 2));
    drop(prior);
    drop(database);

    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 4);
    let replayed_delete = reopened
        .delete_memory(
            "tenant-a",
            "memory-a",
            "memory-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "completed".into(),
            },
        )
        .unwrap();
    assert!(replayed_delete.idempotent_replay);
    assert_eq!(replayed_delete.commit_seq, 4);
    let activity_after_reopen = provider_activity(&provider);
    assert_eq!(reopened.memories("tenant-a", None).unwrap().len(), 1);
    assert_eq!(provider_activity(&provider), activity_after_reopen);
    drop(reopened);
    assert_tree_not_plaintext(&target, b"encrypted-memory-marker");
    assert_tree_not_plaintext(&target, b"encrypted-memory-working");

    let constrained_target = parent.path().join("memory-response-budget");
    let mut constrained_config = config(&constrained_target);
    constrained_config.resources.query_result_memory_hard_bytes = 1;
    let constrained = EncryptedDatabase::open(constrained_config, runtime(provider)).unwrap();
    constrained
        .upsert_memory(
            "tenant-a",
            "budget-create",
            &memory(
                "budget-memory",
                MemoryKind::Episodic,
                "agent-a",
                "budgeted",
                1,
                None,
            ),
        )
        .unwrap();
    let error = constrained.memories("tenant-a", None).unwrap_err();
    assert!(matches!(
        error,
        cogniviumdb::Error::Backpressure { ref code, .. } if code == "MEMORY_RESPONSE_MEMORY"
    ));
    assert_eq!(constrained.metrics().unwrap().query_result_memory.used, 0);
}

fn observe_memory_index_health(stage: &str, database: &EncryptedDatabase) {
    if std::env::var_os("COGNIVIUM_MEMORY_INDEX_DIAGNOSTIC").is_some() {
        eprintln!(
            "memory-index stage={stage} metrics={:?}",
            database.metrics()
        );
    }
}

#[test]
fn encrypted_memory_fulltext_and_temporal_build_activate_catch_up_restart_and_restore() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-index-database");
    let provider = Arc::new(Provider::default());
    let database = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    database
        .upsert_memory(
            "tenant-index",
            "memory-index-one",
            &memory(
                "memory-index-one",
                MemoryKind::Episodic,
                "agent-index",
                "encrypted-memory-index-marker first",
                100,
                None,
            ),
        )
        .unwrap();

    let fulltext = IndexBuildRequest {
        index_id: "memory-fulltext".into(),
        provider: "builtin.bm25.paged".into(),
        config: paged_fulltext_config(),
    };
    let buffered_temporal = IndexBuildRequest {
        index_id: "memory-temporal".into(),
        provider: "builtin.scalar".into(),
        config: serde_json::json!({}),
    };
    let snapshot_temporal = IndexBuildRequest {
        index_id: "memory-temporal".into(),
        provider: "builtin.scalar.snapshot".into(),
        config: serde_json::json!({}),
    };
    let invalid_snapshot_temporal = IndexBuildRequest {
        index_id: "memory-temporal".into(),
        provider: "builtin.scalar.snapshot".into(),
        config: serde_json::json!({"unknown": true}),
    };
    let before_temporal = provider_activity(&provider);
    assert!(
        database
            .build_index_generation(
                "system",
                "memory-buffered-temporal-unsupported",
                &buffered_temporal,
            )
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);
    assert_eq!(provider_activity(&provider), before_temporal);
    assert!(
        database
            .build_index_generation(
                "system",
                "memory-snapshot-temporal-invalid-config",
                &invalid_snapshot_temporal,
            )
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 1);
    assert_eq!(provider_activity(&provider), before_temporal);
    let built_fulltext = database
        .build_index_generation("system", "memory-fulltext-build-two", &fulltext)
        .unwrap();
    assert_eq!((built_fulltext.version, built_fulltext.commit_seq), (2, 2));
    let ready_fulltext = database
        .index_generation("system", "memory-fulltext", 2)
        .unwrap()
        .unwrap();
    assert_eq!(ready_fulltext.state, LifecycleState::Ready);
    assert_eq!((ready_fulltext.base_seq, ready_fulltext.delta_seq), (1, 2));
    assert!(ready_fulltext.artifact_bytes.is_some_and(|bytes| bytes > 0));
    database
        .activate_index_generation(
            "system",
            "memory-fulltext",
            "memory-fulltext-activate-two",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 3);

    let built_temporal = database
        .build_index_generation("system", "memory-temporal-build-two", &snapshot_temporal)
        .unwrap();
    assert_eq!((built_temporal.version, built_temporal.commit_seq), (2, 4));
    let ready_temporal = database
        .index_generation("system", "memory-temporal", 2)
        .unwrap()
        .unwrap();
    assert_eq!(ready_temporal.state, LifecycleState::Ready);
    assert_eq!((ready_temporal.base_seq, ready_temporal.delta_seq), (3, 4));
    assert!(ready_temporal.artifact_bytes.is_some_and(|bytes| bytes > 0));
    database
        .activate_index_generation(
            "system",
            "memory-temporal",
            "memory-temporal-activate-two",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 5);

    database
        .upsert_memory(
            "tenant-index",
            "memory-index-two",
            &memory(
                "memory-index-two",
                MemoryKind::Working,
                "agent-index",
                "encrypted-memory-index-marker suffix",
                200,
                None,
            ),
        )
        .unwrap();
    let expired = database
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                kinds: vec![MemoryKind::Working],
                effective_at: Some(i64::MAX),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert!(expired.records.is_empty());
    let trace = expired.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.temporal_generation, trace.temporal_watermark),
        (Some(2), Some(6))
    );
    assert_eq!(
        (trace.attribute_candidates, trace.authority_examined),
        (Some(1), 1)
    );
    assert_eq!((trace.authority_matched, trace.expired_filtered), (0, 1));
    drop(expired);
    database
        .upsert_memory(
            "tenant-index",
            "memory-index-one-update",
            &memory(
                "memory-index-one",
                MemoryKind::Episodic,
                "agent-index",
                "encrypted-memory-index-marker updated",
                300,
                Some(1),
            ),
        )
        .unwrap();
    assert_eq!(database.commit_seq().unwrap(), 7);
    let searched = database
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                text: Some("updated".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(searched.records.len(), 1);
    let trace = searched.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.fulltext_generation, trace.fulltext_watermark),
        (Some(2), Some(7))
    );
    assert_eq!(
        (trace.fulltext_candidates, trace.authority_examined),
        (Some(1), 1)
    );
    assert_eq!(trace.authority_matched, 1);
    assert_eq!(trace.intersection_candidates, None);
    assert_eq!(trace.fallback_reason, None);
    drop(searched);
    drop(database);

    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    observe_memory_index_health("reopened", &reopened);
    assert_eq!(reopened.commit_seq().unwrap(), 7);
    assert_eq!(
        reopened
            .active_index_generation("system", "memory-fulltext")
            .unwrap()
            .unwrap()
            .generation,
        2
    );
    let reopened_search = reopened
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                text: Some("updated".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(reopened_search.records.len(), 1);
    let trace = reopened_search.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.fulltext_generation, trace.fulltext_watermark),
        (Some(2), Some(7))
    );
    assert_eq!(trace.authority_examined, 1);
    drop(reopened_search);
    assert_eq!(
        reopened
            .active_index_generation("system", "memory-temporal")
            .unwrap()
            .unwrap()
            .generation,
        2
    );
    let rebuilt_fulltext = reopened
        .build_index_generation("system", "memory-fulltext-build-three", &fulltext)
        .unwrap();
    assert_eq!(
        (rebuilt_fulltext.version, rebuilt_fulltext.commit_seq),
        (3, 8)
    );
    observe_memory_index_health("rebuilt-fulltext-h8", &reopened);
    let ready_fulltext = reopened
        .index_generation("system", "memory-fulltext", 3)
        .unwrap()
        .unwrap();
    assert_eq!((ready_fulltext.base_seq, ready_fulltext.delta_seq), (7, 8));

    let rebuilt_temporal = reopened
        .build_index_generation("system", "memory-temporal-build-three", &snapshot_temporal)
        .unwrap();
    assert_eq!(
        (rebuilt_temporal.version, rebuilt_temporal.commit_seq),
        (3, 9)
    );
    observe_memory_index_health("rebuilt-temporal-h9", &reopened);
    let ready_temporal = reopened
        .index_generation("system", "memory-temporal", 3)
        .unwrap()
        .unwrap();
    assert_eq!((ready_temporal.base_seq, ready_temporal.delta_seq), (8, 9));

    let backup = parent.path().join("memory-index-backup");
    observe_memory_index_health("before-backup", &reopened);
    let backup_started = std::time::Instant::now();
    let backed_up = reopened.backup(&backup);
    if std::env::var_os("COGNIVIUM_MEMORY_INDEX_DIAGNOSTIC").is_some() {
        eprintln!(
            "memory-index backup_elapsed_us={} result={backed_up:?}",
            backup_started.elapsed().as_micros()
        );
    }
    observe_memory_index_health("after-backup", &reopened);
    assert_eq!(backed_up.unwrap().commit_seq, 9);
    drop(reopened);

    let restored_target = parent.path().join("memory-index-restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, config(&restored_target), runtime(provider.clone()),)
            .unwrap()
            .commit_seq,
        9
    );
    let restored =
        EncryptedDatabase::open(config(&restored_target), runtime(provider.clone())).unwrap();
    assert_eq!(restored.commit_seq().unwrap(), 9);
    for index_id in ["memory-fulltext", "memory-temporal"] {
        assert_eq!(
            restored
                .active_index_generation("system", index_id)
                .unwrap()
                .unwrap()
                .generation,
            2
        );
        assert_eq!(
            restored
                .index_generation("system", index_id, 3)
                .unwrap()
                .unwrap()
                .state,
            LifecycleState::Ready
        );
    }
    let restored_search = restored
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                agent_id: Some("agent-index".into()),
                kinds: vec![MemoryKind::Episodic],
                event_from: Some(300),
                event_to: Some(301),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(restored_search.records.len(), 1);
    assert_eq!(restored_search.records[0].id, "memory-index-one");
    let trace = restored_search.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.temporal_generation, trace.temporal_watermark),
        (Some(2), Some(9))
    );
    assert_eq!(
        (trace.attribute_candidates, trace.authority_examined),
        (Some(2), 2)
    );
    assert_eq!(trace.authority_matched, 1);
    assert_eq!(trace.intersection_candidates, None);
    assert_eq!(trace.fallback_reason, None);
    drop(restored_search);
    let ranked = restored
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                event_from: Some(200),
                event_to: Some(301),
                limit: 1,
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(ranked.records.len(), 1);
    assert_eq!(
        (ranked.records[0].id.as_str(), ranked.records[0].event_time),
        ("memory-index-one", Some(300))
    );
    let trace = ranked.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.temporal_candidates, trace.authority_examined),
        (Some(2), 2)
    );
    assert_eq!(trace.authority_matched, 2);
    drop(ranked);
    restored
        .delete_memory(
            "tenant-index",
            "memory-index-two",
            "memory-index-two-delete",
            &DeleteRequest {
                expected_version: 1,
                reason: "index delete catch-up".into(),
            },
        )
        .unwrap();
    let after_delete = restored
        .search_memories(
            "tenant-index",
            &MemorySearchRequest {
                agent_id: Some("agent-index".into()),
                trace: true,
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(after_delete.records.len(), 1);
    assert_eq!(after_delete.records[0].id, "memory-index-one");
    let trace = after_delete.trace.as_ref().unwrap();
    assert_eq!(trace.access_operator, "memory_index_seed");
    assert_eq!(
        (trace.temporal_watermark, trace.attribute_candidates),
        (Some(10), Some(1))
    );
    assert_eq!((trace.authority_examined, trace.authority_matched), (1, 1));
    drop(after_delete);
    drop(restored);
    assert_tree_not_plaintext(&target, b"encrypted-memory-index-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-memory-index-marker");
    assert_tree_not_plaintext(&restored_target, b"encrypted-memory-index-marker");
    assert!(provider.generates.load(Ordering::SeqCst) >= 2);
}

#[test]
fn encrypted_memory_ttl_is_atomic_replayable_restartable_and_historical() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-ttl-database");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    let mut expiries = Vec::new();
    for (id, text) in [
        ("ttl-memory-a", "encrypted-memory-ttl-marker-a"),
        ("ttl-memory-b", "encrypted-memory-ttl-marker-b"),
    ] {
        let expiry = epoch_millis() + 1_000;
        let mut request = memory(id, MemoryKind::Working, "ttl-agent", text, 10, None);
        request.expires_at = Some(expiry);
        database
            .upsert_memory("tenant-ttl", &format!("create-{id}"), &request)
            .unwrap();
        expiries.push(expiry);
    }
    let cutoff = *expiries.iter().max().unwrap();
    while epoch_millis() < cutoff {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    let first_request = MemoryTtlReapRequest {
        cutoff: Some(cutoff),
        max_items: 1,
        ..MemoryTtlReapRequest::default()
    };
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let request = first_request.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                database
                    .reap_expired_memories("tenant-ttl", "ttl-page-1", &request)
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let first_responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        first_responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    assert_eq!(first_responses[0].batch_id, first_responses[1].batch_id);
    let first = first_responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    assert_eq!((first.scanned, first.reaped, first.commit_seq), (1, 1, 3));
    assert!(first.next_after.is_some());
    assert!(!first.idempotent_replay);
    assert_eq!(database.commit_seq().unwrap(), 3);

    let mut drifted = first_request.clone();
    drifted.max_items = 2;
    assert!(
        database
            .reap_expired_memories("tenant-ttl", "ttl-page-1", &drifted)
            .is_err()
    );
    assert_eq!(database.commit_seq().unwrap(), 3);

    let second_request = MemoryTtlReapRequest {
        cutoff: Some(cutoff),
        after: first.next_after.clone(),
        max_items: 1,
        ..MemoryTtlReapRequest::default()
    };
    let second = database
        .reap_expired_memories("tenant-ttl", "ttl-page-2", &second_request)
        .unwrap();
    assert_eq!(
        (second.scanned, second.reaped, second.commit_seq),
        (1, 1, 4)
    );
    assert!(second.next_after.is_none());
    let empty_request = MemoryTtlReapRequest {
        cutoff: Some(cutoff),
        max_items: 10,
        ..MemoryTtlReapRequest::default()
    };
    let empty = database
        .reap_expired_memories("tenant-ttl", "ttl-empty", &empty_request)
        .unwrap();
    assert_eq!((empty.scanned, empty.reaped, empty.commit_seq), (0, 0, 5));
    assert!(!empty.idempotent_replay);
    let empty_replay = database
        .reap_expired_memories("tenant-ttl", "ttl-empty", &empty_request)
        .unwrap();
    assert!(empty_replay.idempotent_replay);
    assert_eq!(empty_replay.batch_id, empty.batch_id);
    let metrics = database.metrics().unwrap();
    assert_eq!(metrics.memory_ttl_reaper_runs_total, 6);
    assert_eq!(metrics.memory_ttl_reaper_candidates_total, 2);
    assert_eq!(metrics.memory_ttl_reaper_reaped_total, 2);
    assert_eq!(metrics.memory_ttl_reaper_failures_total, 1);
    assert_eq!(metrics.memory_ttl_reaper_last_cutoff, cutoff);
    assert_eq!(metrics.memory_ttl_reaper_last_commit_seq, 5);
    assert_eq!(metrics.transaction_memory.used, 0);
    let backup = parent.path().join("memory-ttl-backup");
    assert_eq!(database.backup(&backup).unwrap().commit_seq, 5);
    drop(database);

    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    let replay_after_restart = reopened
        .reap_expired_memories("tenant-ttl", "ttl-empty", &empty_request)
        .unwrap();
    assert!(replay_after_restart.idempotent_replay);
    assert_eq!(replay_after_restart.batch_id, empty.batch_id);
    assert_eq!(reopened.commit_seq().unwrap(), 5);
    assert!(reopened.memories("tenant-ttl", None).unwrap().is_empty());
    let historical = reopened
        .search_memories(
            "tenant-ttl",
            &MemorySearchRequest {
                agent_id: Some("ttl-agent".into()),
                snapshot_seq: Some(2),
                effective_at: Some(expiries[0] - 1),
                ..MemorySearchRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.records.len(), 2);
    assert!(historical.records.iter().all(|record| !record.deleted));
    assert_eq!(reopened.metrics().unwrap().transaction_memory.used, 0);
    drop(historical);
    drop(reopened);
    let restored_target = parent.path().join("memory-ttl-restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, config(&restored_target), runtime(provider.clone()),)
            .unwrap()
            .commit_seq,
        5
    );
    let restored =
        EncryptedDatabase::open(config(&restored_target), runtime(provider.clone())).unwrap();
    let restored_replay = restored
        .reap_expired_memories("tenant-ttl", "ttl-empty", &empty_request)
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.batch_id, empty.batch_id);
    assert_eq!(restored.commit_seq().unwrap(), 5);
    drop(restored);
    assert_tree_not_plaintext(&target, b"encrypted-memory-ttl-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-memory-ttl-marker");
    assert_tree_not_plaintext(&restored_target, b"encrypted-memory-ttl-marker");
    assert!(provider.generates.load(Ordering::SeqCst) > 0);
}

#[test]
fn encrypted_memory_feedback_is_governed_paged_replayable_and_ciphertext_only() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-feedback-database");
    let backup = parent.path().join("memory-feedback-backup");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    database
        .upsert_memory(
            "tenant-feedback",
            "feedback-memory-create",
            &memory(
                "feedback-memory",
                MemoryKind::Episodic,
                "feedback-agent",
                "encrypted feedback source",
                100,
                None,
            ),
        )
        .unwrap();
    let feedback_target = MemoryFeedbackTarget::Memory {
        memory_id: "feedback-memory".into(),
        version: 1,
    };
    let request = MemoryFeedbackWriteRequest {
        target: feedback_target.clone(),
        actor_kind: MemoryFeedbackActorKind::User,
        signal: MemoryFeedbackSignal::Helpful,
        reason: "encrypted-feedback-sensitive-marker".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    };
    let ordinary = MemoryFeedbackPrincipal::authenticated("owner-a", 7, [0x71; 32]).unwrap();
    let first = database
        .record_memory_feedback("tenant-feedback", "feedback-first", &request, &ordinary)
        .unwrap();
    let replay = database
        .record_memory_feedback("tenant-feedback", "feedback-first", &request, &ordinary)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!((replay.id, replay.commit_seq), (first.id.clone(), 2));

    let mut reviewed_request = request.clone();
    reviewed_request.signal = MemoryFeedbackSignal::Correct;
    reviewed_request.reason = "independently reviewed".into();
    let reviewer = MemoryFeedbackPrincipal::reviewed("reviewer-a", 8, [0x72; 32]).unwrap();
    let second = database
        .record_memory_feedback(
            "tenant-feedback",
            "feedback-second",
            &reviewed_request,
            &reviewer,
        )
        .unwrap();
    assert_eq!(second.commit_seq, 3);

    let point = database
        .memory_feedback("tenant-feedback", &first.id)
        .unwrap();
    assert_eq!(point.actor_subject, "owner-a");
    assert_eq!(point.authority, MemoryFeedbackAuthority::Authenticated);
    assert!(database.metrics().unwrap().query_result_memory.used > 0);
    drop(point);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert!(matches!(
        database.memory_feedback("tenant-other", &first.id),
        Err(cogniviumdb::Error::NotFound)
    ));

    let first_page = database
        .search_memory_feedback(
            "tenant-feedback",
            &MemoryFeedbackSearchRequest {
                target: feedback_target.clone(),
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(first_page.records[0].id, first.id);
    let cursor = first_page.next_after.clone().unwrap();
    drop(first_page);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    let second_page = database
        .search_memory_feedback(
            "tenant-feedback",
            &MemoryFeedbackSearchRequest {
                target: feedback_target.clone(),
                after: Some(cursor.clone()),
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(second_page.records[0].id, second.id);
    assert_eq!(
        second_page.records[0].authority,
        MemoryFeedbackAuthority::Reviewed
    );
    assert!(second_page.next_after.is_none());
    drop(second_page);
    let wrong_target = database.search_memory_feedback(
        "tenant-feedback",
        &MemoryFeedbackSearchRequest {
            target: MemoryFeedbackTarget::QueryAnswer {
                query_digest: "sha256:11111111".into(),
                answer_digest: "sha256:22222222".into(),
                snapshot_seq: 1,
            },
            after: Some(cursor),
            limit: 1,
            deadline_ms: 1_000,
        },
    );
    assert!(matches!(
        wrong_target,
        Err(cogniviumdb::Error::InvalidInput(_))
    ));

    let concurrent_principal =
        MemoryFeedbackPrincipal::authenticated("owner-concurrent", 9, [0x73; 32]).unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let database = database.clone();
        let request = request.clone();
        let principal = concurrent_principal.clone();
        workers.push(std::thread::spawn(move || {
            database
                .record_memory_feedback(
                    "tenant-feedback",
                    "feedback-concurrent",
                    &request,
                    &principal,
                )
                .unwrap()
        }));
    }
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        responses
            .iter()
            .filter(|item| !item.idempotent_replay)
            .count(),
        1
    );
    assert!(responses.iter().all(|item| item.commit_seq == 4));
    assert_eq!(database.commit_seq().unwrap(), 4);
    assert_eq!(database.metrics().unwrap().transaction_memory.used, 0);

    let adjudication = database
        .adjudicate_memory_feedback(
            "tenant-feedback",
            "feedback-first-invalidation",
            &first.id,
            &MemoryFeedbackAdjudicationRequest {
                disposition: MemoryFeedbackDisposition::Invalidated,
                expected_revision: 0,
                expected_revision_commit_seq: first.commit_seq,
                reason: "encrypted-adjudication-sensitive-marker".into(),
                evidence_ids: Vec::new(),
                deadline_ms: 1_000,
            },
            &reviewer,
        )
        .unwrap();
    assert_eq!(adjudication.commit_seq, 5);
    assert_eq!(database.backup(&backup).unwrap().commit_seq, 5);
    drop(database);
    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    let replay = reopened
        .record_memory_feedback("tenant-feedback", "feedback-first", &request, &ordinary)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        reopened
            .memory_feedback("tenant-feedback", &first.id)
            .unwrap()
            .commit_seq,
        2
    );
    let reopened_state = reopened
        .memory_feedback_adjudication("tenant-feedback", &first.id)
        .unwrap();
    assert_eq!(
        reopened_state.disposition,
        MemoryFeedbackDisposition::Invalidated
    );
    assert_eq!(
        reopened_state.adjudication_id.as_deref(),
        Some(adjudication.id.as_str())
    );
    drop(reopened);

    let restored_target = parent.path().join("memory-feedback-restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, config(&restored_target), runtime(provider.clone()),)
            .unwrap()
            .commit_seq,
        5
    );
    let restored =
        EncryptedDatabase::open(config(&restored_target), runtime(provider.clone())).unwrap();
    assert_eq!(
        restored
            .memory_feedback("tenant-feedback", &second.id)
            .unwrap()
            .commit_seq,
        3
    );
    let restored_state = restored
        .memory_feedback_adjudication("tenant-feedback", &first.id)
        .unwrap();
    assert_eq!(restored_state.revision, 1);
    assert_eq!(
        restored_state.adjudication_id.as_deref(),
        Some(adjudication.id.as_str())
    );
    let restored_history = restored
        .search_memory_feedback_adjudications(
            "tenant-feedback",
            &first.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(restored_history.records.len(), 1);
    assert_eq!(restored_history.records[0].id, adjudication.id);
    drop(restored);
    assert_tree_not_plaintext(&target, b"encrypted-feedback-sensitive-marker");
    assert_tree_not_plaintext(&target, b"encrypted-adjudication-sensitive-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-feedback-sensitive-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-adjudication-sensitive-marker");
    assert_tree_not_plaintext(&restored_target, b"encrypted-feedback-sensitive-marker");
    assert_tree_not_plaintext(&restored_target, b"encrypted-adjudication-sensitive-marker");
}

#[test]
fn encrypted_memory_consolidation_is_atomic_governed_restartable_and_ciphertext_only() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-consolidation-database");
    let backup = parent.path().join("memory-consolidation-backup");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    for (key, id) in [
        ("consolidation-source-one", "consolidation-episode-one"),
        ("consolidation-source-two", "consolidation-episode-two"),
    ] {
        database
            .upsert_memory(
                "tenant-consolidation",
                key,
                &memory(
                    id,
                    MemoryKind::Episodic,
                    "consolidation-agent",
                    &format!("encrypted-consolidation-sensitive-marker {id}"),
                    100,
                    None,
                ),
            )
            .unwrap();
    }
    let feedback_request = MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: "consolidation-episode-one".into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::User,
        signal: MemoryFeedbackSignal::Helpful,
        reason: "positive independent feedback".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    };
    let actor =
        MemoryFeedbackPrincipal::authenticated("consolidation-user", 3, [0x41; 32]).unwrap();
    database
        .record_memory_feedback(
            "tenant-consolidation",
            "consolidation-feedback",
            &feedback_request,
            &actor,
        )
        .unwrap();
    let request = MemoryConsolidationRequest {
        id: Some("encrypted-derived-lesson".into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "consolidation-episode-two".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "consolidation-episode-one".into(),
                version: 1,
            },
        ],
        agent_id: "consolidation-agent".into(),
        content: serde_json::json!({"lesson": "encrypted-consolidation-sensitive-marker"}),
        text: "encrypted consolidation sensitive marker".into(),
        event_time: Some(200),
        deadline_ms: 5_000,
    };
    let manager =
        MemoryFeedbackPrincipal::reviewed("consolidation-manager", 4, [0x42; 32]).unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let database = database.clone();
        let request = request.clone();
        let manager = manager.clone();
        workers.push(std::thread::spawn(move || {
            database
                .consolidate_memory(
                    "tenant-consolidation",
                    "consolidation-create",
                    &request,
                    &manager,
                )
                .unwrap()
        }));
    }
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        responses
            .iter()
            .filter(|response| !response.idempotent_replay)
            .count(),
        1
    );
    assert!(responses.iter().all(|response| response.commit_seq == 4));
    let response = &responses[0];
    assert_eq!(database.commit_seq().unwrap(), 4);
    assert_eq!(
        database.metrics().unwrap().consolidation_memory.memory.used,
        0
    );
    assert_eq!(
        database.metrics().unwrap().consolidation_memory.admissions,
        1
    );

    let proof = database
        .memory_consolidation("tenant-consolidation", &response.id)
        .unwrap();
    assert_eq!(proof.target_memory_id, "encrypted-derived-lesson");
    assert_eq!(proof.feedback_ids.len(), 1);
    assert_eq!(
        proof.source_memories[0].memory_id,
        "consolidation-episode-one"
    );
    assert!(database.metrics().unwrap().query_result_memory.used > 0);
    let proof_copy: MemoryConsolidationRecord = proof.record().clone();
    drop(proof);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert!(matches!(
        database.memory_consolidation("tenant-other", &response.id),
        Err(cogniviumdb::Error::NotFound)
    ));
    let mut drifted = request.clone();
    drifted.text.push_str(" changed");
    assert!(matches!(
        database.consolidate_memory(
            "tenant-consolidation",
            "consolidation-create",
            &drifted,
            &manager,
        ),
        Err(cogniviumdb::Error::Conflict(_))
    ));

    assert_eq!(database.backup(&backup).unwrap().commit_seq, 4);
    drop(database);
    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    let replay = reopened
        .consolidate_memory(
            "tenant-consolidation",
            "consolidation-create",
            &request,
            &manager,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(
        reopened
            .memory_consolidation("tenant-consolidation", &replay.id)
            .unwrap()
            .record(),
        &proof_copy
    );
    drop(reopened);

    let restored_target = parent.path().join("memory-consolidation-restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, config(&restored_target), runtime(provider.clone()),)
            .unwrap()
            .commit_seq,
        4
    );
    let restored =
        EncryptedDatabase::open(config(&restored_target), runtime(provider.clone())).unwrap();
    assert_eq!(
        restored
            .memory_consolidation("tenant-consolidation", &response.id)
            .unwrap()
            .record(),
        &proof_copy
    );
    drop(restored);
    assert_tree_not_plaintext(&target, b"encrypted-consolidation-sensitive-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-consolidation-sensitive-marker");
    assert_tree_not_plaintext(
        &restored_target,
        b"encrypted-consolidation-sensitive-marker",
    );
}

#[test]
fn encrypted_provenance_receipt_unlocks_reviewed_procedure_reinforcement() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("provenance-execution-database");
    let backup = parent.path().join("provenance-execution-backup");
    let restored_target = parent.path().join("provenance-execution-restored");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    let provenance_request = ProvenanceWriteRequest {
        id: Some("encrypted-procedure-provenance".into()),
        kind: "tool".into(),
        external_id: "procedure-runner".into(),
        version: "1".into(),
        digest: "sha256:12345678".into(),
        uri: Some("urn:encrypted-provenance-sensitive-marker".into()),
        producer_system: "encrypted-runtime".into(),
    };
    let workers = (0..4)
        .map(|_| {
            let database = database.clone();
            let request = provenance_request.clone();
            std::thread::spawn(move || {
                database
                    .register_provenance(
                        "tenant-procedure",
                        "procedure-provenance-create",
                        &request,
                    )
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    let provenance_responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        provenance_responses
            .iter()
            .filter(|response| !response.idempotent_replay)
            .count(),
        1
    );
    assert!(
        provenance_responses
            .iter()
            .all(|response| response.commit_seq == 1)
    );
    let provenance_id = provenance_responses[0].id.clone();
    let provenance = database
        .provenance_ref("tenant-procedure", &provenance_id)
        .unwrap();
    assert_eq!(provenance.external_id, "procedure-runner");
    assert!(database.metrics().unwrap().query_result_memory.used > 0);
    let provenance_copy: ExternalProvenanceRef = provenance.reference().clone();
    drop(provenance);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert!(matches!(
        database.provenance_ref("tenant-other", &provenance_id),
        Err(cogniviumdb::Error::NotFound)
    ));
    let mut provenance_drift = provenance_request.clone();
    provenance_drift.version = "2".into();
    assert!(matches!(
        database.register_provenance(
            "tenant-procedure",
            "procedure-provenance-create",
            &provenance_drift,
        ),
        Err(cogniviumdb::Error::Conflict(_))
    ));

    let receipt_request = ExecutionReceiptWriteRequest {
        id: Some("encrypted-procedure-receipt".into()),
        invocation_id: "procedure-invocation".into(),
        producer_system: "encrypted-runtime".into(),
        started_at: 10,
        finished_at: 20,
        input_digest: "sha256:11111111".into(),
        output_digest: "sha256:22222222".into(),
        external_provenance_ids: vec![provenance_id.clone()],
        knowledge_snapshot: Some(1),
        status: "succeeded".into(),
        signature: Some("encrypted-receipt-signature".into()),
    };
    assert!(matches!(
        database.record_execution(
            "tenant-procedure",
            "procedure-provenance-create",
            &receipt_request,
        ),
        Err(cogniviumdb::Error::Conflict(_))
    ));
    let receipt_response = database
        .record_execution(
            "tenant-procedure",
            "procedure-receipt-create",
            &receipt_request,
        )
        .unwrap();
    assert_eq!(receipt_response.commit_seq, 2);
    assert!(
        database
            .record_execution(
                "tenant-other",
                "foreign-provenance-receipt",
                &ExecutionReceiptWriteRequest {
                    id: None,
                    invocation_id: "foreign-invocation".into(),
                    external_provenance_ids: vec![provenance_id.clone()],
                    ..receipt_request.clone()
                },
            )
            .is_err()
    );
    let receipt = database
        .execution_receipt("tenant-procedure", &receipt_response.id)
        .unwrap();
    assert_eq!(receipt.status, "succeeded");
    let receipt_copy: ExecutionReceipt = receipt.receipt().clone();
    drop(receipt);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);

    database
        .upsert_memory(
            "tenant-procedure",
            "procedure-source-create",
            &memory(
                "procedure-source",
                MemoryKind::Procedural,
                "procedure-agent",
                "encrypted procedure source",
                100,
                None,
            ),
        )
        .unwrap();
    let evidence_ingest = database
        .ingest(
            "tenant-procedure",
            "procedure-evidence-ingest",
            ObservationInput {
                subject: "urn:procedure".into(),
                predicate: "validatedBy".into(),
                object: TypedValue::String("reviewer".into()),
                valid_from: 0,
                valid_to: None,
                confidence: 0.99,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: "urn:encrypted-procedure-evidence".into(),
                    content_hash: "sha256:33333333".into(),
                    locator: "line:1".into(),
                    trust: 0.99,
                },
                text: "procedure independently reviewed".into(),
                embedding: vec![1.0, 0.0],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )
        .unwrap();
    let evidence_id = database
        .claim_governance("tenant-procedure", &evidence_ingest.claim_ids[0])
        .unwrap()
        .evidence_ids[0]
        .clone();
    let feedback_target = MemoryFeedbackTarget::Memory {
        memory_id: "procedure-source".into(),
        version: 1,
    };
    for (key, principal, request) in [
        (
            "procedure-task-feedback",
            MemoryFeedbackPrincipal::authenticated("procedure-user-a", 1, [0x11; 32]).unwrap(),
            MemoryFeedbackWriteRequest {
                target: feedback_target.clone(),
                actor_kind: MemoryFeedbackActorKind::Agent,
                signal: MemoryFeedbackSignal::TaskSucceeded,
                reason: "procedure execution succeeded".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: Some(receipt_response.id.clone()),
            },
        ),
        (
            "procedure-second-feedback",
            MemoryFeedbackPrincipal::authenticated("procedure-user-b", 2, [0x22; 32]).unwrap(),
            MemoryFeedbackWriteRequest {
                target: feedback_target.clone(),
                actor_kind: MemoryFeedbackActorKind::User,
                signal: MemoryFeedbackSignal::Correct,
                reason: "independent positive review".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
        ),
        (
            "procedure-reviewed-evidence",
            MemoryFeedbackPrincipal::reviewed("procedure-reviewer", 3, [0x33; 32]).unwrap(),
            MemoryFeedbackWriteRequest {
                target: feedback_target.clone(),
                actor_kind: MemoryFeedbackActorKind::Reviewer,
                signal: MemoryFeedbackSignal::Correct,
                reason: "reviewed evidence confirms procedure".into(),
                evidence_ids: vec![evidence_id],
                execution_receipt_id: None,
            },
        ),
    ] {
        database
            .record_memory_feedback("tenant-procedure", key, &request, &principal)
            .unwrap();
    }
    let manager = MemoryFeedbackPrincipal::reviewed("procedure-manager", 4, [0x44; 32]).unwrap();
    let consolidated = database
        .consolidate_memory(
            "tenant-procedure",
            "procedure-reinforce",
            &MemoryConsolidationRequest {
                id: Some("reinforced-procedure".into()),
                mode: MemoryConsolidationMode::ReinforceProcedure,
                source_memories: vec![MemoryVersionRef {
                    memory_id: "procedure-source".into(),
                    version: 1,
                }],
                agent_id: "procedure-agent".into(),
                content: serde_json::json!({"procedure": "encrypted reinforced procedure"}),
                text: "encrypted reinforced procedure".into(),
                event_time: Some(200),
                deadline_ms: 5_000,
            },
            &manager,
        )
        .unwrap();
    assert_eq!(consolidated.commit_seq, 8);
    let proof = database
        .memory_consolidation("tenant-procedure", &consolidated.id)
        .unwrap();
    assert_eq!(
        proof.execution_receipt_ids,
        vec![receipt_response.id.clone()]
    );
    assert_eq!(proof.feedback_ids.len(), 3);
    drop(proof);

    assert_eq!(database.backup(&backup).unwrap().commit_seq, 8);
    drop(database);
    let reopened = EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap();
    assert_eq!(
        reopened
            .provenance_ref("tenant-procedure", &provenance_id)
            .unwrap()
            .reference(),
        &provenance_copy
    );
    assert_eq!(
        reopened
            .execution_receipt("tenant-procedure", &receipt_response.id)
            .unwrap()
            .receipt(),
        &receipt_copy
    );
    drop(reopened);
    assert_eq!(
        EncryptedDatabase::restore(&backup, config(&restored_target), runtime(provider.clone()))
            .unwrap()
            .commit_seq,
        8
    );
    let restored =
        EncryptedDatabase::open(config(&restored_target), runtime(provider.clone())).unwrap();
    assert_eq!(
        restored
            .execution_receipt("tenant-procedure", &receipt_response.id)
            .unwrap()
            .status,
        "succeeded"
    );
    assert_eq!(
        restored
            .memory_consolidation("tenant-procedure", &consolidated.id)
            .unwrap()
            .target_memory_id,
        "reinforced-procedure"
    );
    drop(restored);
    assert_tree_not_plaintext(&target, b"encrypted-provenance-sensitive-marker");
    assert_tree_not_plaintext(&backup, b"encrypted-provenance-sensitive-marker");
    assert_tree_not_plaintext(&restored_target, b"encrypted-provenance-sensitive-marker");
}

#[tokio::test]
async fn encrypted_memory_http_is_closed_authorized_tenant_scoped_and_wire_governed() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("memory-http-database");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    let keys = ApiKeys::parse(
        "memory-key=tenant-http|subject=agent|allow=memory.read+memory.write+memory.manage,memory-manager=tenant-http|subject=reviewer|allow=memory.manage,memory-reader=tenant-http|allow=memory.read,other-reader=tenant-other|allow=memory.read",
    )
    .unwrap();
    let app = encrypted_database_router(database.clone(), keys.clone(), 2 * 1024 * 1024);
    let narrow = encrypted_knowledge_router(database.clone(), keys, 2 * 1024 * 1024);
    let request = memory(
        "http-memory",
        MemoryKind::Episodic,
        "http-agent",
        "encrypted-memory-http-marker",
        10,
        None,
    );
    let body = serde_json::to_vec(&request).unwrap();

    let forbidden_before_body = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "forbidden")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden_before_body.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 0);

    for missing_or_duplicate in [false, true] {
        let mut builder = Request::builder()
            .method("POST")
            .uri("/v1/memories")
            .header("authorization", "Bearer memory-key")
            .header("content-type", "application/json");
        if missing_or_duplicate {
            builder = builder
                .header("idempotency-key", "duplicate-a")
                .header("idempotency-key", "duplicate-b");
        }
        let response = app
            .clone()
            .oneshot(builder.body(Body::from(body.clone())).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(database.commit_seq().unwrap(), 0);

    let created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-create")
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::CREATED);
    assert_eq!(created.headers()["cache-control"], "private, no-store");
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    let created: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(created.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!((created.version, created.commit_seq), (1, 1));
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);

    let listed = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/memories?agent_id=http-agent")
                .header("authorization", "Bearer memory-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert!(database.metrics().unwrap().query_wire_memory.used > 0);
    let listed: Vec<MemoryRecord> =
        serde_json::from_slice(&to_bytes(listed.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(listed[0].id, "http-memory");

    let searched = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories/search")
                .header("authorization", "Bearer memory-reader")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&MemorySearchRequest {
                        text: Some("encrypted-memory-http-marker".into()),
                        trace: true,
                        ..MemorySearchRequest::default()
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(searched.status(), StatusCode::OK);
    let searched: MemorySearchResponse = serde_json::from_slice(
        &to_bytes(searched.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(searched.records.len(), 1);
    let trace = searched.trace.unwrap();
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_FULLTEXT_INDEX_UNAVAILABLE")
    );

    let isolated = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/memories")
                .header("authorization", "Bearer other-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(isolated.status(), StatusCode::OK);
    let isolated: Vec<MemoryRecord> = serde_json::from_slice(
        &to_bytes(isolated.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(isolated.is_empty());

    let expiry = epoch_millis() + 250;
    let mut ttl_memory = memory(
        "http-ttl-memory",
        MemoryKind::Working,
        "http-ttl-agent",
        "encrypted-memory-http-ttl-marker",
        11,
        None,
    );
    ttl_memory.expires_at = Some(expiry);
    let ttl_created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-ttl-create")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&ttl_memory).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl_created.status(), StatusCode::CREATED);
    assert_eq!(database.commit_seq().unwrap(), 2);
    while epoch_millis() < expiry {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    let ttl_forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories/maintenance/reap-expired")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "http-ttl-forbidden")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl_forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 2);

    let ttl_request = MemoryTtlReapRequest {
        cutoff: Some(expiry),
        max_items: 10,
        ..MemoryTtlReapRequest::default()
    };
    let ttl_body = serde_json::to_vec(&ttl_request).unwrap();
    let ttl_reaped = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories/maintenance/reap-expired")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-ttl-reap")
                .header("content-type", "application/json")
                .body(Body::from(ttl_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl_reaped.status(), StatusCode::OK);
    assert_eq!(ttl_reaped.headers()["cache-control"], "private, no-store");
    let ttl_reaped: MemoryTtlReapResponse = serde_json::from_slice(
        &to_bytes(ttl_reaped.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!((ttl_reaped.reaped, ttl_reaped.commit_seq), (1, 3));
    assert!(!ttl_reaped.idempotent_replay);
    let ttl_replay = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories/maintenance/reap-expired")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-ttl-reap")
                .header("content-type", "application/json")
                .body(Body::from(ttl_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ttl_replay.status(), StatusCode::OK);
    let ttl_replay: MemoryTtlReapResponse = serde_json::from_slice(
        &to_bytes(ttl_replay.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(ttl_replay.idempotent_replay);
    assert_eq!(database.commit_seq().unwrap(), 3);

    let protocol = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/memories")
                .header(PROTOCOL_VERSION_HEADER, "999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(protocol.status(), StatusCode::BAD_REQUEST);
    let feedback_request = MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: "http-memory".into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::User,
        signal: MemoryFeedbackSignal::Helpful,
        reason: "HTTP owner confirmed".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    };
    let feedback_forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-feedback/reviewed")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "http-feedback-forbidden")
                .header("content-type", "application/json")
                .body(Body::from("invalid body must not be parsed"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(feedback_forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 3);
    let feedback_created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-feedback")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-feedback-create")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&feedback_request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(feedback_created.status(), StatusCode::CREATED);
    let feedback_created: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(feedback_created.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(feedback_created.commit_seq, 4);
    let feedback_get = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/memory-feedback/{}", feedback_created.id))
                .header("authorization", "Bearer memory-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(feedback_get.status(), StatusCode::OK);
    let feedback_get: MemoryFeedbackRecord = serde_json::from_slice(
        &to_bytes(feedback_get.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(feedback_get.actor_subject, "agent");
    assert_eq!(
        feedback_get.authority,
        MemoryFeedbackAuthority::Authenticated
    );
    let mut reviewed_request = feedback_request.clone();
    reviewed_request.signal = MemoryFeedbackSignal::Correct;
    let feedback_reviewed = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-feedback/reviewed")
                .header("authorization", "Bearer memory-manager")
                .header("idempotency-key", "http-feedback-reviewed")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&reviewed_request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(feedback_reviewed.status(), StatusCode::CREATED);
    assert_eq!(database.commit_seq().unwrap(), 5);
    let feedback_search = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-feedback/search")
                .header("authorization", "Bearer memory-reader")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&MemoryFeedbackSearchRequest {
                        target: feedback_request.target,
                        after: None,
                        limit: 10,
                        deadline_ms: 1_000,
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(feedback_search.status(), StatusCode::OK);
    let feedback_search: MemoryFeedbackSearchResponse = serde_json::from_slice(
        &to_bytes(feedback_search.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(feedback_search.records.len(), 2);
    assert_eq!(feedback_search.records[1].actor_subject, "reviewer");
    assert_eq!(
        feedback_search.records[1].authority,
        MemoryFeedbackAuthority::Reviewed
    );

    let consolidation_forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-consolidations")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "http-consolidation-forbidden")
                .header("content-type", "application/json")
                .body(Body::from("invalid body must not be parsed"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(consolidation_forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 5);

    let second_source = memory(
        "http-memory-second",
        MemoryKind::Episodic,
        "http-agent",
        "encrypted-memory-http-second-marker",
        12,
        None,
    );
    let second_created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memories")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-create-second")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&second_source).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second_created.status(), StatusCode::CREATED);
    assert_eq!(database.commit_seq().unwrap(), 6);

    let consolidation = MemoryConsolidationRequest {
        id: Some("http-derived-lesson".into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "http-memory-second".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "http-memory".into(),
                version: 1,
            },
        ],
        agent_id: "http-agent".into(),
        content: serde_json::json!({"lesson": "encrypted HTTP derivation"}),
        text: "encrypted HTTP derived lesson".into(),
        event_time: Some(20),
        deadline_ms: 5_000,
    };
    let consolidated = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/memory-consolidations")
                .header("authorization", "Bearer memory-manager")
                .header("idempotency-key", "http-consolidate")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&consolidation).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(consolidated.status(), StatusCode::CREATED);
    assert_eq!(consolidated.headers()["cache-control"], "private, no-store");
    let consolidated: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(consolidated.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!((consolidated.version, consolidated.commit_seq), (1, 7));

    let proof = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/memory-consolidations/{}", consolidated.id))
                .header("authorization", "Bearer memory-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(proof.status(), StatusCode::OK);
    let proof: MemoryConsolidationRecord =
        serde_json::from_slice(&to_bytes(proof.into_body(), 2 * 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(proof.target_memory_id, "http-derived-lesson");
    assert_eq!(proof.feedback_ids.len(), 2);
    assert!(proof.feedback_adjudication_ids.is_empty());

    let adjudication_forbidden = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/v1/memory-feedback/{}/adjudications",
                    feedback_created.id
                ))
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "http-adjudication-forbidden")
                .header("content-type", "application/json")
                .body(Body::from("invalid body must not be parsed"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(adjudication_forbidden.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 7);
    let adjudication_body = serde_json::json!({
        "disposition": "invalidated",
        "expected_revision": 0,
        "expected_revision_commit_seq": feedback_created.commit_seq,
        "reason": "independent encrypted HTTP review"
    });
    let adjudicated = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/v1/memory-feedback/{}/adjudications",
                    feedback_created.id
                ))
                .header("authorization", "Bearer memory-manager")
                .header("idempotency-key", "http-adjudication")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&adjudication_body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(adjudicated.status(), StatusCode::CREATED);
    let adjudicated: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(adjudicated.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!((adjudicated.version, adjudicated.commit_seq), (1, 8));

    let current = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/memory-feedback/{}/adjudication",
                    feedback_created.id
                ))
                .header("authorization", "Bearer memory-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(current.status(), StatusCode::OK);
    let current: MemoryFeedbackAdjudicationState = serde_json::from_slice(
        &to_bytes(current.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(current.disposition, MemoryFeedbackDisposition::Invalidated);
    assert_eq!(
        current.adjudication_id.as_deref(),
        Some(adjudicated.id.as_str())
    );

    let history = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/v1/memory-feedback/{}/adjudications/search",
                    feedback_created.id
                ))
                .header("authorization", "Bearer memory-reader")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"limit":1}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(history.status(), StatusCode::OK);
    let history: MemoryFeedbackAdjudicationSearchResponse = serde_json::from_slice(
        &to_bytes(history.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(history.records[0].id, adjudicated.id);

    let isolated_adjudication = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/v1/memory-feedback/{}/adjudication",
                    feedback_created.id
                ))
                .header("authorization", "Bearer other-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(isolated_adjudication.status(), StatusCode::NOT_FOUND);

    let isolated_proof = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/memory-consolidations/{}", consolidated.id))
                .header("authorization", "Bearer other-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(isolated_proof.status(), StatusCode::NOT_FOUND);

    let narrow_memory = narrow
        .oneshot(
            Request::builder()
                .uri("/v1/memories")
                .header("authorization", "Bearer memory-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(narrow_memory.status(), StatusCode::NOT_FOUND);

    let deleted = app
        .oneshot(
            Request::builder()
                .method("DELETE")
                .uri("/v1/memories/http-memory")
                .header("authorization", "Bearer memory-key")
                .header("idempotency-key", "http-delete")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&DeleteRequest {
                        expected_version: 1,
                        reason: "done".into(),
                    })
                    .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::OK);
    assert_eq!(database.commit_seq().unwrap(), 9);
    drop(database);
    assert_tree_not_plaintext(&target, b"encrypted-memory-http-marker");
    assert!(provider.generates.load(Ordering::SeqCst) > 0);
}

#[tokio::test]
async fn encrypted_provenance_http_is_prebody_authorized_tenant_scoped_and_governed() {
    let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let target = parent.path().join("provenance-http-database");
    let provider = Arc::new(Provider::default());
    let database =
        Arc::new(EncryptedDatabase::open(config(&target), runtime(provider.clone())).unwrap());
    let keys = ApiKeys::parse(
        "runtime-key=tenant-http|subject=runtime|allow=provenance.read+provenance.write+receipt.read+receipt.write,runtime-reader=tenant-http|allow=provenance.read+receipt.read,other-runtime-reader=tenant-other|allow=provenance.read+receipt.read,memory-reader=tenant-http|allow=memory.read",
    )
    .unwrap();
    let app = encrypted_database_router(database.clone(), keys, 2 * 1024 * 1024);

    let forbidden_provenance = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/provenance/refs")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "forbidden-provenance")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden_provenance.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 0);

    let provenance_request = ProvenanceWriteRequest {
        id: Some("http-provenance".into()),
        kind: "tool".into(),
        external_id: "http-runtime-tool".into(),
        version: "1".into(),
        digest: "sha256:12345678".into(),
        uri: Some("urn:http-encrypted-provenance".into()),
        producer_system: "http-runtime".into(),
    };
    let provenance_created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/provenance/refs")
                .header("authorization", "Bearer runtime-key")
                .header("idempotency-key", "http-provenance-create")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&provenance_request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(provenance_created.status(), StatusCode::CREATED);
    let provenance_created: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(provenance_created.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(provenance_created.commit_seq, 1);

    let provenance_get = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/provenance/refs/{}", provenance_created.id))
                .header("authorization", "Bearer runtime-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(provenance_get.status(), StatusCode::OK);
    let provenance_get: ExternalProvenanceRef = serde_json::from_slice(
        &to_bytes(provenance_get.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(provenance_get.external_id, "http-runtime-tool");
    let provenance_isolated = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/provenance/refs/{}", provenance_created.id))
                .header("authorization", "Bearer other-runtime-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(provenance_isolated.status(), StatusCode::NOT_FOUND);

    let forbidden_receipt = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/execution-receipts")
                .header("authorization", "Bearer memory-reader")
                .header("idempotency-key", "forbidden-receipt")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden_receipt.status(), StatusCode::FORBIDDEN);
    assert_eq!(database.commit_seq().unwrap(), 1);

    let receipt_request = ExecutionReceiptWriteRequest {
        id: Some("http-execution-receipt".into()),
        invocation_id: "http-invocation".into(),
        producer_system: "http-runtime".into(),
        started_at: 10,
        finished_at: 20,
        input_digest: "sha256:11111111".into(),
        output_digest: "sha256:22222222".into(),
        external_provenance_ids: vec![provenance_created.id.clone()],
        knowledge_snapshot: Some(1),
        status: "succeeded".into(),
        signature: Some("http-receipt-signature".into()),
    };
    let receipt_created = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/execution-receipts")
                .header("authorization", "Bearer runtime-key")
                .header("idempotency-key", "http-receipt-create")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&receipt_request).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(receipt_created.status(), StatusCode::CREATED);
    let receipt_created: ManagedWriteResponse = serde_json::from_slice(
        &to_bytes(receipt_created.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(receipt_created.commit_seq, 2);

    let receipt_get = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/v1/execution-receipts/{}", receipt_created.id))
                .header("authorization", "Bearer runtime-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(receipt_get.status(), StatusCode::OK);
    let receipt_get: ExecutionReceipt = serde_json::from_slice(
        &to_bytes(receipt_get.into_body(), 2 * 1024 * 1024)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(receipt_get.status, "succeeded");
    let receipt_isolated = app
        .oneshot(
            Request::builder()
                .uri(format!("/v1/execution-receipts/{}", receipt_created.id))
                .header("authorization", "Bearer other-runtime-reader")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(receipt_isolated.status(), StatusCode::NOT_FOUND);
    assert_eq!(database.commit_seq().unwrap(), 2);
    assert_eq!(database.metrics().unwrap().query_result_memory.used, 0);
    assert_eq!(database.metrics().unwrap().query_wire_memory.used, 0);

    drop(database);
    assert_tree_not_plaintext(&target, b"http-runtime-tool");
    assert!(provider.generates.load(Ordering::SeqCst) > 0);
}
