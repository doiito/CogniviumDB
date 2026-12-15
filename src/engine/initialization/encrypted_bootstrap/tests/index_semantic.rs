use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_resource_governor::DeviceIoGovernor;

use crate::engine::initialization::encrypted_bootstrap::index_runtime::EncryptedDatabaseRuntime;
use crate::engine::memory_consolidation_memory::MemoryConsolidationMemory;
use crate::engine::{DatabaseConfig, Error};
use crate::model::{SemanticDocumentWriteRequest, SemanticProjectionStatus};

use super::index_build_support::key_activity;
use super::*;

pub(super) struct EncryptedSemanticFixture<'a> {
    pub config: &'a DatabaseConfig,
    pub governor: DeviceIoGovernor,
    pub provider: &'a Arc<FakeProvider>,
    pub index_memory: &'a IndexMemoryRuntime,
    pub metadata_memory: &'a SharedMemoryBudget,
    pub paged_vector: &'a PagedVectorResources,
    pub paged_fulltext: &'a PagedFullTextResources,
    pub transaction_memory: &'a SharedMemoryBudget,
    pub context_hash: &'a str,
    pub projection_set_id: &'a str,
}

pub(super) fn assert_encrypted_semantic_lifecycle(
    runtime: EncryptedDatabaseRuntime,
    fixture: EncryptedSemanticFixture<'_>,
) {
    let request = semantic_request(fixture.context_hash, fixture.projection_set_id, None, true);
    drop(runtime);

    let constrained_memory = SharedMemoryBudget::new(1);
    let constrained = reopen(&fixture, constrained_memory.clone());
    let before_constrained = key_activity(fixture.provider);
    let error = constrained
        .upsert_semantic_document("tenant-build", "encrypted-semantic-constrained", &request)
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } if code == "CONTEXT_MEMORY"),
        "unexpected constrained semantic error: {error:?}"
    );
    assert_eq!(constrained.heads().unwrap(), (31, 31, 31));
    assert_eq!(key_activity(fixture.provider), before_constrained);
    drop(constrained);
    assert_eq!(constrained_memory.usage().used, 0);

    let runtime = reopen(&fixture, fixture.transaction_memory.clone());
    let committed = runtime
        .upsert_semantic_document("tenant-build", "encrypted-semantic-1", &request)
        .unwrap();
    assert_eq!(committed.version, 1);
    assert_eq!(committed.commit_seq, 32);
    assert_eq!(runtime.heads().unwrap(), (32, 32, 32));
    let current = runtime
        .semantic_document_snapshot("tenant-build", "encrypted-employee-1")
        .unwrap();
    assert_eq!(
        current.projection_status,
        SemanticProjectionStatus::Succeeded
    );
    assert!(
        runtime
            .semantic_derived_snapshot("tenant-build", "encrypted-employee-1")
            .unwrap()
            .iter()
            .any(|entry| entry.statement.object == "urn:type:Person")
    );
    let rows = runtime
        .semantic_projection_rows("tenant-build", "encrypted-employee-1")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].row.fields.get("name"),
        Some(&serde_json::json!("Ada"))
    );
    let memory_after_first = runtime
        .semantic_state_memory(
            "encrypted-employee-1",
            "tenant-build",
            fixture.projection_set_id,
            1,
        )
        .unwrap();
    assert!(memory_after_first.0 > 0);
    assert!(memory_after_first.1 > 0);
    assert!(memory_after_first.2 > 0);
    assert_eq!(fixture.transaction_memory.usage().used, 0);

    let before_replay = key_activity(fixture.provider);
    let replay = runtime
        .upsert_semantic_document("tenant-build", "encrypted-semantic-1", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, committed.trace_id);
    assert_eq!(key_activity(fixture.provider), before_replay);
    assert_eq!(
        runtime
            .semantic_state_memory(
                "encrypted-employee-1",
                "tenant-build",
                fixture.projection_set_id,
                1,
            )
            .unwrap(),
        memory_after_first
    );

    let failed_request = semantic_request(
        fixture.context_hash,
        fixture.projection_set_id,
        Some(1),
        false,
    );
    let failed = runtime
        .upsert_semantic_document("tenant-build", "encrypted-semantic-2", &failed_request)
        .unwrap();
    assert_eq!(failed.version, 2);
    assert_eq!(failed.commit_seq, 33);
    assert_eq!(runtime.heads().unwrap(), (33, 33, 33));
    let current = runtime
        .semantic_document_snapshot("tenant-build", "encrypted-employee-1")
        .unwrap();
    assert_eq!(current.version, 2);
    assert_eq!(current.projection_status, SemanticProjectionStatus::Failed);
    assert_eq!(
        current.projection_error_code.as_deref(),
        Some("PROJECTION_FAILED")
    );
    let rows = runtime
        .semantic_projection_rows("tenant-build", "encrypted-employee-1")
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].system_to, Some(33));
    let history = runtime
        .semantic_document_history("tenant-build", "encrypted-employee-1")
        .unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].system_to, Some(33));
    assert_eq!(history[1].system_to, None);
    let committed_memory = runtime
        .semantic_state_memory(
            "encrypted-employee-1",
            "tenant-build",
            fixture.projection_set_id,
            1,
        )
        .unwrap();
    assert!(committed_memory.0 > memory_after_first.0);
    assert!(committed_memory.1 > 0);
    assert_eq!(committed_memory.2, memory_after_first.2);
    assert_eq!(fixture.transaction_memory.usage().used, 0);
    drop(runtime);

    let runtime = reopen(&fixture, fixture.transaction_memory.clone());
    assert_eq!(runtime.heads().unwrap(), (33, 33, 33));
    assert_eq!(
        runtime
            .semantic_document_snapshot("tenant-build", "encrypted-employee-1")
            .unwrap()
            .projection_status,
        SemanticProjectionStatus::Failed
    );
    assert_eq!(
        runtime
            .semantic_document_history("tenant-build", "encrypted-employee-1")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        runtime
            .semantic_projection_rows("tenant-build", "encrypted-employee-1")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        runtime
            .semantic_state_memory(
                "encrypted-employee-1",
                "tenant-build",
                fixture.projection_set_id,
                1,
            )
            .unwrap(),
        committed_memory
    );
    let before_reopened_replays = key_activity(fixture.provider);
    for (key, request, expected_version) in [
        ("encrypted-semantic-1", &request, 1),
        ("encrypted-semantic-2", &failed_request, 2),
    ] {
        let replay = runtime
            .upsert_semantic_document("tenant-build", key, request)
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.version, expected_version);
    }
    assert_eq!(key_activity(fixture.provider), before_reopened_replays);
    assert_eq!(fixture.transaction_memory.usage().used, 0);
    drop(runtime);
}

fn semantic_request(
    context_hash: &str,
    projection_set_id: &str,
    expected_version: Option<u64>,
    include_name: bool,
) -> SemanticDocumentWriteRequest {
    let mut document = serde_json::json!({
        "@id": "urn:employee:encrypted:1",
        "@type": "Employee",
        "state": "active"
    });
    if include_name {
        document["name"] = serde_json::json!("Ada");
    }
    SemanticDocumentWriteRequest {
        id: Some("encrypted-employee-1".into()),
        context_hash: context_hash.into(),
        document,
        ontology_id: Some("encrypted-people".into()),
        projection_set_id: Some(projection_set_id.into()),
        expected_version,
        deadline_ms: 30_000,
    }
}

fn reopen(
    fixture: &EncryptedSemanticFixture<'_>,
    transaction_memory: SharedMemoryBudget,
) -> EncryptedDatabaseRuntime {
    let catalog = SharedMemoryBudget::new(fixture.config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog.clone());
    let replayed = EncryptedBootstrap::open_nonempty_replayed(
        fixture.config,
        resources(
            fixture.governor.clone(),
            fixture.provider.clone(),
            DATABASE_ID,
        ),
        replay_resources(fixture.config, &catalog, &replay_memory),
    )
    .unwrap();
    replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: fixture.index_memory,
                metadata_memory: fixture.metadata_memory,
                paged_vector: fixture.paged_vector,
                paged_fulltext: fixture.paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory,
        )
        .unwrap()
}
