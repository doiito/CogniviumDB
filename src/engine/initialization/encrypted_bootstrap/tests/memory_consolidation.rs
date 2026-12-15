use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;

use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::persistence::load_checkpoint_records;
use crate::engine::{Database, MemoryFeedbackPrincipal};
use crate::model::{
    MemoryConsolidationMode, MemoryConsolidationRequest, MemoryFeedbackActorKind,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind,
    MemoryVersionRef, MemoryWriteRequest,
};

use super::*;

#[test]
fn encrypted_memory_consolidation_wal_uncertainty_replays_one_atomic_derivation() {
    let tenant = "tenant-consolidation-fault";
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    for (key, id) in [
        ("consolidation-source-one", "episode-one"),
        ("consolidation-source-two", "episode-two"),
    ] {
        database
            .upsert_memory(
                tenant,
                key,
                &MemoryWriteRequest {
                    id: Some(id.into()),
                    kind: MemoryKind::Episodic,
                    agent_id: "consolidation-agent".into(),
                    content: serde_json::json!({"source": id}),
                    text: format!("consolidation source {id}"),
                    source_digest: Some("sha256:12345678".into()),
                    provenance_ids: Vec::new(),
                    event_time: Some(100),
                    expires_at: None,
                    expected_version: None,
                },
            )
            .unwrap();
    }
    let actor = MemoryFeedbackPrincipal::authenticated("lesson-user", 7, [0x33; 32]).unwrap();
    database
        .record_memory_feedback(
            tenant,
            "consolidation-feedback",
            &MemoryFeedbackWriteRequest {
                target: MemoryFeedbackTarget::Memory {
                    memory_id: "episode-one".into(),
                    version: 1,
                },
                actor_kind: MemoryFeedbackActorKind::User,
                signal: MemoryFeedbackSignal::Helpful,
                reason: "useful episode".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
            &actor,
        )
        .unwrap();
    let records = load_checkpoint_records(&database.storage, 3).unwrap();
    assert_eq!(records.len(), 3);
    drop(database);

    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let mut bootstrap = EncryptedBootstrap::open_empty(
        directory.path(),
        resources(governor.clone(), provider.clone(), DATABASE_ID),
    )
    .unwrap();
    for (index, record) in records.iter().enumerate() {
        assert_eq!(
            bootstrap
                .wal
                .append(&serde_json::to_vec(record).unwrap())
                .unwrap(),
            u64::try_from(index + 1).unwrap()
        );
    }
    drop(bootstrap);

    let transaction_memory = SharedMemoryBudget::new(32 * 1024 * 1024);
    let runtime = super::memory_ttl::open_runtime(
        &config,
        governor.clone(),
        provider.clone(),
        transaction_memory.clone(),
    );
    let request = MemoryConsolidationRequest {
        id: Some("derived-lesson".into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "episode-two".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "episode-one".into(),
                version: 1,
            },
        ],
        agent_id: "consolidation-agent".into(),
        content: serde_json::json!({"lesson": "encrypted atomic derivation"}),
        text: "encrypted atomic derivation".into(),
        event_time: Some(200),
        deadline_ms: 5_000,
    };
    let manager = MemoryFeedbackPrincipal::reviewed("lesson-manager", 9, [0x44; 32]).unwrap();
    let error = runtime
        .consolidate_memory_with_fault(
            tenant,
            "consolidation-fault-commit",
            &request,
            &manager,
            CommitFault::AfterWalAppend,
        )
        .unwrap_err();
    assert!(matches!(error, Error::RecoveryRequired { .. }));
    assert_eq!(runtime.heads().unwrap(), (4, 3, 3));
    assert_eq!(transaction_memory.usage().used, 0);
    assert!(
        runtime
            .consolidate_memory(tenant, "consolidation-fenced", &request, &manager,)
            .is_err()
    );
    drop(runtime);

    let reopened_memory = SharedMemoryBudget::new(32 * 1024 * 1024);
    let reopened =
        super::memory_ttl::open_runtime(&config, governor, provider, reopened_memory.clone());
    assert_eq!(reopened.heads().unwrap(), (4, 4, 4));
    let replay = reopened
        .consolidate_memory(tenant, "consolidation-fault-commit", &request, &manager)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 4);
    let record = reopened.test_integration_record(replay.commit_seq).unwrap();
    assert_eq!(record.format_version, 1);
    assert!(record.outbox.as_ref().unwrap().hook.is_none());
    assert!(record.supported_format_pair());
    let query_memory = SharedMemoryBudget::new(1024 * 1024);
    let proof = reopened
        .memory_consolidation(tenant, &replay.id, &query_memory)
        .unwrap();
    assert_eq!(proof.target_memory_id, "derived-lesson");
    assert_eq!(proof.feedback_ids.len(), 1);
    drop(proof);
    assert_eq!(query_memory.usage().used, 0);
    assert_eq!(reopened_memory.usage().used, 0);
}
