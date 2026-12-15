use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;

use crate::engine::Database;
use crate::engine::MemoryFeedbackPrincipal;
use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::persistence::load_checkpoint_records;
use crate::model::{
    MemoryFeedbackActorKind, MemoryFeedbackSearchRequest, MemoryFeedbackSignal,
    MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind, MemoryWriteRequest,
};

use super::*;

#[test]
fn encrypted_memory_feedback_wal_uncertainty_replays_one_immutable_record() {
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    database
        .upsert_memory(
            "tenant-feedback-fault",
            "feedback-source-create",
            &MemoryWriteRequest {
                id: Some("feedback-source".into()),
                kind: MemoryKind::Episodic,
                agent_id: "feedback-agent".into(),
                content: serde_json::json!({"marker": "feedback-fault-source"}),
                text: "feedback fault source".into(),
                source_digest: Some("sha256:12345678".into()),
                provenance_ids: Vec::new(),
                event_time: Some(100),
                expires_at: None,
                expected_version: None,
            },
        )
        .unwrap();
    let records = load_checkpoint_records(&database.storage, 1).unwrap();
    assert_eq!(records.len(), 1);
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
    assert_eq!(
        bootstrap
            .wal
            .append(&serde_json::to_vec(&records[0]).unwrap())
            .unwrap(),
        1
    );
    drop(bootstrap);

    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = super::memory_ttl::open_runtime(
        &config,
        governor.clone(),
        provider.clone(),
        transaction_memory.clone(),
    );
    let request = MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: "feedback-source".into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::Reviewer,
        signal: MemoryFeedbackSignal::Correct,
        reason: "reviewed before WAL uncertainty".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    };
    let principal = MemoryFeedbackPrincipal::reviewed("reviewer-fault", 11, [0x44; 32]).unwrap();
    let error = runtime
        .record_memory_feedback_with_fault(
            "tenant-feedback-fault",
            "feedback-fault-commit",
            &request,
            &principal,
            CommitFault::AfterWalAppend,
        )
        .unwrap_err();
    assert!(matches!(error, Error::RecoveryRequired { .. }));
    assert_eq!(runtime.heads().unwrap(), (2, 1, 1));
    assert_eq!(transaction_memory.usage().used, 0);
    assert!(
        runtime
            .record_memory_feedback(
                "tenant-feedback-fault",
                "feedback-fenced",
                &request,
                &principal,
            )
            .is_err()
    );
    drop(runtime);

    let reopened_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let reopened =
        super::memory_ttl::open_runtime(&config, governor, provider, reopened_memory.clone());
    assert_eq!(reopened.heads().unwrap(), (2, 2, 2));
    let replay = reopened
        .record_memory_feedback(
            "tenant-feedback-fault",
            "feedback-fault-commit",
            &request,
            &principal,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, 2);
    let record = reopened.test_integration_record(replay.commit_seq).unwrap();
    assert_eq!(record.format_version, 1);
    assert!(record.outbox.as_ref().unwrap().hook.is_none());
    assert!(record.supported_format_pair());
    let query_memory = SharedMemoryBudget::new(1024 * 1024);
    let stored = reopened
        .memory_feedback("tenant-feedback-fault", &replay.id, &query_memory)
        .unwrap();
    assert_eq!(stored.actor_subject, "reviewer-fault");
    assert_eq!(stored.commit_seq, 2);
    drop(stored);
    assert_eq!(query_memory.usage().used, 0);
    let page = reopened
        .search_memory_feedback(
            "tenant-feedback-fault",
            &MemoryFeedbackSearchRequest {
                target: request.target,
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
            &query_memory,
        )
        .unwrap();
    assert_eq!(page.records.len(), 1);
    drop(page);
    assert_eq!(query_memory.usage().used, 0);
    assert_eq!(reopened_memory.usage().used, 0);
}
