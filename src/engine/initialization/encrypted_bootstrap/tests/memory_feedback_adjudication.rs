use crate::engine::test_tempdir as tempfile;
use std::sync::Arc;

use cognivium_common::SharedMemoryBudget;

use crate::engine::encrypted_index_commit::CommitFault;
use crate::engine::persistence::load_checkpoint_records;
use crate::engine::{Database, MemoryFeedbackPrincipal};
use crate::model::{
    MemoryFeedbackActorKind, MemoryFeedbackAdjudicationRequest,
    MemoryFeedbackAdjudicationSearchRequest, MemoryFeedbackDisposition, MemoryFeedbackSignal,
    MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind, MemoryWriteRequest,
};

use super::*;

#[test]
fn encrypted_feedback_adjudication_wal_uncertainty_recovers_one_revision() {
    let tenant = "tenant-adjudication-fault";
    let plaintext_root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let database = Database::open(DatabaseConfig::new(plaintext_root.path())).unwrap();
    database
        .upsert_memory(
            tenant,
            "adjudication-memory",
            &MemoryWriteRequest {
                id: Some("adjudication-source".into()),
                kind: MemoryKind::Episodic,
                agent_id: "agent-a".into(),
                content: serde_json::json!({"source": "adjudication"}),
                text: "adjudication source".into(),
                source_digest: Some("sha256:12345678".into()),
                provenance_ids: Vec::new(),
                event_time: Some(100),
                expires_at: None,
                expected_version: None,
            },
        )
        .unwrap();
    let actor = MemoryFeedbackPrincipal::authenticated("feedback-actor", 1, [1; 32]).unwrap();
    let feedback = database
        .record_memory_feedback(
            tenant,
            "adjudication-feedback",
            &MemoryFeedbackWriteRequest {
                target: MemoryFeedbackTarget::Memory {
                    memory_id: "adjudication-source".into(),
                    version: 1,
                },
                actor_kind: MemoryFeedbackActorKind::User,
                signal: MemoryFeedbackSignal::Helpful,
                reason: "initial positive signal".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
            &actor,
        )
        .unwrap();
    let records = load_checkpoint_records(&database.storage, feedback.commit_seq).unwrap();
    assert_eq!(records.len(), 2);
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

    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = super::memory_ttl::open_runtime(
        &config,
        governor.clone(),
        provider.clone(),
        transaction_memory.clone(),
    );
    let request = MemoryFeedbackAdjudicationRequest {
        disposition: MemoryFeedbackDisposition::Invalidated,
        expected_revision: 0,
        expected_revision_commit_seq: feedback.commit_seq,
        reason: "independent review rejected the signal".into(),
        evidence_ids: Vec::new(),
        deadline_ms: 5_000,
    };
    let reviewer = MemoryFeedbackPrincipal::reviewed("feedback-reviewer", 2, [2; 32]).unwrap();
    let error = runtime
        .adjudicate_memory_feedback_with_fault(
            tenant,
            "adjudication-fault",
            &feedback.id,
            &request,
            &reviewer,
            CommitFault::AfterWalAppend,
        )
        .unwrap_err();
    assert!(matches!(error, Error::RecoveryRequired { .. }));
    assert_eq!(runtime.heads().unwrap(), (3, 2, 2));
    assert_eq!(transaction_memory.usage().used, 0);
    drop(runtime);

    let reopened_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let reopened =
        super::memory_ttl::open_runtime(&config, governor, provider, reopened_memory.clone());
    assert_eq!(reopened.heads().unwrap(), (3, 3, 3));
    let replay = reopened
        .adjudicate_memory_feedback(
            tenant,
            "adjudication-fault",
            &feedback.id,
            &request,
            &reviewer,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.version, 1);
    let query_memory = SharedMemoryBudget::new(1024 * 1024);
    let current = reopened
        .memory_feedback_adjudication(tenant, &feedback.id, &query_memory)
        .unwrap();
    assert_eq!(current.disposition, MemoryFeedbackDisposition::Invalidated);
    assert_eq!(current.revision, 1);
    drop(current);
    assert_eq!(query_memory.usage().used, 0);
    let page = reopened
        .search_memory_feedback_adjudications(
            tenant,
            &feedback.id,
            &MemoryFeedbackAdjudicationSearchRequest {
                after: None,
                limit: 1,
                deadline_ms: 1_000,
            },
            &query_memory,
        )
        .unwrap();
    assert_eq!(page.records.len(), 1);
    assert_eq!(page.records[0].id, replay.id);
    drop(page);
    assert_eq!(query_memory.usage().used, 0);
    assert_eq!(reopened_memory.usage().used, 0);
}
