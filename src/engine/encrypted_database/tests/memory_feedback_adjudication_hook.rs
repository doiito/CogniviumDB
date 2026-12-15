use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::{
    MemoryFeedbackActorKind, MemoryFeedbackAdjudicationRequest, MemoryFeedbackDisposition,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind,
    MemoryWriteRequest,
};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_400_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn source(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "encrypted-feedback-adjudication-event-agent".into(),
        content: serde_json::json!({"source": id}),
        text: format!("encrypted feedback adjudication source {id}"),
        source_digest: Some("sha256:encrypted-feedback-adjudication-event".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn feedback(id: &str) -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: id.into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::User,
        signal: MemoryFeedbackSignal::Helpful,
        reason: format!("encrypted independent feedback for {id}"),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    }
}

fn adjudication(feedback_commit_seq: u64) -> MemoryFeedbackAdjudicationRequest {
    MemoryFeedbackAdjudicationRequest {
        disposition: MemoryFeedbackDisposition::Invalidated,
        expected_revision: 0,
        expected_revision_commit_seq: feedback_commit_seq,
        reason: "encrypted independent governance review".into(),
        evidence_ids: Vec::new(),
        deadline_ms: 5_000,
    }
}

#[test]
fn encrypted_feedback_adjudication_route_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[91; 32]).unwrap();
    let roots = TrustedKeys::from_operator_roots([TrustedKey {
        tenant: "tenant-a".into(),
        key_id: "claim-event-key".into(),
        public_key: key.public_key().as_ref().try_into().unwrap(),
    }])
    .unwrap();
    let config = encrypted_config(&database_path, roots.clone());
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap());
    let actor = MemoryFeedbackPrincipal::authenticated("feedback-actor", 3, [51; 32]).unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager", 4, [52; 32]).unwrap();

    database
        .upsert_memory(
            "tenant-a",
            "encrypted-feedback-adjudication-legacy-source",
            &source("encrypted-feedback-adjudication-legacy-source"),
        )
        .unwrap();
    let legacy_feedback = database
        .record_memory_feedback(
            "tenant-a",
            "encrypted-feedback-adjudication-legacy-feedback",
            &feedback("encrypted-feedback-adjudication-legacy-source"),
            &actor,
        )
        .unwrap();
    let legacy_request = adjudication(legacy_feedback.commit_seq);
    let legacy = database
        .adjudicate_memory_feedback(
            "tenant-a",
            "encrypted-feedback-adjudication-legacy",
            &legacy_feedback.id,
            &legacy_request,
            &manager,
        )
        .unwrap();
    let legacy_record = database
        .runtime
        .test_integration_record(legacy.commit_seq)
        .unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.request_digest.is_some());
    assert!(legacy_record.outbox.as_ref().unwrap().hook.is_none());

    let mut rule_record = hook_record(
        signed_event_change(
            &key,
            "memory.feedback.adjudicated",
            "encrypted-memory-feedback-review-index",
        ),
        now_millis(),
    );
    let rule_sequence = legacy.commit_seq + 1;
    rule_record.commit_seq = rule_sequence;
    rule_record.audit.commit_seq = rule_sequence;
    rule_record.outbox.as_mut().unwrap().commit_seq = rule_sequence;
    database.runtime.test_commit_hook_rule(rule_record).unwrap();
    database
        .upsert_memory(
            "tenant-a",
            "encrypted-feedback-adjudication-routed-source",
            &source("encrypted-feedback-adjudication-routed-source"),
        )
        .unwrap();
    let routed_feedback = database
        .record_memory_feedback(
            "tenant-a",
            "encrypted-feedback-adjudication-routed-feedback",
            &feedback("encrypted-feedback-adjudication-routed-source"),
            &actor,
        )
        .unwrap();
    let request = adjudication(routed_feedback.commit_seq);
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            let manager = manager.clone();
            let feedback_id = routed_feedback.id.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .adjudicate_memory_feedback(
                        "tenant-a",
                        "encrypted-feedback-adjudication-event-create",
                        &feedback_id,
                        &request,
                        &manager,
                    )
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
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
    assert_eq!(responses[0].commit_seq, responses[1].commit_seq);
    let committed = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let record = database
        .runtime
        .test_integration_record(committed.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 11);
    assert!(record.request_digest.is_some());
    assert_eq!(
        record.outbox.as_ref().unwrap().event_type,
        "memory.feedback.adjudicated"
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-feedback-review-index")
    );
    let head = database.commit_seq().unwrap();
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, head);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .adjudicate_memory_feedback(
            "tenant-a",
            "encrypted-feedback-adjudication-event-create",
            &routed_feedback.id,
            &request,
            &manager,
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, committed.commit_seq);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let restored_manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(restored_manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    let restored_replay = restored
        .adjudicate_memory_feedback(
            "tenant-a",
            "encrypted-feedback-adjudication-event-create",
            &routed_feedback.id,
            &request,
            &manager,
        )
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, committed.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
