use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::{
    MemoryFeedbackActorKind, MemoryFeedbackSignal, MemoryFeedbackTarget,
    MemoryFeedbackWriteRequest, MemoryKind, MemoryWriteRequest,
};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_300_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn source() -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some("encrypted-feedback-event-target".into()),
        kind: MemoryKind::Episodic,
        agent_id: "encrypted-feedback-event-agent".into(),
        content: serde_json::json!({"source": "encrypted-feedback-event"}),
        text: "encrypted feedback event source".into(),
        source_digest: Some("sha256:encrypted-feedback-event".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn feedback() -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: "encrypted-feedback-event-target".into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::Reviewer,
        signal: MemoryFeedbackSignal::Correct,
        reason: "encrypted independent feedback".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    }
}

#[test]
fn encrypted_feedback_route_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[89; 32]).unwrap();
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
    database
        .runtime
        .test_commit_hook_rule(hook_record(
            signed_event_change(
                &key,
                "memory.feedback.recorded",
                "encrypted-memory-feedback-index",
            ),
            now_millis(),
        ))
        .unwrap();
    database
        .upsert_memory("tenant-a", "encrypted-feedback-event-source", &source())
        .unwrap();
    let request = feedback();
    let principal = MemoryFeedbackPrincipal::reviewed("reviewer", 4, [61; 32]).unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            let principal = principal.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .record_memory_feedback(
                        "tenant-a",
                        "encrypted-feedback-event-create",
                        &request,
                        &principal,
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
    assert_eq!(record.format_version, 10);
    assert_eq!(
        record.outbox.as_ref().unwrap().event_type,
        "memory.feedback.recorded"
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-feedback-index")
    );
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, 3);
    let head = database.commit_seq().unwrap();
    assert_eq!(head, 3);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .record_memory_feedback(
            "tenant-a",
            "encrypted-feedback-event-create",
            &request,
            &principal,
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
        .record_memory_feedback(
            "tenant-a",
            "encrypted-feedback-event-create",
            &request,
            &principal,
        )
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, committed.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
