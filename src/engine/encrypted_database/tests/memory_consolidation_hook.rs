use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::{
    MemoryConsolidationMode, MemoryConsolidationRequest, MemoryFeedbackActorKind,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryKind,
    MemoryVersionRef, MemoryWriteRequest,
};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_200_000;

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
        agent_id: "encrypted-consolidation-event-agent".into(),
        content: serde_json::json!({"source": id}),
        text: format!("encrypted consolidation source {id}"),
        source_digest: Some("sha256:encrypted-consolidation-event".into()),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

fn request() -> MemoryConsolidationRequest {
    MemoryConsolidationRequest {
        id: Some("encrypted-consolidation-event-target".into()),
        mode: MemoryConsolidationMode::DeriveLesson,
        source_memories: vec![
            MemoryVersionRef {
                memory_id: "encrypted-consolidation-source-two".into(),
                version: 1,
            },
            MemoryVersionRef {
                memory_id: "encrypted-consolidation-source-one".into(),
                version: 1,
            },
        ],
        agent_id: "encrypted-consolidation-event-agent".into(),
        content: serde_json::json!({"lesson": "encrypted-consolidation-event"}),
        text: "encrypted consolidation event lesson".into(),
        event_time: Some(200),
        deadline_ms: 5_000,
    }
}

#[test]
fn encrypted_consolidation_route_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[87; 32]).unwrap();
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
                "memory.consolidated",
                "encrypted-memory-consolidation-index",
            ),
            now_millis(),
        ))
        .unwrap();
    for (key, id) in [
        (
            "encrypted-consolidation-source-one",
            "encrypted-consolidation-source-one",
        ),
        (
            "encrypted-consolidation-source-two",
            "encrypted-consolidation-source-two",
        ),
    ] {
        database
            .upsert_memory("tenant-a", key, &source(id))
            .unwrap();
    }
    let actor = MemoryFeedbackPrincipal::authenticated("reviewer", 3, [51; 32]).unwrap();
    database
        .record_memory_feedback(
            "tenant-a",
            "encrypted-consolidation-feedback",
            &MemoryFeedbackWriteRequest {
                target: MemoryFeedbackTarget::Memory {
                    memory_id: "encrypted-consolidation-source-one".into(),
                    version: 1,
                },
                actor_kind: MemoryFeedbackActorKind::User,
                signal: MemoryFeedbackSignal::Helpful,
                reason: "independent validation".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
            &actor,
        )
        .unwrap();
    let manager = MemoryFeedbackPrincipal::reviewed("manager", 4, [52; 32]).unwrap();
    let request = request();
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            let manager = manager.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .consolidate_memory(
                        "tenant-a",
                        "encrypted-consolidation-event-create",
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
    assert_eq!(record.format_version, 9);
    assert_eq!(
        record.outbox.as_ref().unwrap().event_type,
        "memory.consolidated"
    );
    assert_eq!(
        record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-consolidation-index")
    );
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, 5);
    let head = database.commit_seq().unwrap();
    assert_eq!(head, 5);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .consolidate_memory(
            "tenant-a",
            "encrypted-consolidation-event-create",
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
        .consolidate_memory(
            "tenant-a",
            "encrypted-consolidation-event-create",
            &request,
            &manager,
        )
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, committed.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
