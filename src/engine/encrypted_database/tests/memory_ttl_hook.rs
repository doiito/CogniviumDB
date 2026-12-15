use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::{MemoryKind, MemoryTtlReapRequest, MemoryWriteRequest};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_000_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn working_memory(expires_at: i64) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some("encrypted-memory-expiry".into()),
        kind: MemoryKind::Working,
        agent_id: "encrypted-memory-agent".into(),
        content: serde_json::json!({"temporary": true}),
        text: "encrypted Memory TTL event".into(),
        source_digest: None,
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: Some(expires_at),
        expected_version: None,
    }
}

#[test]
fn encrypted_memory_ttl_routes_nonempty_and_empty_batches_and_restores() {
    let clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[83; 32]).unwrap();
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
                "memory.expiry_batch_committed",
                "encrypted-memory-expiry-index",
            ),
            now_millis(),
        ))
        .unwrap();

    let expiry = now_millis() + 1_000;
    database
        .upsert_memory(
            "tenant-a",
            "encrypted-memory-expiry-create",
            &working_memory(expiry),
        )
        .unwrap();
    clock.advance_to(expiry);
    let request = MemoryTtlReapRequest {
        cutoff: Some(expiry),
        max_items: 1,
        ..MemoryTtlReapRequest::default()
    };
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(expiry);
                barrier.wait();
                database
                    .reap_expired_memories("tenant-a", "encrypted-memory-expiry-reap", &request)
                    .unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let responses = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert!(responses.iter().all(|response| response.reaped == 1));
    assert_eq!(
        responses
            .iter()
            .filter(|response| response.idempotent_replay)
            .count(),
        1
    );
    assert_eq!(responses[0].commit_seq, responses[1].commit_seq);
    let nonempty = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let record = database
        .runtime
        .test_integration_record(nonempty.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 7);
    assert_eq!(
        record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-expiry-index")
    );

    let empty_request = MemoryTtlReapRequest {
        cutoff: Some(expiry),
        max_items: 10,
        ..MemoryTtlReapRequest::default()
    };
    let empty = database
        .reap_expired_memories("tenant-a", "encrypted-memory-expiry-empty", &empty_request)
        .unwrap();
    assert_eq!((empty.scanned, empty.reaped), (0, 0));
    let empty_record = database
        .runtime
        .test_integration_record(empty.commit_seq)
        .unwrap();
    assert_eq!(empty_record.format_version, 7);
    assert_eq!(
        empty_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-expiry-index")
    );
    database.backup(&backup_path).unwrap();
    let head = database.commit_seq().unwrap();
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .reap_expired_memories("tenant-a", "encrypted-memory-expiry-reap", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, nonempty.commit_seq);
    let empty_replay = reopened
        .reap_expired_memories("tenant-a", "encrypted-memory-expiry-empty", &empty_request)
        .unwrap();
    assert!(empty_replay.idempotent_replay);
    assert_eq!(empty_replay.commit_seq, empty.commit_seq);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let restored_manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(restored_manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    let restored_replay = restored
        .reap_expired_memories("tenant-a", "encrypted-memory-expiry-empty", &empty_request)
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, empty.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
