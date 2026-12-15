use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::{DeleteRequest, MemoryKind, MemoryWriteRequest};

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_100_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn memory(expected_version: Option<u64>, text: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some("encrypted-memory-event".into()),
        kind: MemoryKind::Episodic,
        agent_id: "encrypted-memory-agent".into(),
        content: serde_json::json!({"text": text}),
        text: text.into(),
        source_digest: Some("sha256:encrypted-memory-event-test".into()),
        provenance_ids: Vec::new(),
        event_time: None,
        expires_at: None,
        expected_version,
    }
}

#[test]
fn encrypted_memory_mutations_route_and_replay_across_restart_and_restore() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[85; 32]).unwrap();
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
            signed_event_change(&key, "memory.changed", "encrypted-memory-change-index"),
            now_millis(),
        ))
        .unwrap();

    let create_request = memory(None, "created");
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = create_request.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .upsert_memory("tenant-a", "encrypted-memory-event-create", &request)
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
    let created = responses
        .into_iter()
        .find(|response| !response.idempotent_replay)
        .unwrap();
    let create_record = database
        .runtime
        .test_integration_record(created.commit_seq)
        .unwrap();
    assert_eq!(create_record.format_version, 8);
    assert_eq!(
        create_record.outbox.as_ref().unwrap().event_type,
        "memory.changed"
    );
    assert_eq!(
        create_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-change-index")
    );

    let updated = database
        .upsert_memory(
            "tenant-a",
            "encrypted-memory-event-update",
            &memory(Some(1), "updated"),
        )
        .unwrap();
    let update_record = database
        .runtime
        .test_integration_record(updated.commit_seq)
        .unwrap();
    assert_eq!(update_record.format_version, 8);
    assert_eq!(
        update_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-memory-change-index")
    );

    let delete_request = DeleteRequest {
        expected_version: 2,
        reason: "encrypted Memory Event test".into(),
    };
    let deleted = database
        .delete_memory(
            "tenant-a",
            "encrypted-memory-event",
            "encrypted-memory-event-delete",
            &delete_request,
        )
        .unwrap();
    let delete_record = database
        .runtime
        .test_integration_record(deleted.commit_seq)
        .unwrap();
    assert_eq!(delete_record.format_version, 8);
    assert_eq!(
        delete_record.outbox.as_ref().unwrap().event_type,
        "memory.deleted"
    );
    assert_eq!(
        delete_record
            .outbox
            .as_ref()
            .and_then(|outbox| outbox.hook.as_ref())
            .and_then(|hook| hook.route.as_deref()),
        None
    );

    database.backup(&backup_path).unwrap();
    let head = database.commit_seq().unwrap();
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let create_replay = reopened
        .upsert_memory("tenant-a", "encrypted-memory-event-create", &create_request)
        .unwrap();
    assert!(create_replay.idempotent_replay);
    assert_eq!(create_replay.commit_seq, created.commit_seq);
    let delete_replay = reopened
        .delete_memory(
            "tenant-a",
            "encrypted-memory-event",
            "encrypted-memory-event-delete",
            &delete_request,
        )
        .unwrap();
    assert!(delete_replay.idempotent_replay);
    assert_eq!(delete_replay.commit_seq, deleted.commit_seq);
    assert_eq!(reopened.commit_seq().unwrap(), head);
    drop(reopened);

    let restored_config = encrypted_config(&restored_path, roots);
    let restored_manifest =
        EncryptedDatabase::restore(&backup_path, restored_config.clone(), runtime.clone()).unwrap();
    assert_eq!(restored_manifest.commit_seq, head);
    let restored = EncryptedDatabase::open(restored_config, runtime).unwrap();
    let restored_replay = restored
        .delete_memory(
            "tenant-a",
            "encrypted-memory-event",
            "encrypted-memory-event-delete",
            &delete_request,
        )
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, deleted.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
