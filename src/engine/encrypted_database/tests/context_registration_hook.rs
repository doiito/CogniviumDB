use crate::engine::test_tempdir as tempfile;
use std::sync::{Arc, Barrier};

use cognivium_hook_ir::{TrustedKey, TrustedKeys};
use ring::signature::{Ed25519KeyPair, KeyPair};

use super::claim_transition_hook_tests::{
    DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN, hook_record, signed_event_change,
};
use super::*;
use crate::model::ContextRegistrationRequest;

const BUSINESS_EPOCH_MILLIS: i64 = 1_700_000_700_000;

fn encrypted_config(path: &std::path::Path, roots: TrustedKeys) -> DatabaseConfig {
    let mut config = DatabaseConfig::new(path).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    config.hook_trust_roots = roots;
    config
}

fn context(id: &str) -> ContextRegistrationRequest {
    ContextRegistrationRequest {
        context_id: id.into(),
        document: serde_json::json!({"@context": {"name": "urn:name"}}),
        actor: "encrypted-schema-admin".into(),
        deadline_ms: 5_000,
    }
}

#[test]
fn encrypted_context_event_route_is_atomic_concurrent_restartable_and_restorable() {
    let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
    let root = tempfile::tempdir().unwrap();
    let database_path = root.path().join("database");
    let backup_path = root.path().join("backup");
    let restored_path = root.path().join("restored");
    let key = Ed25519KeyPair::from_seed_unchecked(&[97; 32]).unwrap();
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

    let legacy_request = context("urn:cognivium:encrypted-context-event:legacy");
    let legacy = database
        .runtime
        .register_context(
            "tenant-a",
            "encrypted-context-event-legacy",
            &legacy_request,
        )
        .unwrap();
    let legacy_record = database
        .runtime
        .test_management_record(legacy.commit_seq)
        .unwrap();
    assert_eq!(legacy_record.format_version, 1);
    assert!(legacy_record.outbox.hook.is_none());

    let mut rule_record = hook_record(
        signed_event_change(
            &key,
            "context.registered",
            "encrypted-context-catalog-index",
        ),
        now_millis(),
    );
    let rule_sequence = legacy.commit_seq + 1;
    rule_record.commit_seq = rule_sequence;
    rule_record.audit.commit_seq = rule_sequence;
    rule_record.outbox.as_mut().unwrap().commit_seq = rule_sequence;
    database.runtime.test_commit_hook_rule(rule_record).unwrap();

    let request = context("urn:cognivium:encrypted-context-event:routed");
    let barrier = Arc::new(Barrier::new(3));
    let workers = (0..2)
        .map(|_| {
            let database = database.clone();
            let barrier = barrier.clone();
            let request = request.clone();
            std::thread::spawn(move || {
                let _clock = crate::engine::test_clock::ClockGuard::install(BUSINESS_EPOCH_MILLIS);
                barrier.wait();
                database
                    .runtime
                    .register_context("tenant-a", "encrypted-context-event-routed", &request)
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
        .test_management_record(committed.commit_seq)
        .unwrap();
    assert_eq!(record.format_version, 6);
    assert_eq!(record.outbox.event_type, "context.registered");
    assert_eq!(
        record
            .outbox
            .hook
            .as_ref()
            .and_then(|hook| hook.route.as_deref()),
        Some("encrypted-context-catalog-index")
    );
    assert!(record.supported_format_pair());

    let head = database.commit_seq().unwrap();
    assert_eq!(database.backup(&backup_path).unwrap().commit_seq, head);
    drop(database);

    let reopened = EncryptedDatabase::open(config, runtime.clone()).unwrap();
    let replay = reopened
        .runtime
        .register_context("tenant-a", "encrypted-context-event-routed", &request)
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
        .runtime
        .register_context("tenant-a", "encrypted-context-event-routed", &request)
        .unwrap();
    assert!(restored_replay.idempotent_replay);
    assert_eq!(restored_replay.commit_seq, committed.commit_seq);
    assert_eq!(restored.commit_seq().unwrap(), head);
}
