use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::test_tempdir as tempfile;

fn config(root: &Path) -> DatabaseConfig {
    DatabaseConfig::new(root).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    )
}

#[test]
fn encrypted_evidence_admission_refuses_before_wal_and_retries_original_key() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = tempfile::tempdir().unwrap();
    let config = config(root.path());
    let provider = Arc::new(Provider::default());
    let runtime = || {
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap()
    };
    let db = EncryptedDatabase::open(config.clone(), runtime()).unwrap();
    let before = crate::engine::claim_lifecycle_tests::wal_bytes(root.path());
    let parent = db.resources.resource_governor.retained_memory();
    let usage = parent.usage().used;
    db.runtime.test_evidence_pre_wal_refusal(parent).unwrap();
    assert_eq!(parent.usage().used, usage);
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(root.path()),
        before
    );
    assert_eq!(
        db.ingest("tenant-a", "same-evidence", crate::engine::tests::input())
            .unwrap()
            .commit_seq,
        1
    );
    drop(db);
    let reopened = EncryptedDatabase::open(config, runtime()).unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), 1);
    assert!(
        reopened
            .ingest("tenant-a", "same-evidence", crate::engine::tests::input())
            .unwrap()
            .idempotent_replay
    );
}

#[test]
fn encrypted_large_evidence_body_stays_on_disk_across_reopen() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = tempfile::tempdir().unwrap();
    let config = config(root.path());
    let provider = Arc::new(Provider::default());
    let runtime = || {
        DatabaseRuntime::default()
            .with_encryption_key_provider(provider.clone())
            .unwrap()
    };
    let db = EncryptedDatabase::open(config.clone(), runtime()).unwrap();
    let mut input = crate::engine::tests::input();
    input.evidence.locator = "位置".repeat(64 * 1024);
    db.ingest("tenant-a", "large-evidence", input.clone())
        .unwrap();
    assert!(db.runtime.evidence_state_debug_bytes_for_test().unwrap() < 16 * 1024);
    drop(db);
    let reopened = EncryptedDatabase::open(config, runtime()).unwrap();
    assert!(
        reopened
            .runtime
            .evidence_state_debug_bytes_for_test()
            .unwrap()
            < 16 * 1024
    );
    let result = reopened
        .retrieve(
            "tenant-a",
            &RetrievalRequest {
                query: "knowledge".into(),
                max_hops: 0,
                max_candidates: 16,
                max_evidence: 8,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(result.evidence.len(), 1);
    assert_eq!(result.evidence[0].locator, input.evidence.locator);
}
