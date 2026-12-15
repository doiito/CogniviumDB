use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::test_tempdir as tempfile;
use crate::engine::tests::{
    semantic_shape_terms_tests::{assert_source, schema, write},
    semantic_shape_tests::snapshot_files,
};
use crate::model::ShapeSetActivationRequest;
use serde_json::json;

#[test]
fn encrypted_semantic_shape_terms_preserve_numbers_reject_without_wal_retry_and_recover() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let (context, shape) = schema();
    let context = db
        .register_context("tenant-a", "context", &context)
        .unwrap()
        .resource_id;
    db.register_shape_set("tenant-a", "shape", &shape).unwrap();
    db.activate_shape_set(
        "tenant-a",
        "terms",
        "activate",
        &ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    let correct = write(context);
    let mut bad = correct.clone();
    bad.document["q"][1] = json!(2);
    let files = snapshot_files(root.path());
    assert!(matches!(
        db.upsert_semantic_document("tenant-a", "write", &bad),
        Err(Error::InvalidInput(_))
    ));
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.state_head, metrics.storage_head, metrics.wal_head),
        (3, 3, 3)
    );
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(snapshot_files(root.path()), files);
    assert!(matches!(
        db.upsert_semantic_document("tenant-b", "write", &correct),
        Err(Error::NotFound)
    ));
    let written = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert_eq!(written.commit_seq, 4);
    drop(db);
    let db = EncryptedDatabase::open(config, runtime).unwrap();
    let replay = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, written.commit_seq);
    let bytes = db
        .encode_semantic_document(
            "tenant-a",
            "document",
            None,
            cognivium_common::Deadline::unbounded(),
        )
        .unwrap();
    let stored: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_source(&stored["source_document"], &correct.document);
    assert_eq!(stored["shape_generations"]["terms"], 1);
    assert!(matches!(
        db.encode_semantic_document(
            "tenant-b",
            "document",
            None,
            cognivium_common::Deadline::unbounded()
        ),
        Err(Error::NotFound)
    ));
}
