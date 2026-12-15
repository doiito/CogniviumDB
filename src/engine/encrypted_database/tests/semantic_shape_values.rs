use super::claim_transition_hook_tests::{DATABASE_ID, KEY_ID, Provider, SECURITY_DOMAIN};
use super::*;
use crate::engine::test_tempdir as tempfile;
use crate::model::{
    ContextRegistrationRequest, SemanticDocumentWriteRequest, ShapeSetActivationRequest,
    ShapeSetRegistrationRequest,
};
use serde_json::json;

#[test]
fn encrypted_semantic_shapes_validate_values_before_wal_and_recover() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let context = db
        .register_context(
            "tenant-a",
            "shape-context",
            &ContextRegistrationRequest {
                context_id: "urn:encrypted-shape".into(),
                document: json!({"@context":{"p":"urn:p"}}),
                actor: "admin".into(),
                deadline_ms: 1000,
            },
        )
        .unwrap()
        .resource_id;
    db.register_shape_set("tenant-a","shape-register",&ShapeSetRegistrationRequest {
        shape_set_id:"value".into(),document:json!({"shapes":[{"shape_id":"value","target":"observation","properties":[{"path":"urn:p","min_count":1,"datatype":"string","in":["猫咪"]}]}]}),actor:"admin".into(),deadline_ms:1000,
    }).unwrap();
    db.activate_shape_set(
        "tenant-a",
        "value",
        "shape-activate",
        &ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    let mut request = SemanticDocumentWriteRequest {
        id: Some("document".into()),
        context_hash: context,
        document: json!({"@id":"urn:encrypted-document","p":"incorrect"}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 1000,
    };
    let before = db.metrics().unwrap().state_head;
    assert!(matches!(
        db.upsert_semantic_document("tenant-a", "write", &request),
        Err(Error::InvalidInput(_))
    ));
    let after = db.metrics().unwrap();
    assert_eq!(
        (after.state_head, after.wal_head, after.storage_head),
        (before, before, before)
    );
    assert!(matches!(
        db.upsert_semantic_document("tenant-b", "write", &request),
        Err(Error::NotFound)
    ));
    request.document["p"] = json!("猫咪");
    let written = db
        .upsert_semantic_document("tenant-a", "write", &request)
        .unwrap();
    drop(db);
    let db = EncryptedDatabase::open(config, runtime).unwrap();
    let replay = db
        .upsert_semantic_document("tenant-a", "write", &request)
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
    let result: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        result["processed"]["expanded"]["urn:p"][0]["@value"],
        "猫咪"
    );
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

#[test]
fn encrypted_strict_shape_registration_rejects_unknown_fields_before_wal_and_retries() {
    use crate::engine::tests::semantic_shape_tests::snapshot_files;
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path()).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let runtime = DatabaseRuntime::default()
        .with_encryption_key_provider(Arc::new(Provider::default()))
        .unwrap();
    let db = EncryptedDatabase::open(config.clone(), runtime.clone()).unwrap();
    let mut request = ShapeSetRegistrationRequest {
        shape_set_id: "strict".into(),
        document: json!({"shapes":[{"shape_id":"s","target":"observation","properties":[{"path":"urn:p","max_lenght":3}]}]}),
        actor: "admin".into(),
        deadline_ms: 1000,
    };
    let before = snapshot_files(root.path());
    let head = db.metrics().unwrap().state_head;
    assert!(matches!(
        db.register_shape_set("tenant-a", "register", &request),
        Err(Error::InvalidInput(_))
    ));
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (head, head, head)
    );
    assert_eq!(metrics.transaction_memory.used, 0);
    assert_eq!(snapshot_files(root.path()), before);
    request.document["shapes"][0]["properties"][0] = json!({"path":"urn:p","max_length":3});
    let written = db
        .register_shape_set("tenant-a", "register", &request)
        .unwrap();
    drop(db);
    let db = EncryptedDatabase::open(config, runtime).unwrap();
    let replay = db
        .register_shape_set("tenant-a", "register", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, written.commit_seq);
}
