use super::*;
use serde_json::json;

#[test]
fn semantic_shapes_unwrap_values_retry_reopen_and_isolate_tenants() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let context = db
        .register_context(
            "tenant-a",
            "context",
            &ContextRegistrationRequest {
                context_id: "urn:shape-context".into(),
                document: json!({"@context":{"p":"urn:p"}}),
                actor: "schema-admin".into(),
                deadline_ms: 1000,
            },
        )
        .unwrap()
        .resource_id;
    let shape = ShapeSetRegistrationRequest {
        shape_set_id: "contract".into(),
        document: json!({"shapes":[{"shape_id":"value","target":"observation","properties":[{
            "path":"urn:p","min_count":1,"datatype":"string","min_length":2,"max_length":3,"in":["猫咪"]}]}]}),
        actor: "schema-admin".into(),
        deadline_ms: 1000,
    };
    db.register_shape_set("tenant-a", "shape-1", &shape)
        .unwrap();
    db.activate_shape_set(
        "tenant-a",
        "contract",
        "activate-1",
        &ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    let mut request = SemanticDocumentWriteRequest {
        id: Some("document".into()),
        context_hash: context,
        document: json!({"@id":"urn:subject","p":17}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 1000,
    };
    let head = db.state.read().unwrap().commit_seq;
    assert!(matches!(
        db.upsert_semantic_document("tenant-a", "write", &request),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, head);
    assert!(matches!(
        db.upsert_semantic_document("tenant-b", "write", &request),
        Err(Error::NotFound)
    ));
    request.document["p"] = json!("猫咪");
    let written = db
        .upsert_semantic_document("tenant-a", "write", &request)
        .unwrap();
    assert!(!written.idempotent_replay);
    let stored = db.semantic_document("tenant-a", "document", None).unwrap();
    assert_eq!(stored.processed.expanded["urn:p"][0]["@value"], "猫咪");
    assert_eq!(stored.shape_generations["contract"], 1);
    assert!(matches!(
        db.semantic_document("tenant-b", "document", None),
        Err(Error::NotFound)
    ));
    db.register_shape_set("tenant-a", "shape-2", &shape)
        .unwrap();
    {
        let registered = db.shape_sets("tenant-a").unwrap();
        assert_eq!(registered.len(), 2);
        assert_eq!(registered[0].content_hash, registered[1].content_hash);
        assert!(
            registered
                .iter()
                .all(|s| s.processing_profile == "cognivium-shape-core-5")
        );
    }
    db.activate_shape_set(
        "tenant-a",
        "contract",
        "activate-2",
        &ShapeSetActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
            actor: "schema-admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    drop(db);
    let reopened = Database::open(config).unwrap();
    let replay = reopened
        .upsert_semantic_document("tenant-a", "write", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, written.commit_seq);
    assert_eq!(
        reopened
            .semantic_document("tenant-a", "document", None)
            .unwrap()
            .shape_generations["contract"],
        1
    );
    request.id = Some("second".into());
    request.document["@id"] = json!("urn:second");
    reopened
        .upsert_semantic_document("tenant-a", "write-second", &request)
        .unwrap();
    assert_eq!(
        reopened
            .semantic_document("tenant-a", "second", None)
            .unwrap()
            .shape_generations["contract"],
        2
    );
}

pub(in crate::engine) fn snapshot_files(
    root: &std::path::Path,
) -> std::collections::BTreeMap<std::path::PathBuf, [u8; 32]> {
    fn walk(
        root: &std::path::Path,
        here: &std::path::Path,
        rows: &mut std::collections::BTreeMap<std::path::PathBuf, [u8; 32]>,
    ) {
        for entry in std::fs::read_dir(here).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            assert!(!kind.is_symlink());
            if kind.is_dir() {
                walk(root, &path, rows);
            } else {
                rows.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    *blake3::hash(&std::fs::read(&path).unwrap()).as_bytes(),
                );
            }
        }
    }
    let mut rows = std::collections::BTreeMap::new();
    walk(root, root, &mut rows);
    rows
}

#[test]
fn strict_shape_registration_rejects_unknown_fields_without_wal_or_generation_and_retries() {
    for level in 0..3 {
        let root = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(root.path());
        let db = Database::open(config.clone()).unwrap();
        let document = serde_json::json!({"shapes":[{"shape_id":"s","target":"observation","properties":[{"path":"urn:p","max_length":3}]}]});
        let mut request = ShapeSetRegistrationRequest {
            shape_set_id: "strict".into(),
            document: document.clone(),
            actor: "admin".into(),
            deadline_ms: 1000,
        };
        match level {
            0 => request.document["script"] = serde_json::json!("private"),
            1 => request.document["shapes"][0]["closedx"] = serde_json::json!(true),
            _ => {
                request.document["shapes"][0]["properties"][0]["pattern"] =
                    serde_json::json!("^[0-9]+$")
            }
        };
        let before = snapshot_files(root.path());
        let used = db.resource_governor.retained_memory().usage().used;
        assert!(matches!(
            db.register_shape_set("tenant-a", "register", &request),
            Err(Error::InvalidInput(_))
        ));
        assert_eq!(db.state.read().unwrap().commit_seq, 0);
        assert_eq!(snapshot_files(root.path()), before);
        assert_eq!(db.resource_governor.retained_memory().usage().used, used);
        assert!(db.shape_sets("tenant-a").unwrap().is_empty());
        request.document = document;
        let written = db
            .register_shape_set("tenant-a", "register", &request)
            .unwrap();
        let registered = db.shape_sets("tenant-a").unwrap();
        assert_eq!(registered.len(), 1);
        assert_eq!(registered[0].generation, 1);
        assert_eq!(registered[0].processing_profile, "cognivium-shape-core-5");
        drop(registered);
        assert!(db.shape_sets("tenant-b").unwrap().is_empty());
        drop(db);
        let db = Database::open(config).unwrap();
        let replay = db
            .register_shape_set("tenant-a", "register", &request)
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.commit_seq, written.commit_seq);
    }
}
