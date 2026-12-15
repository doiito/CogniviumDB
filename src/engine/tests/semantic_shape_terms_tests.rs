use super::*;
use serde_json::json;

pub(in crate::engine) fn schema() -> (ContextRegistrationRequest, ShapeSetRegistrationRequest) {
    let double = "http://www.w3.org/2001/XMLSchema#double";
    (
        ContextRegistrationRequest {
            context_id: "urn:term-context".into(),
            document: json!({"@context":{"p":"urn:p","q":"urn:q","z":"urn:z","r":"urn:r","b":"urn:b"}}),
            actor: "admin".into(),
            deadline_ms: 1000,
        },
        ShapeSetRegistrationRequest {
            shape_set_id: "terms".into(),
            document: json!({"shapes":[{"shape_id":"terms","target":"observation","properties":[
                {"path":"urn:p","min_count":1,"max_count":1,"in":[{"@value":"1.0E0","@type":double}],"has_value":{"@value":"1.0E0","@type":double}},
                {"path":"urn:q","min_count":1,"max_count":1,"in":[1.0],"has_value":1},
                {"path":"urn:z","min_count":1,"max_count":1,"has_value":0},
                {"path":"urn:r","min_count":1,"max_count":1},
                {"path":"urn:b","min_count":1,"max_count":1,"has_value":{"@value":"true","@type":"http://www.w3.org/2001/XMLSchema#boolean"}}
            ]}]}),
            actor: "admin".into(),
            deadline_ms: 1000,
        },
    )
}

pub(in crate::engine) fn write(context_hash: String) -> SemanticDocumentWriteRequest {
    let double = "http://www.w3.org/2001/XMLSchema#double";
    let neighbors: serde_json::Value =
        serde_json::from_str("[1.2345678901234567,1.2345678901234569]").unwrap();
    SemanticDocumentWriteRequest {
        id: Some("document".into()),
        context_hash,
        document: json!({"@id":"urn:s","p":[{"@value":1,"@type":double},{"@value":1.0,"@type":double},{"@value":"1.0E0","@type":double}],
            "q":[1,1.0],"z":[0,-0.0],"r":neighbors,
            "b":[true,{"@value":"true","@type":"http://www.w3.org/2001/XMLSchema#boolean"}]}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 1000,
    }
}

pub(in crate::engine) fn assert_source(stored: &serde_json::Value, original: &serde_json::Value) {
    assert_eq!(
        serde_json::to_vec(stored).unwrap(),
        serde_json::to_vec(original).unwrap()
    );
    assert_eq!(
        stored["z"][1].as_f64().unwrap().to_bits(),
        (-0.0f64).to_bits()
    );
    assert_ne!(
        stored["r"][0].as_f64().unwrap().to_bits(),
        stored["r"][1].as_f64().unwrap().to_bits()
    );
}

#[test]
fn semantic_shape_terms_preserve_numbers_reject_without_wal_retry_and_recover() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let (context, shape) = schema();
    let context = db
        .register_context("tenant-a", "context", &context)
        .unwrap()
        .resource_id;
    db.register_shape_set("tenant-a", "shape", &shape).unwrap();
    assert_eq!(
        db.shape_sets("tenant-a").unwrap()[0].processing_profile,
        "cognivium-shape-core-5"
    );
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
    let files = super::semantic_shape_tests::snapshot_files(root.path());
    let used = db.resource_governor.retained_memory().usage().used;
    assert!(matches!(
        db.upsert_semantic_document("tenant-a", "write", &bad),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
    assert_eq!(db.resource_governor.retained_memory().usage().used, used);
    assert_eq!(
        super::semantic_shape_tests::snapshot_files(root.path()),
        files
    );
    let written = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert_eq!(written.commit_seq, 4);
    let stored = db.semantic_document("tenant-a", "document", None).unwrap();
    assert_source(&stored.source_document, &correct.document);
    assert_eq!(stored.shape_generations["terms"], 1);
    assert!(matches!(
        db.semantic_document("tenant-b", "document", None),
        Err(Error::NotFound)
    ));
    drop(db);
    let db = Database::open(config).unwrap();
    let replay = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, written.commit_seq);
    assert_source(
        &db.semantic_document("tenant-a", "document", None)
            .unwrap()
            .source_document,
        &correct.document,
    );
}
