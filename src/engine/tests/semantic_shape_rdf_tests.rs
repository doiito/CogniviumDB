use super::*;
use serde_json::json;

pub(in crate::engine) const RDF_TYPE: &str = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";

pub(in crate::engine) fn schema() -> (ContextRegistrationRequest, ShapeSetRegistrationRequest) {
    (
        ContextRegistrationRequest {
            context_id: "urn:rdf-shape-context".into(),
            document: json!({"@context":{"p":"urn:p","q":"urn:q"}}),
            actor: "admin".into(),
            deadline_ms: 1000,
        },
        ShapeSetRegistrationRequest {
            shape_set_id: "rdf".into(),
            document: json!({"shapes":[{"shape_id":"rdf","target":"observation","closed":true,
                "properties":[{"path":"urn:p","min_count":1,"datatype":"string"},
                {"path":RDF_TYPE,"min_count":2,"max_count":2,"node_kind":"iri","datatype":"iri",
                "in":[{"@id":"urn:Person"},{"@id":"urn:Agent"}],"has_value":{"@id":"urn:Agent"}}]}]}),
            actor: "admin".into(),
            deadline_ms: 1000,
        },
    )
}

pub(in crate::engine) fn write(context_hash: String) -> SemanticDocumentWriteRequest {
    SemanticDocumentWriteRequest {
        id: Some("document".into()),
        context_hash,
        document: json!({"@id":"urn:s","@type":["urn:Person"],"p":"abc",
        (RDF_TYPE):[{"@id":"urn:Person"},{"@id":"urn:Agent"}]}),
        ontology_id: None,
        projection_set_id: None,
        expected_version: None,
        deadline_ms: 1000,
    }
}

#[test]
fn semantic_rdf_predicate_shapes_reject_without_wal_retry_reopen_and_isolate() {
    let root = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(root.path());
    let db = Database::open(config.clone()).unwrap();
    let (context_request, shape) = schema();
    let context = db
        .register_context("tenant-a", "context", &context_request)
        .unwrap()
        .resource_id;
    db.register_shape_set("tenant-a", "shape", &shape).unwrap();
    let registered = db.shape_sets("tenant-a").unwrap();
    assert_eq!(registered[0].processing_profile, "cognivium-shape-core-5");
    drop(registered);
    db.activate_shape_set(
        "tenant-a",
        "rdf",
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
    let mut request = correct.clone();
    request.document[RDF_TYPE] = json!([{"@id":"urn:Person"}]);
    let before = super::semantic_shape_tests::snapshot_files(root.path());
    let used = db.resource_governor.retained_memory().usage().used;
    assert!(matches!(
        db.upsert_semantic_document("tenant-a", "write", &request),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
    assert_eq!(db.resource_governor.retained_memory().usage().used, used);
    assert_eq!(
        super::semantic_shape_tests::snapshot_files(root.path()),
        before
    );
    let written = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert_eq!(written.commit_seq, 4);
    let stored = db.semantic_document("tenant-a", "document", None).unwrap();
    assert_eq!(stored.source_document, correct.document);
    assert_eq!(stored.shape_generations["rdf"], 1);
    assert!(matches!(
        db.semantic_document("tenant-b", "document", None),
        Err(Error::NotFound)
    ));
    db.register_shape_set("tenant-a", "shape-second", &shape)
        .unwrap();
    db.activate_shape_set(
        "tenant-a",
        "rdf",
        "activate-second",
        &ShapeSetActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
            actor: "admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    drop(db);
    let db = Database::open(config).unwrap();
    let replay = db
        .upsert_semantic_document("tenant-a", "write", &correct)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, written.commit_seq);
    assert_eq!(
        serde_json::to_value(db.semantic_document("tenant-a", "document", None).unwrap()).unwrap(),
        serde_json::to_value(&stored).unwrap(),
    );
    let mut second = correct;
    second.id = Some("second".into());
    second.document["@id"] = json!("urn:second");
    db.upsert_semantic_document("tenant-a", "write-second", &second)
        .unwrap();
    assert_eq!(
        db.semantic_document("tenant-a", "second", None)
            .unwrap()
            .shape_generations["rdf"],
        2
    );
}
