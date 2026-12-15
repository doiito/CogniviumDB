use std::time::Duration;

use super::*;

fn register_context(db: &Database) -> String {
    db.register_context(
        "tenant-a",
        "semantic-process-context",
        &ContextRegistrationRequest {
            context_id: "urn:cognivium:semantic-process:v1".into(),
            document: serde_json::json!({
                "@context": {
                    "name": "https://schema.example/name",
                    "tag": "https://schema.example/tag"
                }
            }),
            actor: "schema-admin".into(),
            deadline_ms: 30_000,
        },
    )
    .unwrap()
    .resource_id
}

fn process_request(context_hash: &str) -> SemanticProcessRequest {
    SemanticProcessRequest {
        context_hash: context_hash.into(),
        document: serde_json::json!({
            "@id": "urn:document:owned-response",
            "name": "Alice",
            "tag": ["bounded", "semantic"]
        }),
        deadline_ms: 30_000,
    }
}

#[test]
fn semantic_process_response_is_transparent_owned_and_bounded() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let context_hash = register_context(&db);
    let request = process_request(&context_hash);
    let retained = db.resource_governor.retained_memory().clone();
    let baseline = retained.usage().used;

    let response = db.process_semantic_document("tenant-a", &request).unwrap();
    let response_bytes = response.memory_bytes();
    assert!(response_bytes > 0);
    assert!(crate::wire_json::encoded_len(&response).unwrap() <= response.encoded_upper_bytes());
    assert_eq!(retained.usage().used, baseline + response_bytes);
    assert_eq!(
        response.expanded["https://schema.example/name"][0]["@value"],
        "Alice"
    );
    assert_eq!(
        serde_json::to_value(&response).unwrap(),
        serde_json::to_value(response.document()).unwrap()
    );
    drop(response);
    assert_eq!(retained.usage().used, baseline);

    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    assert!(matches!(
        db.process_semantic_document("tenant-a", &request),
        Err(Error::Backpressure { ref code, .. })
            if matches!(code.as_str(), "CONTEXT_MEMORY" | "SEMANTIC_MEMORY")
    ));
    assert_eq!(retained.usage().used, usage.limit - 1);
    drop(pressure);
    assert_eq!(retained.usage().used, baseline);

    assert!(matches!(
        db.process_semantic_document_with_deadline(
            "tenant-a",
            &request,
            Deadline::after(Duration::ZERO),
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(retained.usage().used, baseline);
}

#[test]
fn semantic_process_fails_closed_for_identity_and_context_proof() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let context_hash = register_context(&db);
    let request = process_request(&context_hash);
    let retained = db.resource_governor.retained_memory().clone();
    let baseline = retained.usage().used;

    assert!(matches!(
        db.process_semantic_document("", &request),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        db.process_semantic_document("tenant-b", &request),
        Err(Error::NotFound)
    ));
    let mut invalid_deadline = process_request(&context_hash);
    invalid_deadline.deadline_ms = 0;
    assert!(matches!(
        db.process_semantic_document("tenant-a", &invalid_deadline),
        Err(Error::InvalidInput(_))
    ));

    {
        let mut state = db.state.write().unwrap();
        state
            .semantic
            .contexts
            .get_mut(&("tenant-a".into(), context_hash.clone()))
            .unwrap()
            .active = false;
    }
    assert!(matches!(
        db.process_semantic_document("tenant-a", &request),
        Err(Error::NotFound)
    ));
    {
        let mut state = db.state.write().unwrap();
        let context = state
            .semantic
            .contexts
            .get_mut(&("tenant-a".into(), context_hash))
            .unwrap();
        context.active = true;
        context.compiled_digest = "blake3:invalid-durable-proof".into();
    }
    assert!(matches!(
        db.process_semantic_document("tenant-a", &request),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(retained.usage().used, baseline);
}

#[test]
fn flattened_reference_only_roots_remain_subject_to_observation_shapes() {
    use serde_json::json;
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let context_hash = register_context(&db);
    db.register_shape_set(
        "tenant-a",
        "register-focus",
        &ShapeSetRegistrationRequest {
            shape_set_id: "focus".into(),
            actor: "schema-admin".into(),
            deadline_ms: 1000,
            document: json!({"shapes":[{"shape_id":"require-name","target":"observation",
            "properties":[{"path":"https://schema.example/name","min_count":1}]}]}),
        },
    )
    .unwrap();
    db.activate_shape_set(
        "tenant-a",
        "focus",
        "activate-focus",
        &ShapeSetActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1000,
        },
    )
    .unwrap();
    let write = |doc| {
        db.upsert_semantic_document(
            "tenant-a",
            "focus-write",
            &SemanticDocumentWriteRequest {
                id: Some("subject".into()),
                context_hash: context_hash.clone(),
                document: doc,
                expected_version: None,
                ontology_id: None,
                projection_set_id: None,
                deadline_ms: 1000,
            },
        )
    };
    for doc in [
        json!({"@id":"urn:r"}),
        json!([{"@id":"urn:valid","name":"ok"},{"@id":"urn:r"}]),
    ] {
        assert!(
            matches!(write(doc),Err(Error::InvalidInput(message)) if message.contains("min_count") || message.contains("minCount"))
        );
    }
    write(json!([{"@id":"urn:r"},{"@id":"urn:r","name":"ok"}])).unwrap();
    drop(db);
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let row = db.semantic_document("tenant-a", "subject", None).unwrap();
    assert_eq!(row.processed.flattened.len(), 1);
    assert_eq!(row.processed.flattened[0]["@id"], "urn:r");
}
