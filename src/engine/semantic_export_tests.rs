use cognivium_common::Digest;

use super::*;

fn context(document: serde_json::Value, context_id: &str) -> ContextRegistrationRequest {
    ContextRegistrationRequest {
        context_id: context_id.into(),
        document,
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    }
}

fn write(
    context_hash: String,
    document: serde_json::Value,
    expected_version: Option<u64>,
) -> SemanticDocumentWriteRequest {
    SemanticDocumentWriteRequest {
        id: Some("semantic-export-document".into()),
        context_hash,
        document,
        ontology_id: None,
        projection_set_id: None,
        expected_version,
        deadline_ms: 1_000,
    }
}

fn request(format: SemanticExportFormat) -> SemanticExportRequest {
    SemanticExportRequest {
        format,
        snapshot_seq: None,
        maximum_bytes: DEFAULT_SEMANTIC_EXPORT_MAXIMUM_BYTES,
        deadline_ms: 1_000,
    }
}

#[test]
fn compacted_and_nquads_exports_bind_the_requested_historical_context() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first_context = db
        .register_context(
            "tenant-a",
            "semantic-export-context-1",
            &context(
                serde_json::json!({"@context": {
                    "@vocab": "urn:type:",
                    "name": {"@id": "urn:name", "@language": "en"},
                    "friend": {"@id": "urn:friend", "@type": "@id"}
                }}),
                "semantic-export-v1",
            ),
        )
        .unwrap();
    let first = db
        .upsert_semantic_document(
            "tenant-a",
            "semantic-export-write-1",
            &write(
                first_context.resource_id.clone(),
                serde_json::json!({
                    "@id": "urn:person:1",
                    "@type": "Person",
                    "name": "Ada",
                    "friend": "urn:person:2"
                }),
                None,
            ),
        )
        .unwrap();
    let second_context = db
        .register_context(
            "tenant-a",
            "semantic-export-context-2",
            &context(
                serde_json::json!({"@context": {
                    "@vocab": "urn:type:",
                    "displayName": {"@id": "urn:name", "@language": "en"},
                    "friend": {"@id": "urn:friend", "@type": "@id"}
                }}),
                "semantic-export-v2",
            ),
        )
        .unwrap();
    db.upsert_semantic_document(
        "tenant-a",
        "semantic-export-write-2",
        &write(
            second_context.resource_id,
            serde_json::json!({
                "@id": "urn:person:1",
                "@type": "Person",
                "displayName": "Augusta",
                "friend": "urn:person:3"
            }),
            Some(1),
        ),
    )
    .unwrap();

    let mut historical_request = request(SemanticExportFormat::CompactedJsonLd);
    historical_request.snapshot_seq = Some(first.commit_seq);
    let historical = db
        .export_semantic_document("tenant-a", "semantic-export-document", &historical_request)
        .unwrap();
    assert_eq!(historical.semantic_document_version, 1);
    assert_eq!(historical.context_hash, first_context.resource_id);
    assert_eq!(historical.snapshot_seq, first.commit_seq);
    assert_eq!(historical.media_type, "application/ld+json; charset=utf-8");
    assert_eq!(historical.content_bytes, historical.content.len());
    let compacted: serde_json::Value = serde_json::from_str(&historical.content).unwrap();
    assert_eq!(compacted["name"], "Ada", "{}", historical.content);
    assert!(compacted.get("displayName").is_none());

    let current = db
        .export_semantic_document(
            "tenant-a",
            "semantic-export-document",
            &request(SemanticExportFormat::NQuads),
        )
        .unwrap();
    assert_eq!(current.semantic_document_version, 2);
    assert_eq!(current.media_type, "application/n-quads; charset=utf-8");
    assert!(current.content.contains("\"Augusta\"@en"));
    assert!(current.content.contains("<urn:person:3>"));
    assert_eq!(
        current.content_digest,
        super::semantic::digest_string(&Digest::blake3(current.content.as_bytes()))
    );

    assert!(matches!(
        db.export_semantic_document(
            "tenant-b",
            "semantic-export-document",
            &request(SemanticExportFormat::NQuads)
        ),
        Err(Error::NotFound)
    ));
}

#[test]
fn export_limit_proof_drift_and_restart_fail_or_reproduce_as_contract_requires() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    let db = Database::open(config.clone()).unwrap();
    let registered = db
        .register_context(
            "tenant-a",
            "semantic-export-context",
            &context(
                serde_json::json!({"@context": {"label": "urn:label"}}),
                "semantic-export",
            ),
        )
        .unwrap();
    db.upsert_semantic_document(
        "tenant-a",
        "semantic-export-write",
        &write(
            registered.resource_id,
            serde_json::json!({"@id": "urn:item:1", "label": "durable"}),
            None,
        ),
    )
    .unwrap();
    let expected = db
        .export_semantic_document(
            "tenant-a",
            "semantic-export-document",
            &request(SemanticExportFormat::CompactedJsonLd),
        )
        .unwrap();
    let mut too_small = request(SemanticExportFormat::CompactedJsonLd);
    too_small.maximum_bytes = expected.content_bytes - 1;
    assert!(matches!(
        db.export_semantic_document("tenant-a", "semantic-export-document", &too_small),
        Err(Error::Backpressure { code, .. }) if code == "SEMANTIC_EXPORT_LIMIT"
    ));

    drop(db);
    let db = Database::open(config).unwrap();
    assert_eq!(
        db.export_semantic_document(
            "tenant-a",
            "semantic-export-document",
            &request(SemanticExportFormat::CompactedJsonLd),
        )
        .unwrap(),
        expected
    );

    db.state
        .write()
        .unwrap()
        .semantic
        .semantic_document_versions
        .last_mut()
        .unwrap()
        .processed
        .dataset_digest = Digest::blake3(b"tampered");
    assert!(matches!(
        db.export_semantic_document(
            "tenant-a",
            "semantic-export-document",
            &request(SemanticExportFormat::NQuads)
        ),
        Err(Error::Corruption { .. })
    ));
}
