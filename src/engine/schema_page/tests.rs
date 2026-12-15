use super::*;

fn scope(seed: u8) -> SchemaReadScope {
    SchemaReadScope::new("schema-reader", 1, [seed; 32]).unwrap()
}

fn document(id: &str) -> serde_json::Value {
    serde_json::json!({"@context":{"label":"urn:label"},"label":id})
}

fn context(id: &str, hash: &str, generation: u64) -> ContextRecord {
    ContextRecord {
        context_id: id.into(),
        tenant_id: "tenant-a".into(),
        content_hash: hash.into(),
        document: document(id),
        compiled_digest: hash.into(),
        processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
        generation,
        registered_at: i64::try_from(generation).unwrap(),
        active: true,
    }
}

fn shape(id: &str, generation: u64) -> ShapeSetRecord {
    ShapeSetRecord {
        shape_set_id: id.into(),
        tenant_id: "tenant-a".into(),
        document: document(id),
        content_hash: format!("blake3:{id}-{generation}"),
        compiled_digest: format!("blake3:{id}-{generation}"),
        processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
        generation,
        registered_at: i64::try_from(generation).unwrap(),
        active: false,
    }
}

fn ontology(id: &str, generation: u64) -> OntologyRecord {
    OntologyRecord {
        ontology_id: id.into(),
        tenant_id: "tenant-a".into(),
        document: document(id),
        content_hash: format!("blake3:{id}-{generation}"),
        compiled_digest: format!("blake3:{id}-{generation}"),
        processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
        generation,
        registered_at: i64::try_from(generation).unwrap(),
        active: false,
    }
}

fn projection(id: &str, generation: u64) -> ProjectionSetRecord {
    ProjectionSetRecord {
        projection_set_id: id.into(),
        tenant_id: "tenant-a".into(),
        document: document(id),
        content_hash: format!("blake3:{id}-{generation}"),
        compiled_digest: format!("blake3:{id}-{generation}"),
        processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
        generation,
        registered_at: i64::try_from(generation).unwrap(),
        status: ProjectionGenerationStatus::Registered,
        build_snapshot: None,
        row_count: 0,
        failure_count: 0,
        result_digest: None,
    }
}

fn fixture() -> (tempfile::TempDir, Database) {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    {
        let mut state = database.state.write().unwrap();
        for record in [
            context("context-z", "blake3:z", 2),
            context("context-a", "blake3:a", 1),
        ] {
            state.semantic.contexts.insert(
                (record.tenant_id.clone(), record.content_hash.clone()),
                record,
            );
        }
        for record in [shape("shape-z", 2), shape("shape-a", 1)] {
            state.semantic.shape_sets.insert(
                (
                    record.tenant_id.clone(),
                    record.shape_set_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        for record in [ontology("ontology-z", 2), ontology("ontology-a", 1)] {
            state.semantic.ontologies.insert(
                (
                    record.tenant_id.clone(),
                    record.ontology_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        for record in [projection("projection-z", 2), projection("projection-a", 1)] {
            state.semantic.projection_sets.insert(
                (
                    record.tenant_id.clone(),
                    record.projection_set_id.clone(),
                    record.generation,
                ),
                record,
            );
        }
        state.semantic.advance_schema_catalog_revision(12).unwrap();
    }
    (directory, database)
}

#[test]
fn four_catalogs_page_in_native_key_order_with_owned_rows() {
    let (_directory, database) = fixture();
    let scope = scope(1);
    let parent = database.resource_governor.retained_memory();
    let baseline = parent.usage().used;
    let mut request = SchemaPageRequest {
        limit: 1,
        ..SchemaPageRequest::default()
    };

    let first = database.context_page("tenant-a", &scope, &request).unwrap();
    assert_eq!(first.rows()[0].content_hash, "blake3:a");
    assert_eq!(first.revision(), 12);
    assert_eq!(first.examined(), 1);
    assert!(first.memory_bytes() > 0);
    assert!(parent.usage().used > baseline);
    request.continuation = first.continuation().map(str::to_owned);
    drop(first);
    assert_eq!(parent.usage().used, baseline);
    let second = database.context_page("tenant-a", &scope, &request).unwrap();
    assert_eq!(second.rows()[0].content_hash, "blake3:z");
    assert!(second.continuation().is_none());
    drop(second);

    request.continuation = None;
    let first = database
        .shape_set_page("tenant-a", &scope, &request)
        .unwrap();
    assert_eq!(first.rows()[0].shape_set_id, "shape-a");
    let context_token = request
        .continuation
        .replace(first.continuation().unwrap().into());
    assert!(context_token.is_none());
    drop(first);
    let second = database
        .shape_set_page("tenant-a", &scope, &request)
        .unwrap();
    assert_eq!(second.rows()[0].shape_set_id, "shape-z");
    drop(second);

    request.continuation = None;
    let first = database
        .ontology_page("tenant-a", &scope, &request)
        .unwrap();
    assert_eq!(first.rows()[0].ontology_id, "ontology-a");
    request.continuation = first.continuation().map(str::to_owned);
    drop(first);
    assert_eq!(
        database
            .ontology_page("tenant-a", &scope, &request)
            .unwrap()
            .rows()[0]
            .ontology_id,
        "ontology-z"
    );

    request.continuation = None;
    let first = database
        .projection_set_page("tenant-a", &scope, &request)
        .unwrap();
    assert_eq!(first.rows()[0].projection_set_id, "projection-a");
    request.continuation = first.continuation().map(str::to_owned);
    drop(first);
    assert_eq!(
        database
            .projection_set_page("tenant-a", &scope, &request)
            .unwrap()
            .rows()[0]
            .projection_set_id,
        "projection-z"
    );

    request.continuation = None;
    assert!(
        database
            .context_page("tenant-b", &scope, &request)
            .unwrap()
            .rows()
            .is_empty()
    );
}

fn register_context(database: &Database, key: &str, id: &str, padding: usize) {
    database
        .register_context(
            "tenant-a",
            key,
            &ContextRegistrationRequest {
                context_id: id.into(),
                document: serde_json::json!({
                    "@context":{"label":"urn:label"},
                    "fixture_id":id,
                    "padding":"x".repeat(padding)
                }),
                actor: "schema-admin".into(),
                deadline_ms: 30_000,
            },
        )
        .unwrap();
}

fn assert_cursor(error: Error) {
    assert!(matches!(
        error,
        Error::CodedConflict { ref code, .. } if code == "SCHEMA_PAGE_CURSOR"
    ));
}

#[test]
fn continuation_survives_unrelated_write_but_not_schema_change_scope_or_restart() {
    let directory = tempfile::tempdir().unwrap();
    let database = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    register_context(&database, "context-a", "context-a", 0);
    register_context(&database, "context-b", "context-b", 0);
    let scope = scope(2);
    let other_scope = SchemaReadScope::new("schema-reader", 1, [3; 32]).unwrap();
    let mut request = SchemaPageRequest {
        limit: 1,
        ..SchemaPageRequest::default()
    };
    let first = database.context_page("tenant-a", &scope, &request).unwrap();
    request.continuation = first.continuation().map(str::to_owned);
    drop(first);
    database
        .upsert_resource(
            "tenant-a",
            "unrelated-resource",
            &ResourceWriteRequest {
                id: Some("unrelated-resource".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:unrelated".into(),
                    types: vec!["test".into()],
                    scope: "test".into(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
    assert!(
        !database
            .context_page("tenant-a", &scope, &request)
            .unwrap()
            .rows()
            .is_empty()
    );
    assert_cursor(
        database
            .context_page("tenant-b", &scope, &request)
            .unwrap_err(),
    );
    assert_cursor(
        database
            .context_page("tenant-a", &other_scope, &request)
            .unwrap_err(),
    );
    assert_cursor(
        database
            .shape_set_page("tenant-a", &scope, &request)
            .unwrap_err(),
    );
    register_context(&database, "context-c", "context-c", 0);
    assert_cursor(
        database
            .context_page("tenant-a", &scope, &request)
            .unwrap_err(),
    );

    request.continuation = None;
    let first = database.context_page("tenant-a", &scope, &request).unwrap();
    request.continuation = first.continuation().map(str::to_owned);
    drop(first);
    drop(database);
    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_cursor(
        reopened
            .context_page("tenant-a", &scope, &request)
            .unwrap_err(),
    );
}

#[test]
fn output_deadline_and_memory_bounds_fail_without_leaks() {
    let signer = SchemaPageSigner::default();
    let scope = scope(4);
    let entries = BTreeMap::from([
        (
            PageKey::generation("a", 1),
            serde_json::json!({"value":"a"}),
        ),
        (
            PageKey::generation("z", 2),
            serde_json::json!({"value":"z"}),
        ),
    ]);
    let request = SchemaPageRequest {
        limit: 1,
        maximum_output_bytes: 2 * 1024,
        ..SchemaPageRequest::default()
    };
    let generous = SharedMemoryBudget::new(1024 * 1024);
    let page = build_page(
        entries.iter(),
        PageKey::generation("z", 2),
        1,
        SchemaKind::ShapeSet,
        "tenant-a",
        &scope,
        &request,
        Deadline::after(Duration::from_secs(1)),
        &generous,
        &signer,
        Clone::clone,
        crate::wire_json::encoded_len,
    )
    .unwrap();
    let required = generous.usage().peak;
    assert!(required > page.memory_bytes());
    drop(page);
    assert_eq!(generous.usage().used, 0);

    let short = SharedMemoryBudget::new(required - 1);
    assert!(matches!(
        build_page(
            entries.iter(),
            PageKey::generation("z", 2),
            1,
            SchemaKind::ShapeSet,
            "tenant-a",
            &scope,
            &request,
            Deadline::after(Duration::from_secs(1)),
            &short,
            &signer,
            Clone::clone,
            crate::wire_json::encoded_len,
        ),
        Err(Error::Backpressure { ref code, .. }) if code == "SCHEMA_PAGE_MEMORY"
    ));
    assert_eq!(short.usage().used, 0);

    assert!(matches!(
        build_page(
            entries.iter(),
            PageKey::generation("z", 2),
            1,
            SchemaKind::ShapeSet,
            "tenant-a",
            &scope,
            &request,
            Deadline::after(Duration::ZERO),
            &generous,
            &signer,
            Clone::clone,
            crate::wire_json::encoded_len,
        ),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(generous.usage().used, 0);

    let oversized = BTreeMap::from([(
        PageKey::generation("a", 1),
        serde_json::json!({"value":"x".repeat(3 * 1024)}),
    )]);
    assert!(matches!(
        build_page(
            oversized.iter(),
            PageKey::generation("a", 1),
            1,
            SchemaKind::ShapeSet,
            "tenant-a",
            &scope,
            &request,
            Deadline::after(Duration::from_secs(1)),
            &generous,
            &signer,
            Clone::clone,
            crate::wire_json::encoded_len,
        ),
        Err(Error::InvalidInput(_))
    ));
    assert_eq!(generous.usage().used, 0);
}

#[test]
fn request_limits_are_strict() {
    SchemaPageRequest::default().validate().unwrap();
    for value in [
        serde_json::json!({"limit":0}),
        serde_json::json!({"limit":65}),
        serde_json::json!({"maximum_output_bytes":2047}),
        serde_json::json!({"maximum_output_bytes":MAX_SCHEMA_PAGE_OUTPUT_BYTES + 1}),
        serde_json::json!({"deadline_ms":0}),
        serde_json::json!({"deadline_ms":30001}),
        serde_json::json!({"continuation":""}),
        serde_json::json!({"continuation":"x".repeat(MAX_SCHEMA_PAGE_CONTINUATION_BYTES + 1)}),
    ] {
        assert!(
            serde_json::from_value::<SchemaPageRequest>(value)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    assert!(serde_json::from_str::<SchemaPageRequest>("{\"unknown\":1}").is_err());
}
