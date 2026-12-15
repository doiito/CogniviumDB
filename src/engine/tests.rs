use super::*;
mod outbox_groups;
mod persistent_indexes;
mod schema_builder_tests;
mod schema_list_tests;
mod semantic_process_tests;
pub(super) mod semantic_shape_rdf_tests;
pub(super) mod semantic_shape_terms_tests;
pub(super) mod semantic_shape_tests;
mod shape_set_builder_tests;
pub(super) fn input() -> ObservationInput {
    ObservationInput {
        subject: "entity:a".into(),
        predicate: "knows".into(),
        object: TypedValue::Resource("entity:b".into()),
        valid_from: 0,
        valid_to: None,
        confidence: 0.95,
        evidence: EvidenceInput {
            artifact_id: None,
            artifact_uri: "urn:test".into(),
            content_hash: "sha256:test".into(),
            locator: "line:1".into(),
            trust: 0.9,
        },
        text: "甲认识乙 knowledge graph".into(),
        embedding: vec![1.0, 0.0],
        context_hash: None,
        attributes: BTreeMap::new(),
    }
}
#[test]
fn commit_is_idempotent_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let first = db.ingest("tenant-a", "key-1", input()).unwrap();
    let second = db.ingest("tenant-a", "key-1", input()).unwrap();
    assert_eq!(first.commit_seq, second.commit_seq);
    assert_eq!(first.trace_id, second.trace_id);
    assert!(second.idempotent_replay);
    drop(db);
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let reopened = db.ingest("tenant-a", "key-1", input()).unwrap();
    assert_eq!(first.trace_id, reopened.trace_id);
    assert!(reopened.idempotent_replay);
    assert_eq!(db.metrics().unwrap().claims, 1);
    assert_eq!(db.verify().unwrap().commit_seq, 1);
}

#[test]
fn tenant_and_bitemporal_visibility_are_enforced() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    db.ingest("tenant-a", "key-1", input()).unwrap();
    assert_eq!(db.current_claims("tenant-a", 1, None, 10).unwrap().len(), 1);
    assert!(
        db.current_claims("tenant-b", 1, None, 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        db.current_claims("tenant-a", -1, None, 10)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn invalid_and_low_trust_inputs_do_not_enter_verified_view() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let mut invalid = input();
    invalid.valid_to = Some(0);
    assert_eq!(
        db.ingest("t", "bad", invalid).unwrap().status,
        ObservationStatus::Rejected
    );
    let mut review = input();
    review.evidence.trust = 0.2;
    assert_eq!(
        db.ingest("t", "review", review).unwrap().status,
        ObservationStatus::ReviewRequired
    );
    assert!(db.current_claims("t", 1, None, 10).unwrap().is_empty());
}

#[test]
fn review_promotion_is_version_checked_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let mut reviewed = input();
    reviewed.confidence = 0.7;
    let staged = db.ingest("t", "stage", reviewed).unwrap();
    let promoted = db
        .promote(
            "t",
            &staged.external_observation_id,
            "promote-1",
            &PromotionRequest {
                expected_commit_seq: staged.commit_seq,
                reviewer: "reviewer@example".into(),
                reason: "manual evidence review".into(),
            },
        )
        .unwrap();
    assert_eq!(promoted.status, ObservationStatus::Committed);
    assert_eq!(promoted.commit_seq, 2);
    drop(db);
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    assert_eq!(db.current_claims("t", 1, None, 10).unwrap().len(), 1);
}

#[test]
fn claim_transition_preserves_time_travel_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let committed = db.ingest("t", "claim", input()).unwrap();
    let claim_id = committed.claim_ids[0].clone();
    let transition = db
        .transition_claim(
            "t",
            &claim_id,
            "expire-1",
            &ClaimTransitionRequest {
                expected_system_from: 1,
                new_status: ClaimStatus::Expired,
                superseded_by: None,
                actor: "retention-worker".into(),
                reason: "validity ended".into(),
            },
        )
        .unwrap();
    assert_eq!(transition.commit_seq, 2);
    assert_eq!(db.current_claims("t", 1, Some(1), 10).unwrap().len(), 1);
    assert!(db.current_claims("t", 1, Some(2), 10).unwrap().is_empty());
    let historical = db
        .retrieve(
            "t",
            &RetrievalRequest {
                query: "knowledge graph".into(),
                query_vector: vec![1.0, 0.0],
                max_hops: 1,
                max_candidates: 10,
                max_evidence: 10,
                valid_time: Some(1),
                snapshot_seq: Some(1),
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )
        .unwrap();
    assert_eq!(historical.facts.len(), 1);
    assert_eq!(historical.facts[0].claim.id, claim_id);
    assert_eq!(historical.facts[0].claim.status, ClaimStatus::Verified);
    assert_eq!(historical.facts[0].claim.system_from, 1);
    drop(db);
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    assert_eq!(db.verify().unwrap().commit_seq, 2);
    assert_eq!(db.current_claims("t", 1, Some(1), 10).unwrap().len(), 1);
    assert!(db.current_claims("t", 1, Some(2), 10).unwrap().is_empty());
}

#[test]
fn context_registry_is_tenant_scoped_durable_and_blocks_remote_contexts() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let context_request = ContextRegistrationRequest {
        context_id: "urn:cognivium:context:test:v1".into(),
        document: serde_json::json!({
            "@context": {"name": "https://schema.example/name"}
        }),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let registered = db
        .register_context("t", "context-1", &context_request)
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, registered.commit_seq);
    {
        let state = db.state.read().unwrap();
        let (record_bytes, active_bytes) = state.semantic.context_catalog_memory_bytes(
            "t",
            &registered.resource_id,
            "urn:cognivium:context:test:v1",
        );
        let context = state
            .semantic
            .contexts
            .get(&("t".into(), registered.resource_id.clone()))
            .unwrap();
        let plan = super::context_registration_memory::catalog_plan("t", context, 1).unwrap();
        assert_eq!(
            (record_bytes, active_bytes),
            (plan.record_bytes, plan.active_bytes)
        );
    }
    let retained = db.resource_governor.retained_memory();
    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    let replay = db
        .register_context("t", "context-1", &context_request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, registered.commit_seq);
    drop(pressure);
    let mut contextual = input();
    contextual.context_hash = Some(registered.resource_id.clone());
    let processed = db
        .process_semantic_document(
            "t",
            &SemanticProcessRequest {
                context_hash: registered.resource_id.clone(),
                document: serde_json::json!({"name": "Alice"}),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(
        processed.expanded["https://schema.example/name"][0]["@value"],
        "Alice"
    );
    assert!(
        db.process_semantic_document(
            "other",
            &SemanticProcessRequest {
                context_hash: registered.resource_id.clone(),
                document: serde_json::json!({"name": "Alice"}),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    assert_eq!(
        db.ingest("t", "with-context", contextual.clone())
            .unwrap()
            .status,
        ObservationStatus::Committed
    );
    schema_list_tests::assert_schema_revision(&db, registered.commit_seq);
    assert_eq!(
        db.ingest("other", "cross-tenant", contextual)
            .unwrap()
            .status,
        ObservationStatus::Rejected
    );
    assert!(
        db.register_context(
            "t",
            "remote",
            &ContextRegistrationRequest {
                context_id: "urn:bad".into(),
                document: serde_json::json!({"@context": "https://remote.example/context"}),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    drop(db);
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    schema_list_tests::assert_schema_revision(&db, registered.commit_seq);
    schema_list_tests::assert_context_list_response_owned_and_bounded(&db);
    {
        let state = db.state.read().unwrap();
        let (record_bytes, active_bytes) = state.semantic.context_catalog_memory_bytes(
            "t",
            &registered.resource_id,
            "urn:cognivium:context:test:v1",
        );
        let context = state
            .semantic
            .contexts
            .get(&("t".into(), registered.resource_id.clone()))
            .unwrap();
        let plan = super::context_registration_memory::catalog_plan("t", context, 1).unwrap();
        assert_eq!(
            (record_bytes, active_bytes),
            (plan.record_bytes, plan.active_bytes)
        );
    }
    assert_eq!(db.verify().unwrap().commit_seq, 3);
}

#[test]
fn context_registration_builder_binds_the_complete_management_envelope() {
    let request = ContextRegistrationRequest {
        context_id: "urn:cognivium:context:envelope:v1".into(),
        document: serde_json::json!({
            "@context": {"name": "https://schema.example/name"}
        }),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let memory = cognivium_common::SharedMemoryBudget::new(16 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let (record, operation_admission) = super::semantic::prepare_context_registration(
        "tenant-a",
        "context-envelope",
        &request,
        deadline,
        None,
        &memory,
    )
    .unwrap()
    .into_record("tenant-a", "context-envelope", &request, 7, 11, None)
    .unwrap();
    assert_eq!(memory.usage().used, operation_admission.bytes());
    let payload_admission =
        super::context_registration_memory::prepare_durable_payload_admission(&record, &memory)
            .unwrap();
    assert_eq!(
        memory.usage().used,
        operation_admission.bytes() + payload_admission.bytes()
    );
    drop(payload_admission);
    assert_eq!(memory.usage().used, operation_admission.bytes());
    super::semantic::validate_context_registration_envelope(&record).unwrap();

    let mut wrong_generation = record.clone();
    let ManagementOperation::RegisterContext { context } = &mut wrong_generation.operation else {
        unreachable!()
    };
    context.generation += 1;
    assert!(operation_admission.validate(&wrong_generation).is_err());
    assert!(super::semantic::validate_context_registration_envelope(&wrong_generation).is_err());

    let mut wrong_audit = record.clone();
    wrong_audit.audit.action = "context.changed".into();
    assert!(super::semantic::validate_context_registration_envelope(&wrong_audit).is_err());

    let mut wrong_outbox = record.clone();
    wrong_outbox.outbox.aggregate_id = "sha256:other".into();
    assert!(super::semantic::validate_context_registration_envelope(&wrong_outbox).is_err());

    let mut wrong_proof = record;
    let ManagementOperation::RegisterContext { context } = &mut wrong_proof.operation else {
        unreachable!()
    };
    context.content_hash = "sha256:bad".into();
    context.compiled_digest = "sha256:bad".into();
    wrong_proof.audit.object_ids[1] = "sha256:bad".into();
    wrong_proof.outbox.aggregate_id = "sha256:bad".into();
    assert!(super::semantic::validate_context_registration_envelope(&wrong_proof).is_err());
}

#[test]
fn ontology_registration_builder_binds_deadline_generation_and_compiler_proof() {
    let request = OntologyRegistrationRequest {
        ontology_id: "people".into(),
        document: serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
            {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
        ]}),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let deadline = cognivium_common::Deadline::after(Duration::from_secs(1));
    let (record, _admission) = super::semantic::prepare_ontology_registration(
        "tenant-a",
        "ontology-envelope",
        &request,
        deadline,
        None,
        &memory,
    )
    .unwrap()
    .into_record("tenant-a", "ontology-envelope", &request, 2, 9, 13, None)
    .unwrap();
    super::semantic::validate_ontology_registration_envelope(&record).unwrap();
    let mut invalid_deadline = request.clone();
    invalid_deadline.deadline_ms = 0;
    assert!(
        super::semantic::validate_ontology_registration_request(
            "tenant-a",
            "ontology-deadline",
            &invalid_deadline,
        )
        .is_err()
    );
    let mut zero_generation = record.clone();
    let ManagementOperation::RegisterOntology { ontology } = &mut zero_generation.operation else {
        unreachable!()
    };
    ontology.generation = 0;
    assert!(super::semantic::validate_ontology_registration_envelope(&zero_generation).is_err());

    let mut active = record.clone();
    let ManagementOperation::RegisterOntology { ontology } = &mut active.operation else {
        unreachable!()
    };
    ontology.active = true;
    assert!(super::semantic::validate_ontology_registration_envelope(&active).is_err());

    let mut wrong_audit = record.clone();
    wrong_audit.audit.action = "ontology.changed".into();
    assert!(super::semantic::validate_ontology_registration_envelope(&wrong_audit).is_err());

    let mut wrong_outbox = record.clone();
    wrong_outbox.outbox.aggregate_id = "other-ontology".into();
    assert!(super::semantic::validate_ontology_registration_envelope(&wrong_outbox).is_err());

    let mut wrong_proof = record;
    let ManagementOperation::RegisterOntology { ontology } = &mut wrong_proof.operation else {
        unreachable!()
    };
    ontology.content_hash = "blake3:bad".into();
    ontology.compiled_digest = "blake3:bad".into();
    assert!(super::semantic::validate_ontology_registration_envelope(&wrong_proof).is_err());
}

#[test]
fn ontology_registration_catalog_is_versioned_replayed_and_recovered() {
    let directory = tempfile::tempdir().unwrap();
    let request = OntologyRegistrationRequest {
        ontology_id: "people".into(),
        document: serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
            {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
        ]}),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let first = db
        .register_ontology("tenant-a", "ontology-register-1", &request)
        .unwrap();
    assert_eq!(first.commit_seq, 1);
    let first_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .ontology_catalog_memory_bytes("tenant-a", "people", 1);
    assert!(first_charge > 0);

    let retained = db.resource_governor.retained_memory().clone();
    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    let replay = db
        .register_ontology("tenant-a", "ontology-register-1", &request)
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.trace_id, first.trace_id);
    drop(pressure);

    let first_activation = OntologyActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let activated = db
        .activate_ontology(
            "tenant-a",
            "people",
            "ontology-activate-1",
            &first_activation,
        )
        .unwrap();
    assert_eq!(activated.commit_seq, 2);
    let active_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .ontology_active_catalog_memory_bytes("tenant-a", "people");
    assert!(active_charge > 0);
    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    assert!(
        db.activate_ontology(
            "tenant-a",
            "people",
            "ontology-activate-1",
            &first_activation,
        )
        .unwrap()
        .idempotent_replay
    );
    drop(pressure);

    let second = db
        .register_ontology("tenant-a", "ontology-register-2", &request)
        .unwrap();
    assert_eq!(second.commit_seq, 3);
    let second_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .ontology_catalog_memory_bytes("tenant-a", "people", 2);
    assert!(second_charge > 0);
    assert_eq!(db.ontologies("tenant-a").unwrap().len(), 2);
    let second_activation = OntologyActivationRequest {
        generation: 2,
        expected_active_generation: Some(1),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    assert_eq!(
        db.activate_ontology(
            "tenant-a",
            "people",
            "ontology-activate-2",
            &second_activation,
        )
        .unwrap()
        .commit_seq,
        4
    );
    let records = db.ontologies("tenant-a").unwrap();
    assert_eq!(records.iter().filter(|record| record.active).count(), 1);
    assert!(
        records
            .iter()
            .any(|record| record.generation == 2 && record.active)
    );
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .semantic
            .ontology_active_catalog_memory_bytes("tenant-a", "people"),
        active_charge
    );
    drop(records);
    drop(db);
    assert_eq!(retained.usage().used, 0);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(reopened.ontologies("tenant-a").unwrap().len(), 2);
    let state = reopened.state.read().unwrap();
    assert_eq!(
        state
            .semantic
            .ontology_catalog_memory_bytes("tenant-a", "people", 1),
        first_charge
    );
    assert_eq!(
        state
            .semantic
            .ontology_catalog_memory_bytes("tenant-a", "people", 2),
        second_charge
    );
    assert_eq!(
        state
            .semantic
            .ontology_active_catalog_memory_bytes("tenant-a", "people"),
        active_charge
    );
    assert_eq!(
        state
            .semantic
            .active_ontologies
            .get(&("tenant-a".to_owned(), "people".to_owned())),
        Some(&2)
    );
}

#[test]
fn ontology_activation_builder_binds_the_management_envelope() {
    let request = OntologyActivationRequest {
        generation: 2,
        expected_active_generation: Some(1),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let legacy: OntologyActivationRequest = serde_json::from_value(serde_json::json!({
        "generation": 2,
        "expected_active_generation": 1,
        "actor": "schema-admin"
    }))
    .unwrap();
    assert_eq!(legacy.deadline_ms, 1_000);
    let mut invalid_deadline = request.clone();
    invalid_deadline.deadline_ms = 0;
    assert!(
        super::semantic::validate_ontology_activation_request(
            "tenant-a",
            "people",
            "ontology-invalid-deadline",
            &invalid_deadline,
        )
        .is_err()
    );
    let record = super::semantic::ontology_activation_record(
        "tenant-a",
        "people",
        "ontology-activate-envelope",
        &request,
        10,
        14,
        None,
    );
    super::semantic::validate_ontology_activation_envelope(&record).unwrap();

    let mut zero_generation = record.clone();
    let ManagementOperation::ActivateOntology { generation, .. } = &mut zero_generation.operation
    else {
        unreachable!()
    };
    *generation = 0;
    assert!(super::semantic::validate_ontology_activation_envelope(&zero_generation).is_err());

    let mut wrong_audit = record.clone();
    wrong_audit.audit.action = "ontology.register".into();
    assert!(super::semantic::validate_ontology_activation_envelope(&wrong_audit).is_err());

    let mut wrong_outbox = record;
    wrong_outbox.outbox.aggregate_id = "other-ontology".into();
    assert!(super::semantic::validate_ontology_activation_envelope(&wrong_outbox).is_err());
}

#[test]
fn shape_set_activation_is_durable_versioned_and_gates_resource_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let shape_document = serde_json::json!({
        "shapes": [{
            "shape_id": "service-shape",
            "target": "entity",
            "properties": [{
                "path": "state",
                "min_count": 1,
                "max_count": 1,
                "datatype": "string",
                "in": ["ready"]
            }]
        }]
    });
    db.register_shape_set(
        "tenant-a",
        "shape-register-1",
        &ShapeSetRegistrationRequest {
            shape_set_id: "service-contract".into(),
            document: shape_document.clone(),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        },
    )
    .unwrap();
    let first_shape_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .shape_set_catalog_memory_bytes("tenant-a", "service-contract", 1);
    schema_list_tests::assert_schema_revision_and(&db, 1, first_shape_charge > 0);
    let retained = db.resource_governor.retained_memory();
    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    assert!(
        db.register_shape_set(
            "tenant-a",
            "shape-register-1",
            &ShapeSetRegistrationRequest {
                shape_set_id: "changed-request".into(),
                document: shape_document.clone(),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap()
        .idempotent_replay
    );
    drop(pressure);
    let first_activation = db
        .activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-activate-1",
            &ShapeSetActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, first_activation.commit_seq);
    let active_shape_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .shape_set_active_catalog_memory_bytes("tenant-a", "service-contract");
    assert!(active_shape_charge > 0);
    let usage = retained.usage();
    let pressure = retained.reserve(usage.limit - usage.used - 1).unwrap();
    assert!(
        db.activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-activate-1",
            &ShapeSetActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap()
        .idempotent_replay
    );
    drop(pressure);
    let entity = |state: &str| ResourceWriteRequest {
        id: None,
        payload: ResourcePayload::Entity {
            canonical_id: format!("entity-{state}"),
            entity_type: "service".into(),
            state: state.into(),
            aliases: Vec::new(),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    };
    assert!(
        db.upsert_resource("tenant-a", "shape-invalid", &entity("not-allowed"))
            .is_err()
    );
    assert_eq!(
        db.upsert_resource("tenant-a", "shape-valid", &entity("ready"))
            .unwrap()
            .commit_seq,
        3
    );
    assert_eq!(
        db.upsert_resource("tenant-b", "shape-other-tenant", &entity("not-allowed"))
            .unwrap()
            .commit_seq,
        4
    );
    schema_list_tests::assert_schema_revision(&db, first_activation.commit_seq);
    let second_registration = db
        .register_shape_set(
            "tenant-a",
            "shape-register-2",
            &ShapeSetRegistrationRequest {
                shape_set_id: "service-contract".into(),
                document: shape_document,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, second_registration.commit_seq);
    let second_shape_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .shape_set_catalog_memory_bytes("tenant-a", "service-contract", 2);
    assert!(second_shape_charge > 0);
    assert!(
        db.activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-stale-activate",
            &ShapeSetActivationRequest {
                generation: 2,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    schema_list_tests::assert_schema_revision(&db, second_registration.commit_seq);
    let second_activation = db
        .activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-activate-2",
            &ShapeSetActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, second_activation.commit_seq);
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .semantic
            .shape_set_active_catalog_memory_bytes("tenant-a", "service-contract"),
        active_shape_charge
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    schema_list_tests::assert_schema_revision(&reopened, second_activation.commit_seq);
    let shapes = reopened.shape_sets("tenant-a").unwrap();
    assert_eq!(shapes.len(), 2);
    assert_eq!(
        shapes
            .iter()
            .find(|shape| shape.active)
            .map(|shape| shape.generation),
        Some(2)
    );
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .semantic
            .shape_set_catalog_memory_bytes("tenant-a", "service-contract", 1),
        first_shape_charge
    );
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .semantic
            .shape_set_catalog_memory_bytes("tenant-a", "service-contract", 2),
        second_shape_charge
    );
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .semantic
            .shape_set_active_catalog_memory_bytes("tenant-a", "service-contract"),
        active_shape_charge
    );
    assert!(
        reopened
            .upsert_resource(
                "tenant-a",
                "shape-invalid-after-recovery",
                &entity("not-allowed"),
            )
            .is_err()
    );
    assert_eq!(reopened.verify().unwrap().commit_seq, 6);
}

#[test]
fn ontology_and_projection_catalogs_are_durable_tenant_scoped_and_cas_guarded() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let ontology_document = serde_json::json!({"axioms": [
        {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
        {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
    ]});
    db.register_ontology(
        "tenant-a",
        "ontology-register-1",
        &OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: ontology_document.clone(),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        },
    )
    .unwrap();
    let replay = db
        .register_ontology(
            "tenant-a",
            "ontology-register-1",
            &OntologyRegistrationRequest {
                ontology_id: "people".into(),
                document: ontology_document,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision_and(&db, replay.commit_seq, replay.idempotent_replay);
    let ontology_activation = db
        .activate_ontology(
            "tenant-a",
            "people",
            "ontology-activate-1",
            &OntologyActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, ontology_activation.commit_seq);
    assert!(
        db.activate_ontology(
            "tenant-a",
            "people",
            "ontology-stale-cas",
            &OntologyActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    let projection = db
        .register_projection_set(
            "tenant-a",
            "projection-register-1",
            &ProjectionSetRegistrationRequest {
                projection_set_id: "people-view".into(),
                document: serde_json::json!({"rules": [{
                    "rule_id": "person-v1",
                    "target_type": "urn:type:Person",
                    "target_kind": "entity",
                    "fields": [
                        {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                        {"source": "urn:name", "target": "name", "datatype": "string", "cardinality": "one", "required": true}
                    ]
                }]}),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, projection.commit_seq);
    assert!(db.ontologies("tenant-b").unwrap().is_empty());
    assert!(db.projection_sets("tenant-b").unwrap().is_empty());
    let before_invalid = db.metrics().unwrap().commit_seq;
    assert!(
        db.register_ontology(
            "tenant-a",
            "ontology-cycle",
            &OntologyRegistrationRequest {
                ontology_id: "invalid".into(),
                document: serde_json::json!({"axioms": [
                    {"kind": "subclass", "subject": "urn:A", "object": "urn:B"},
                    {"kind": "subclass", "subject": "urn:B", "object": "urn:A"}
                ]}),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, before_invalid);
    schema_list_tests::assert_schema_revision(&db, before_invalid);
    let projection_build = db
        .build_projection_set(
            "tenant-a",
            "people-view",
            "projection-build-1",
            &ProjectionSetBuildRequest {
                generation: 1,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, projection_build.commit_seq);
    let activation_request = ProjectionSetActivationRequest {
        generation: 1,
        expected_active_generation: None,
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let activated_projection = db
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "projection-activate-1",
            &activation_request,
        )
        .unwrap();
    schema_list_tests::assert_schema_revision(&db, activated_projection.commit_seq);
    let active_projection_charge = db
        .state
        .read()
        .unwrap()
        .semantic
        .projection_set_active_catalog_memory_bytes("tenant-a", "people-view");
    assert!(active_projection_charge > 0);
    let retained = db.resource_governor.retained_memory().clone();
    let activation_usage = retained.usage();
    let pressure = retained
        .reserve(activation_usage.limit - activation_usage.used - 1)
        .unwrap();
    let activation_replay = db
        .activate_projection_set(
            "tenant-a",
            "people-view",
            "projection-activate-1",
            &activation_request,
        )
        .unwrap();
    assert!(activation_replay.idempotent_replay);
    assert_eq!(activation_replay.trace_id, activated_projection.trace_id);
    drop(pressure);
    let context = db
        .register_context(
            "tenant-a",
            "semantic-context",
            &ContextRegistrationRequest {
                context_id: "people-context".into(),
                document: serde_json::json!({"@context": {
                    "@vocab": "urn:type:",
                    "name": "urn:name"
                }}),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    let semantic_request = SemanticDocumentWriteRequest {
        id: Some("employee-1".into()),
        context_hash: context.resource_id.clone(),
        document: serde_json::json!({
            "@id": "urn:employee:1",
            "@type": "Employee",
            "name": "Ada"
        }),
        ontology_id: Some("people".into()),
        projection_set_id: Some("people-view".into()),
        expected_version: None,
        deadline_ms: 1_000,
    };
    let semantic = db
        .upsert_semantic_document("tenant-a", "semantic-document-1", &semantic_request)
        .unwrap();
    assert_eq!(semantic.version, 1);
    assert_eq!(semantic.commit_seq, 7);
    schema_list_tests::assert_schema_revision(&db, context.commit_seq);
    assert_eq!(
        db.semantic_document("tenant-a", "employee-1", None)
            .unwrap()
            .projection_status,
        SemanticProjectionStatus::Succeeded
    );
    assert!(
        db.semantic_derived("tenant-a", "employee-1", None)
            .unwrap()
            .iter()
            .any(|record| record.statement.object == "urn:type:Person")
    );
    let active_rows = db.projection_rows("tenant-a", "people-view", None).unwrap();
    assert_eq!(active_rows.len(), 1);
    let projection_delta_bytes = typed_projection_rows_retained_bytes(&active_rows).unwrap();
    drop(active_rows);
    let (history_after_first, current_employee_1_after_first) = {
        let state = db.state.read().unwrap();
        assert_eq!(
            state
                .semantic
                .projection_row_memory_bytes("tenant-a", "people-view", 1),
            projection_delta_bytes
        );
        (
            state.semantic.semantic_document_history_memory_bytes(),
            state
                .semantic
                .semantic_document_current_memory_bytes("employee-1"),
        )
    };
    assert!(history_after_first > 0);
    assert!(current_employee_1_after_first > 0);
    let semantic_replay = db
        .upsert_semantic_document("tenant-a", "semantic-document-1", &semantic_request)
        .unwrap();
    assert!(semantic_replay.idempotent_replay);
    assert_eq!(semantic_replay.commit_seq, semantic.commit_seq);
    {
        let state = db.state.read().unwrap();
        assert_eq!(
            state
                .semantic
                .projection_row_memory_bytes("tenant-a", "people-view", 1),
            projection_delta_bytes
        );
        assert_eq!(
            state.semantic.semantic_document_history_memory_bytes(),
            history_after_first
        );
        assert_eq!(
            state
                .semantic
                .semantic_document_current_memory_bytes("employee-1"),
            current_employee_1_after_first
        );
    }
    let mut pressure_request = semantic_request.clone();
    pressure_request.id = Some("employee-2".into());
    pressure_request.document["@id"] = serde_json::json!("urn:employee:2");
    let head_before_pressure = db.metrics().unwrap().commit_seq;
    let usage = retained.usage();
    let mut calibration_request = pressure_request.clone();
    calibration_request.deadline_ms = 2_000;
    let (operation_entered, operation_release) = db.arm_semantic_operation_prepared_pause();
    let (payload_entered, payload_release) = db.arm_semantic_payload_prepared_pause();
    let (semantic_payload_bytes, calibration_error) = std::thread::scope(|threads| {
        let writer = threads.spawn(|| {
            db.upsert_semantic_document(
                "tenant-a",
                "semantic-document-pressure",
                &calibration_request,
            )
        });
        operation_entered
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let before_payload = retained.usage().used;
        operation_release.send(()).unwrap();
        payload_entered
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        let payload_bytes = retained.usage().used.checked_sub(before_payload).unwrap();
        assert!(payload_bytes > 0);
        std::thread::sleep(Duration::from_millis(2_100));
        payload_release.send(()).unwrap();
        (payload_bytes, writer.join().unwrap().unwrap_err())
    });
    assert!(matches!(calibration_error, Error::DeadlineExceeded));
    assert_eq!(db.state.read().unwrap().commit_seq, head_before_pressure);
    assert_eq!(retained.usage().used, usage.used);

    let (entered, release) = db.arm_semantic_operation_prepared_pause();
    let (payload_pressure_error, payload_pressure) = std::thread::scope(|threads| {
        let writer = threads.spawn(|| {
            db.upsert_semantic_document("tenant-a", "semantic-document-pressure", &pressure_request)
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let current = retained.usage();
        let pressure = retained
            .reserve(
                current
                    .limit
                    .checked_sub(current.used)
                    .unwrap()
                    .checked_sub(semantic_payload_bytes - 1)
                    .unwrap(),
            )
            .unwrap();
        release.send(()).unwrap();
        (writer.join().unwrap().unwrap_err(), pressure)
    });
    assert!(
        matches!(
            payload_pressure_error,
            Error::Backpressure { ref code, .. } if code == "SEMANTIC_PAYLOAD_MEMORY"
        ),
        "unexpected semantic payload pressure error: {payload_pressure_error:?}"
    );
    assert_eq!(db.state.read().unwrap().commit_seq, head_before_pressure);
    assert_eq!(
        retained.usage().used,
        usage.used.checked_add(payload_pressure.bytes()).unwrap()
    );
    drop(payload_pressure);
    assert_eq!(retained.usage().used, usage.used);

    let first_semantic_state_bytes = history_after_first
        .checked_add(current_employee_1_after_first)
        .unwrap();
    let (entered, release) = db.arm_semantic_payload_prepared_pause();
    let (pressure_error, pressure) = std::thread::scope(|threads| {
        let writer = threads.spawn(|| {
            db.upsert_semantic_document("tenant-a", "semantic-document-pressure", &pressure_request)
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let current = retained.usage();
        let pressure = retained
            .reserve(
                current
                    .limit
                    .checked_sub(current.used)
                    .unwrap()
                    .checked_sub(first_semantic_state_bytes - 1)
                    .unwrap(),
            )
            .unwrap();
        release.send(()).unwrap();
        (writer.join().unwrap().unwrap_err(), pressure)
    });
    assert!(
        matches!(
            pressure_error,
            Error::Backpressure { ref code, .. } if code == "SEMANTIC_STATE_MEMORY"
        ),
        "unexpected semantic pressure error: {pressure_error:?}"
    );
    assert_eq!(db.state.read().unwrap().commit_seq, head_before_pressure);
    assert_eq!(
        retained.usage().used,
        usage.used.checked_add(pressure.bytes()).unwrap()
    );
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .semantic
            .projection_row_memory_bytes("tenant-a", "people-view", 1),
        projection_delta_bytes
    );
    drop(pressure);
    assert_eq!(retained.usage().used, usage.used);
    let history_before_retry = db
        .state
        .read()
        .unwrap()
        .semantic
        .semantic_document_history_memory_bytes();
    let pressure_retry = db
        .upsert_semantic_document("tenant-a", "semantic-document-pressure", &pressure_request)
        .unwrap();
    assert_eq!(pressure_retry.commit_seq, 8);
    let semantic_state_delta = {
        let state = db.state.read().unwrap();
        assert_eq!(
            state
                .semantic
                .projection_row_memory_bytes("tenant-a", "people-view", 1),
            projection_delta_bytes * 2
        );
        state
            .semantic
            .semantic_document_history_memory_bytes()
            .checked_sub(history_before_retry)
            .unwrap()
            .checked_add(
                state
                    .semantic
                    .semantic_document_current_memory_bytes("employee-2"),
            )
            .unwrap()
    };
    assert!(semantic_state_delta > 0);

    let mut projection_pressure_request = pressure_request.clone();
    projection_pressure_request.id = Some("employee-3".into());
    projection_pressure_request.document["@id"] = serde_json::json!("urn:employee:3");
    let head_before_projection_pressure = db.metrics().unwrap().commit_seq;
    let usage = retained.usage();
    let (entered, release) = db.arm_semantic_payload_prepared_pause();
    let (projection_pressure_error, projection_pressure) = std::thread::scope(|threads| {
        let writer = threads.spawn(|| {
            db.upsert_semantic_document(
                "tenant-a",
                "semantic-document-projection-pressure",
                &projection_pressure_request,
            )
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let current = retained.usage();
        let pressure = retained
            .reserve(
                current
                    .limit
                    .checked_sub(current.used)
                    .unwrap()
                    .checked_sub(
                        semantic_state_delta
                            .checked_add(projection_delta_bytes)
                            .and_then(|bytes| bytes.checked_sub(1))
                            .unwrap(),
                    )
                    .unwrap(),
            )
            .unwrap();
        release.send(()).unwrap();
        (writer.join().unwrap().unwrap_err(), pressure)
    });
    assert!(
        matches!(
            projection_pressure_error,
            Error::Backpressure { ref code, .. } if code == "PROJECTION_MEMORY"
        ),
        "unexpected projection pressure error: {projection_pressure_error:?}"
    );
    assert_eq!(
        retained.usage().used,
        usage.used.checked_add(projection_pressure.bytes()).unwrap()
    );
    {
        let state = db.state.read().unwrap();
        assert_eq!(state.commit_seq, head_before_projection_pressure);
        assert_eq!(
            state
                .semantic
                .projection_row_memory_bytes("tenant-a", "people-view", 1),
            projection_delta_bytes * 2
        );
        assert_eq!(
            state.semantic.semantic_document_history_memory_bytes(),
            history_before_retry + semantic_state_delta
                - state
                    .semantic
                    .semantic_document_current_memory_bytes("employee-2")
        );
        assert_eq!(
            state
                .semantic
                .semantic_document_current_memory_bytes("employee-3"),
            0
        );
    }
    drop(projection_pressure);
    assert_eq!(retained.usage().used, usage.used);
    let failed_projection = db
        .upsert_semantic_document(
            "tenant-a",
            "semantic-document-2",
            &SemanticDocumentWriteRequest {
                id: Some("employee-1".into()),
                context_hash: context.resource_id,
                document: serde_json::json!({
                    "@id": "urn:employee:1",
                    "@type": "Employee"
                }),
                ontology_id: Some("people".into()),
                projection_set_id: Some("people-view".into()),
                expected_version: Some(1),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
    assert_eq!(failed_projection.commit_seq, 9);
    assert_eq!(
        db.semantic_document("tenant-a", "employee-1", None)
            .unwrap()
            .projection_status,
        SemanticProjectionStatus::Failed
    );
    assert_eq!(
        db.semantic_document("tenant-a", "employee-1", Some(7))
            .unwrap()
            .version,
        1
    );
    assert_eq!(
        db.projection_rows("tenant-a", "people-view", None)
            .unwrap()
            .len(),
        1
    );
    db.register_projection_set(
        "tenant-a",
        "projection-register-2",
        &ProjectionSetRegistrationRequest {
            projection_set_id: "people-view".into(),
            document: serde_json::json!({"rules": [{
                "rule_id": "person-required-v2",
                "target_type": "urn:type:Person",
                "target_kind": "entity",
                "fields": [{"source": "urn:never", "target": "required", "datatype": "string", "cardinality": "one", "required": true}]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        },
    )
    .unwrap();
    db.build_projection_set(
        "tenant-a",
        "people-view",
        "projection-build-2",
        &ProjectionSetBuildRequest {
            generation: 2,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        },
    )
    .unwrap();
    assert_eq!(
        db.projection_sets("tenant-a")
            .unwrap()
            .iter()
            .find(|record| record.generation == 2)
            .map(|record| record.status),
        Some(ProjectionGenerationStatus::Failed)
    );
    assert!(
        db.activate_projection_set(
            "tenant-a",
            "people-view",
            "projection-activate-failed",
            &ProjectionSetActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .is_err()
    );
    assert!(
        db.semantic_document("tenant-b", "employee-1", None)
            .is_err()
    );
    let (
        expected_semantic_history_memory,
        expected_semantic_history_memory_by_version,
        expected_employee_1_current_memory,
        expected_employee_2_current_memory,
    ) = {
        let state = db.state.read().unwrap();
        (
            state.semantic.semantic_document_history_memory_bytes(),
            state.semantic.semantic_document_history_memory_by_version(),
            state
                .semantic
                .semantic_document_current_memory_bytes("employee-1"),
            state
                .semantic
                .semantic_document_current_memory_bytes("employee-2"),
        )
    };
    drop(db);
    assert_eq!(retained.usage().used, 0);

    let reopened = Database::open(DatabaseConfig::new(dir.path())).unwrap();
    let reopened_retained = reopened.resource_governor.retained_memory().clone();
    let ontologies = reopened.ontologies("tenant-a").unwrap();
    assert_eq!(ontologies.len(), 1);
    assert!(ontologies[0].active);
    assert_eq!(reopened.projection_sets("tenant-a").unwrap().len(), 2);
    assert_eq!(
        reopened
            .semantic_document("tenant-a", "employee-1", None)
            .unwrap()
            .processed
            .expanded["@id"],
        "urn:employee:1"
    );
    assert_eq!(
        reopened
            .projection_rows("tenant-a", "people-view", None)
            .unwrap()
            .len(),
        1
    );
    let state = reopened.state.read().unwrap();
    assert_eq!(
        state
            .semantic
            .active_ontologies
            .get(&("tenant-a".into(), "people".into())),
        Some(&1)
    );
    assert_eq!(state.semantic.compiled_ontologies.len(), 1);
    assert_eq!(state.semantic.compiled_projection_sets.len(), 2);
    assert_eq!(
        state
            .semantic
            .active_projection_sets
            .get(&("tenant-a".into(), "people-view".into())),
        Some(&1)
    );
    assert_eq!(
        state
            .semantic
            .projection_set_active_catalog_memory_bytes("tenant-a", "people-view"),
        active_projection_charge
    );
    assert_eq!(
        state
            .semantic
            .projection_row_memory_bytes("tenant-a", "people-view", 1),
        projection_delta_bytes * 2
    );
    assert_eq!(
        state.semantic.semantic_document_history_memory_by_version(),
        expected_semantic_history_memory_by_version
    );
    assert_eq!(
        state.semantic.semantic_document_history_memory_bytes(),
        expected_semantic_history_memory
    );
    assert_eq!(
        state
            .semantic
            .semantic_document_current_memory_bytes("employee-1"),
        expected_employee_1_current_memory
    );
    assert_eq!(
        state
            .semantic
            .semantic_document_current_memory_bytes("employee-2"),
        expected_employee_2_current_memory
    );
    drop(state);
    drop(ontologies);
    drop(reopened);
    assert_eq!(reopened_retained.usage().used, 0);
}

#[test]
fn checkpoint_and_backup_restore_preserve_durable_state() {
    let source = tempfile::tempdir().unwrap();
    let backup_parent = tempfile::tempdir().unwrap();
    let backup = backup_parent.path().join("backup-1");
    let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
    for index in 0..3 {
        db.ingest("t", &format!("key-{index}"), input()).unwrap();
    }
    let checkpoint = db.checkpoint().unwrap();
    assert_eq!(checkpoint.commit_seq, 3);
    assert_eq!(checkpoint.retention_anchor, 3);
    assert!(checkpoint.recovery_pack_bytes > 0);
    db.ingest("t", "key-after-checkpoint", input()).unwrap();
    let manifest = db.backup(&backup).unwrap();
    assert_eq!(manifest.commit_seq, 4);
    assert!(manifest.files.contains_key("base/MANIFEST.json"));
    assert!(
        manifest
            .files
            .keys()
            .any(|name| name.starts_with("recovery/PACK-"))
    );
    drop(db);

    let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
    assert_eq!(restored.verify().unwrap().commit_seq, 4);
    assert_eq!(restored.recovery_stats.recovery_pack_records, 3);
    assert_eq!(restored.recovery_stats.retained_wal_records, 1);
    assert_eq!(restored.current_claims("t", 1, None, 10).unwrap().len(), 4);
}

#[test]
fn resource_lifecycle_is_versioned_tenant_scoped_and_recovers() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let create = ResourceWriteRequest {
        id: None,
        payload: ResourcePayload::Artifact {
            uri: "urn:artifact:1".into(),
            content_digest: "sha256:12345678".into(),
            mime_type: "text/plain".into(),
            license: None,
            retention_class: Some("standard".into()),
            retention_until: Some(9_999_999),
            legal_hold: false,
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    };
    let mut invalid_time = create.clone();
    invalid_time.attributes = BTreeMap::from([
        ("valid_from".into(), serde_json::json!(10)),
        ("valid_to".into(), serde_json::json!(10)),
    ]);
    assert!(
        db.upsert_resource("tenant-a", "invalid-time", &invalid_time)
            .is_err()
    );
    invalid_time.attributes =
        BTreeMap::from([("valid_from".into(), serde_json::json!("not-a-time"))]);
    assert!(
        db.upsert_resource("tenant-a", "invalid-time-type", &invalid_time)
            .is_err()
    );
    assert_eq!(db.metrics().unwrap().commit_seq, 0);
    let artifact = db
        .upsert_resource("tenant-a", "artifact-1", &create)
        .unwrap();
    assert_eq!(artifact.version, 1);
    assert!(db.resource("tenant-b", &artifact.id, None).is_err());
    let mut cross_tenant_overwrite = create.clone();
    cross_tenant_overwrite.id = Some(artifact.id.clone());
    assert!(
        db.upsert_resource(
            "tenant-b",
            "cross-tenant-overwrite",
            &cross_tenant_overwrite,
        )
        .is_err()
    );
    assert!(
        db.upsert_resource("tenant-a", "artifact-1", &create)
            .unwrap()
            .idempotent_replay
    );

    let chunk = ResourceWriteRequest {
        id: None,
        payload: ResourcePayload::Chunk {
            artifact_id: artifact.id.clone(),
            locator: "line:1".into(),
            text: "durable source".into(),
            content_digest: Some("sha256:abcdefgh".into()),
        },
        attributes: BTreeMap::new(),
        expected_version: None,
    };
    assert!(
        db.upsert_resource("tenant-b", "bad-cross-tenant", &chunk)
            .is_err()
    );
    let chunk_response = db.upsert_resource("tenant-a", "chunk-1", &chunk).unwrap();

    let mut update = create;
    update.id = Some(artifact.id.clone());
    update.expected_version = Some(1);
    let updated = db
        .upsert_resource("tenant-a", "artifact-2", &update)
        .unwrap();
    assert_eq!(updated.version, 2);
    db.delete_resource(
        "tenant-a",
        &artifact.id,
        "artifact-delete",
        &DeleteRequest {
            expected_version: 2,
            reason: "retention request".into(),
        },
    )
    .unwrap();
    assert!(db.resource("tenant-a", &artifact.id, None).is_err());
    assert_eq!(
        db.resource("tenant-a", &artifact.id, Some(artifact.commit_seq))
            .unwrap()
            .version,
        1
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert!(reopened.resource("tenant-a", &artifact.id, None).is_err());
    assert_eq!(
        reopened
            .resource("tenant-a", &chunk_response.id, None)
            .unwrap()
            .payload
            .type_name(),
        "chunk"
    );
}

#[test]
fn memory_provenance_receipt_and_cdc_cursor_are_durable() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let provenance = db
        .register_provenance(
            "tenant-a",
            "prov-1",
            &ProvenanceWriteRequest {
                id: Some("cv:tenant-a:provenance:stable".into()),
                kind: "tool".into(),
                external_id: "extractor".into(),
                version: "1".into(),
                digest: "sha256:12345678".into(),
                uri: Some("urn:tool:extractor".into()),
                producer_system: "runtime-a".into(),
            },
        )
        .unwrap();
    let memory = db
        .upsert_memory(
            "tenant-a",
            "memory-1",
            &MemoryWriteRequest {
                id: None,
                kind: MemoryKind::Episodic,
                agent_id: "agent-a".into(),
                content: serde_json::json!({"result": "ok"}),
                text: "completed inspection".into(),
                source_digest: None,
                provenance_ids: vec![provenance.id.clone()],
                event_time: Some(1_000),
                expires_at: None,
                expected_version: None,
            },
        )
        .unwrap();
    let receipt = db
        .record_execution(
            "tenant-a",
            "receipt-1",
            &ExecutionReceiptWriteRequest {
                id: Some("cv:tenant-a:execution:stable".into()),
                invocation_id: "invocation-1".into(),
                producer_system: "runtime-a".into(),
                started_at: 10,
                finished_at: 20,
                input_digest: "sha256:12345678".into(),
                output_digest: "sha256:abcdefgh".into(),
                external_provenance_ids: vec![provenance.id],
                knowledge_snapshot: Some(memory.commit_seq),
                status: "succeeded".into(),
                signature: None,
            },
        )
        .unwrap();
    assert_eq!(receipt.id, "cv:tenant-a:execution:stable");
    assert_eq!(db.memories("tenant-a", Some("agent-a")).unwrap().len(), 1);
    assert!(db.execution_receipt("tenant-b", &receipt.id).is_err());
    assert_eq!(
        db.outbox_for_consumer("tenant-a", "consumer-a", None, 100)
            .unwrap()
            .len(),
        3
    );
    db.ack_outbox(
        "tenant-a",
        "ack-1",
        &OutboxAckRequest {
            consumer: "consumer-a".into(),
            acknowledged_seq: 1,
        },
    )
    .unwrap();
    assert!(
        db.ack_outbox(
            "tenant-a",
            "ack-backwards",
            &OutboxAckRequest {
                consumer: "consumer-a".into(),
                acknowledged_seq: 0,
            },
        )
        .is_err()
    );
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(
        reopened
            .execution_receipt("tenant-a", &receipt.id)
            .unwrap()
            .invocation_id,
        "invocation-1"
    );
    assert_eq!(
        reopened
            .outbox_for_consumer("tenant-a", "consumer-a", None, 100)
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn working_memory_expires_on_authoritative_read_path() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let created = db
        .upsert_memory(
            "tenant-a",
            "working-1",
            &MemoryWriteRequest {
                id: None,
                kind: MemoryKind::Working,
                agent_id: "agent-a".into(),
                content: serde_json::json!({"temporary": true}),
                text: String::new(),
                source_digest: None,
                provenance_ids: Vec::new(),
                event_time: None,
                expires_at: Some(now_millis() + 60_000),
                expected_version: None,
            },
        )
        .unwrap();
    assert_eq!(db.memories("tenant-a", None).unwrap().len(), 1);
    db.state
        .write()
        .unwrap()
        .resource
        .memories
        .get_mut(&created.id)
        .unwrap()
        .expires_at = Some(now_millis() - 1);
    assert!(db.memories("tenant-a", None).unwrap().is_empty());
}

#[test]
fn scalar_resource_queries_use_candidates_and_authoritative_filtering() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    let create = |iri: &str, valid_from: i64, valid_to: Option<i64>| ResourceWriteRequest {
        id: None,
        payload: ResourcePayload::Resource {
            iri: iri.into(),
            types: vec!["Device".into()],
            scope: "shared".into(),
        },
        attributes: BTreeMap::from([
            ("valid_from".into(), serde_json::json!(valid_from)),
            (
                "valid_to".into(),
                valid_to.map_or(serde_json::Value::Null, serde_json::Value::from),
            ),
        ]),
        expected_version: None,
    };
    let alpha = db
        .upsert_resource(
            "tenant-a",
            "scalar-alpha",
            &create("urn:alpha", 10, Some(20)),
        )
        .unwrap();
    db.upsert_resource("tenant-a", "scalar-beta", &create("urn:beta", 15, None))
        .unwrap();
    let exact = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Exact {
                    field: "scope".into(),
                    value: "shared".into(),
                },
                snapshot_seq: None,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(exact.len(), 2);
    let prefix = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Prefix {
                    field: "iri".into(),
                    prefix: "urn:a".into(),
                },
                snapshot_seq: None,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(prefix.len(), 1);
    let historical = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Exact {
                    field: "scope".into(),
                    value: "shared".into(),
                },
                snapshot_seq: Some(alpha.commit_seq),
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(historical.len(), 1);
    let temporal = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Temporal { valid_at: 20 },
                snapshot_seq: None,
                limit: 10,
            },
        )
        .unwrap();
    assert_eq!(temporal.len(), 1);
    db.delete_resource(
        "tenant-a",
        &alpha.id,
        "scalar-delete",
        &DeleteRequest {
            expected_version: 1,
            reason: "test".into(),
        },
    )
    .unwrap();
    let after_delete = db
        .search_resources(
            "tenant-a",
            &ResourceSearchRequest {
                filter: ResourceFilter::Prefix {
                    field: "iri".into(),
                    prefix: "urn:a".into(),
                },
                snapshot_seq: None,
                limit: 10,
            },
        )
        .unwrap();
    assert!(after_delete.is_empty());
}

#[test]
fn query_pipeline_enforces_tenant_time_policy_parameters_and_explain() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    db.ingest("tenant-a", "query-a", input()).unwrap();
    db.ingest("tenant-b", "query-b", input()).unwrap();
    let created = db
        .upsert_resource(
            "tenant-a",
            "query-resource-1",
            &ResourceWriteRequest {
                id: Some("resource-query".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "entity-query".into(),
                    entity_type: "service".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::from([("environment".into(), serde_json::json!("dev"))]),
                expected_version: None,
            },
        )
        .unwrap();
    db.upsert_resource(
        "tenant-a",
        "query-resource-2",
        &ResourceWriteRequest {
            id: Some("resource-query".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "entity-query".into(),
                entity_type: "service".into(),
                state: "ready".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::from([("environment".into(), serde_json::json!("prod"))]),
            expected_version: Some(1),
        },
    )
    .unwrap();

    let claims = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim) FOR VALID TIME AS OF $valid AS OF SYSTEM TIME $snapshot WHERE c.status = $status RETURN c.id, c.subject LIMIT 10".into(),
                parameters: BTreeMap::from([
                    ("valid".into(), serde_json::json!(1)),
                    ("snapshot".into(), serde_json::json!(2)),
                    ("status".into(), serde_json::json!("verified")),
                ]),
                valid_time: None,
                max_rows: 100,
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(claims.rows.len(), 1);
    assert_eq!(claims.plan.actual_rows, Some(1));
    assert_eq!(claims.plan.operators[0], LogicalOperator::TenantFilter);

    let historical = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: format!(
                    "MATCH (r:Resource) AS OF SYSTEM TIME {} WHERE r.attr.environment = 'dev' RETURN r",
                    created.commit_seq
                ),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(historical.rows.len(), 1);
    assert_eq!(historical.rows[0]["attributes"]["environment"], "dev");

    let explain = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "EXPLAIN MATCH (r:Resource) RETURN r LIMIT 5".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert!(explain.rows.is_empty());
    assert_eq!(explain.plan.actual_rows, None);

    let evidence_join = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 1 WHERE e.locator = 'line:1' RETURN c.id, e.id, e.artifact_uri LIMIT 10".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 10,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(evidence_join.rows.len(), 1);
    assert_eq!(evidence_join.rows[0]["e.artifact_uri"], "urn:test");
    assert!(
        evidence_join
            .plan
            .operators
            .contains(&LogicalOperator::EvidenceJoin)
    );
    assert_eq!(evidence_join.plan.join_probe_rows, Some(1));
    let evidence_count = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 1 RETURN COUNT(*) LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 10,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(evidence_count.rows, vec![serde_json::json!({ "count": 1 })]);

    let subject_resource = db
        .upsert_resource(
            "tenant-a",
            "query-subject-resource",
            &ResourceWriteRequest {
                id: Some("resource-subject".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "entity:a".into(),
                    entity_type: "person".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
    db.upsert_resource(
        "tenant-a",
        "query-object-resource",
        &ResourceWriteRequest {
            id: Some("resource-object".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "entity:b".into(),
                entity_type: "person".into(),
                state: "ready".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    db.upsert_resource(
        "tenant-b",
        "query-cross-tenant-resource",
        &ResourceWriteRequest {
            id: Some("resource-cross-tenant".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "entity:a".into(),
                entity_type: "person".into(),
                state: "ready".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();

    let relationship = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.status = 'verified' AND r.kind = 'entity' RETURN c.id, r.id LIMIT 10".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 10,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(relationship.rows.len(), 1);
    assert_eq!(relationship.rows[0]["r.id"], "resource-subject");
    assert!(relationship.plan.scanned_rows.is_some_and(|rows| rows > 0));
    assert_eq!(relationship.plan.join_probe_rows, Some(1));

    let object_count = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 10,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(object_count.rows, vec![serde_json::json!({ "count": 1 })]);

    let historical_relationship = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: format!(
                    "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME {} RETURN c.id, r.id LIMIT 10",
                    subject_resource.commit_seq - 1
                ),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 10,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert!(historical_relationship.rows.is_empty());
    let bounded_relationship = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10"
                    .into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 1,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert!(
        bounded_relationship
            .plan
            .join_build_rows
            .is_some_and(|rows| rows <= 1)
    );
    assert!(
        db.query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:ABOUT]->(r:Resource) RETURN c".into(),
                parameters: BTreeMap::new(),
                valid_time: None,
                max_rows: 10,
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 1_000,
                max_expanded_edges: 10_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .is_err()
    );

    for (key, subject, object) in [
        ("path-1", "path:a", "path:b"),
        ("path-2", "path:b", "path:c"),
        ("path-3", "path:c", "path:d"),
    ] {
        let mut path_input = input();
        path_input.subject = subject.into();
        path_input.object = TypedValue::Resource(object.into());
        db.ingest("tenant-a", key, path_input).unwrap();
    }
    let path = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN c.id, n.subject LIMIT 10".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1_000,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(path.rows.len(), 2);
    assert_eq!(path.rows[0]["n.subject"], "path:b");
    assert_eq!(path.rows[1]["n.subject"], "path:c");
    assert!(path.plan.operators.contains(&LogicalOperator::PathExpand));
    assert!(path.plan.expanded_edges.is_some_and(|edges| edges > 0));
    let sorted_path = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN c.id, n.subject ORDER BY n.subject DESC SKIP 1 LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1_000,
                max_sort_rows: 10,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();
    assert_eq!(sorted_path.rows.len(), 1);
    assert_eq!(sorted_path.rows[0]["n.subject"], "path:b");
    assert_eq!(sorted_path.plan.sort_rows, Some(2));
    assert!(sorted_path.plan.operators.contains(&LogicalOperator::Sort));
    assert!(sorted_path.plan.operators.contains(&LogicalOperator::Skip));

    db.upsert_resource(
        "tenant-a",
        "query-path-resource",
        &ResourceWriteRequest {
            id: Some("resource-path-a".into()),
            payload: ResourcePayload::Entity {
                canonical_id: "path:a".into(),
                entity_type: "path-node".into(),
                state: "ready".into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        },
    )
    .unwrap();
    let planner_request = |cypher: &str| QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: 10,
        max_scan_rows: 100,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 1_000,
        max_sort_rows: 10,
        deadline_ms: 1_000,
        consistency: "strict".into(),
    };
    let claim_first = db
        .query(
            "tenant-a",
            &planner_request("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = 'path:a' RETURN c.id, r.id LIMIT 10"),
        )
        .unwrap();
    assert_eq!(claim_first.rows.len(), 1);
    assert!(
        claim_first
            .plan
            .physical_operators
            .contains(&PhysicalOperator::ClaimThenIdentityLookup)
    );
    let resource_first = db
        .query(
            "tenant-a",
            &planner_request("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE r.id = 'resource-path-a' RETURN c.id, r.id LIMIT 10"),
        )
        .unwrap();
    assert_eq!(resource_first.rows, claim_first.rows);
    assert!(
        resource_first
            .plan
            .physical_operators
            .contains(&PhysicalOperator::ResourceThenClaimAdjacency)
    );
    assert_eq!(resource_first.plan.planner_profile, "cognivium-cost-v1");
    assert_eq!(
        resource_first.plan.statistics_snapshot,
        resource_first.snapshot_seq
    );
    let state = db.state.read().unwrap();
    let (bound, _) = cognivium_query::compile(
        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
        &BTreeMap::new(),
        state.commit_seq,
        1,
        10,
    )
    .unwrap();
    let physical = |operator| PhysicalPlan {
        planner_profile: "test-oracle".into(),
        operators: vec![operator],
        estimated_rows: 0,
        estimated_cost: 0,
        statistics_snapshot: state.commit_seq,
        statistics_stale: false,
        statistics_source: StatisticsSource::IncrementalCatalog,
        access_paths: Vec::new(),
        relationship_access: None,
        digest: Digest::blake3(format!("{operator:?}").as_bytes()),
    };
    let limits = QueryExecutionLimits {
        max_scan_rows: 1_000,
        max_join_build_rows: 1_000,
        max_path_frontier: 1_000,
        max_expanded_edges: 10_000,
        max_sort_rows: 1_000,
    };
    let claim_index = db.claim_index.read().unwrap();
    let resource_index = db.resource_index.read().unwrap();
    let context = || QueryExecutionContext {
        started: Instant::now(),
        deadline: Duration::from_secs(1),
        limits,
        claim_index: claim_index.as_ref(),
        resource_index: resource_index.as_ref(),
        result_memory: &db.query_result_memory,
    };
    let claim_oracle = execute_relationship_query(
        &state,
        "tenant-a",
        &bound,
        &physical(PhysicalOperator::ClaimThenIdentityLookup),
        context(),
    )
    .unwrap();
    let resource_oracle = execute_relationship_query(
        &state,
        "tenant-a",
        &bound,
        &physical(PhysicalOperator::ResourceThenClaimAdjacency),
        context(),
    )
    .unwrap();
    assert_eq!(claim_oracle.rows, resource_oracle.rows);
    drop(state);
    assert!(
        db.query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN n.subject ORDER BY n.subject LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1_000,
                max_sort_rows: 1,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .is_err()
    );
    assert!(
        db.query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) RETURN COUNT(*) LIMIT 1".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 100,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1,
                max_sort_rows: 1_000,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .is_err()
    );
}

#[test]
fn exact_resource_access_path_matches_authority_and_degrades_safely() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..64 {
        db.upsert_resource(
            "tenant-a",
            &format!("access-resource-{number}"),
            &ResourceWriteRequest {
                id: Some(format!("resource-access-{number:02}")),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:access:{number}"),
                    types: vec!["benchmark".into()],
                    scope: "test".into(),
                },
                attributes: BTreeMap::from([
                    (
                        "group".into(),
                        serde_json::json!(if number == 7 { "rare" } else { "common" }),
                    ),
                    ("rank".into(), serde_json::json!(number)),
                    ("enabled".into(), serde_json::json!(number == 7)),
                ]),
                expected_version: None,
            },
        )
        .unwrap();
    }
    db.upsert_resource(
        "tenant-b",
        "access-cross-tenant",
        &ResourceWriteRequest {
            id: Some("resource-access-cross-tenant".into()),
            payload: ResourcePayload::Resource {
                iri: "urn:access:cross-tenant".into(),
                types: vec!["benchmark".into()],
                scope: "test".into(),
            },
            attributes: BTreeMap::from([
                ("group".into(), serde_json::json!("rare")),
                ("rank".into(), serde_json::json!(7)),
                ("enabled".into(), serde_json::json!(true)),
            ]),
            expected_version: None,
        },
    )
    .unwrap();
    let request = QueryRequest {
        cypher: "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.group = $group AND r.attr.rank = $rank AND r.attr.enabled = $enabled RETURN r.id, r.attr.rank ORDER BY r.id DESC LIMIT 10".into(),
        parameters: BTreeMap::from([
            ("group".into(), serde_json::json!("rare")),
            ("rank".into(), serde_json::json!(7)),
            ("enabled".into(), serde_json::json!(true)),
        ]),
        valid_time: Some(1),
        max_rows: 10,
        max_scan_rows: 1_000,
        max_join_build_rows: 100,
        max_path_frontier: 100,
        max_expanded_edges: 1_000,
        max_sort_rows: 100,
        deadline_ms: 1_000,
        consistency: "strict".into(),
    };
    let indexed = db.query("tenant-a", &request).unwrap();
    assert_eq!(
        indexed.rows,
        vec![serde_json::json!({"id": "resource-access-07", "attr.rank": 7})]
    );
    assert_eq!(
        indexed.plan.physical_operators[0],
        PhysicalOperator::ExactIndexLookup
    );
    assert_eq!(
        indexed.plan.actual_access_operator,
        Some(PhysicalOperator::ExactIndexLookup)
    );
    assert_eq!(indexed.plan.candidate_rows, Some(1));
    assert_eq!(indexed.plan.scanned_rows, Some(1));
    assert_eq!(
        indexed.plan.statistics_source,
        StatisticsSource::IncrementalCatalog
    );
    assert!(!indexed.plan.degraded);

    let count = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (r:Resource) WHERE r.attr.group = 'rare' RETURN COUNT(*) LIMIT 1"
                    .into(),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(count.rows, vec![serde_json::json!({"count": 1})]);
    assert_eq!(count.plan.candidate_rows, Some(1));

    let ranged = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (r:Resource) WHERE r.attr.rank >= $lower AND r.attr.rank < $upper RETURN r.id ORDER BY r.id LIMIT 10".into(),
                parameters: BTreeMap::from([
                    ("lower".into(), serde_json::json!(7)),
                    ("upper".into(), serde_json::json!(10)),
                ]),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(
        ranged.rows,
        vec![
            serde_json::json!({"id": "resource-access-07"}),
            serde_json::json!({"id": "resource-access-08"}),
            serde_json::json!({"id": "resource-access-09"}),
        ]
    );
    assert_eq!(
        ranged.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(ranged.plan.candidate_rows_by_path, vec![3]);
    assert_eq!(ranged.plan.candidate_rows, Some(3));
    assert_eq!(ranged.plan.scanned_rows, Some(3));

    let closed_point = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (r:Resource) WHERE r.attr.rank >= 7 AND r.attr.rank <= 7 RETURN COUNT(*) LIMIT 1".into(),
                parameters: BTreeMap::new(),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(closed_point.rows, vec![serde_json::json!({"count": 1})]);
    assert_eq!(
        closed_point.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(closed_point.plan.candidate_rows, Some(1));

    let contradictory = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (r:Resource) WHERE r.attr.rank >= 7 AND r.attr.rank < 7 RETURN COUNT(*) LIMIT 1".into(),
                parameters: BTreeMap::new(),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(contradictory.rows, vec![serde_json::json!({"count": 0})]);
    assert_eq!(
        contradictory.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(contradictory.plan.candidate_rows, Some(0));

    let prefix_request = QueryRequest {
        cypher: "MATCH (r:Resource) WHERE r.attr.group STARTS WITH $prefix RETURN r.id ORDER BY r.id LIMIT 3".into(),
        parameters: BTreeMap::from([(
            "prefix".into(),
            serde_json::json!("rar"),
        )]),
        ..request.clone()
    };
    let prefixed = db.query("tenant-a", &prefix_request).unwrap();
    assert_eq!(
        prefixed.rows,
        vec![serde_json::json!({"id": "resource-access-07"})]
    );
    assert_eq!(
        prefixed.plan.physical_operators[0],
        PhysicalOperator::PrefixIndexLookup
    );
    assert_eq!(
        prefixed.plan.actual_access_operator,
        Some(PhysicalOperator::PrefixIndexLookup)
    );
    assert_eq!(prefixed.plan.candidate_rows, Some(1));
    assert_eq!(prefixed.plan.scanned_rows, Some(1));

    let string_ranged = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "MATCH (r:Resource) WHERE r.attr.group > $lower RETURN r.id ORDER BY r.id LIMIT 10".into(),
                parameters: BTreeMap::from([("lower".into(), serde_json::json!("q"))]),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(
        string_ranged.rows,
        vec![serde_json::json!({"id": "resource-access-07"})]
    );
    assert_eq!(
        string_ranged.plan.physical_operators[0],
        PhysicalOperator::RangeIndexLookup
    );
    assert_eq!(
        string_ranged.plan.actual_access_operator,
        Some(PhysicalOperator::RangeIndexLookup)
    );
    assert_eq!(string_ranged.plan.candidate_rows, Some(1));
    assert_eq!(string_ranged.plan.scanned_rows, Some(1));

    let head = db.metrics().unwrap().commit_seq;
    let historical = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: format!(
                    "MATCH (r:Resource) AS OF SYSTEM TIME {} WHERE r.attr.group = 'rare' RETURN r.id LIMIT 10",
                    head - 1
                ),
                ..request.clone()
            },
        )
        .unwrap();
    assert_eq!(
        historical.plan.physical_operators[0],
        PhysicalOperator::AuthorityResourceScan
    );
    assert_eq!(
        historical.plan.actual_access_operator,
        Some(PhysicalOperator::AuthorityResourceScan)
    );
    assert_eq!(
        historical.plan.statistics_source,
        StatisticsSource::AuthorityScan
    );

    {
        let state = db.state.read().unwrap();
        let claim_index = db.claim_index.read().unwrap();
        let index = db.resource_index.read().unwrap();
        let access_capabilities =
            QueryAccessCapabilities::from_indexes(claim_index.as_ref(), index.as_ref());
        let (bound, logical) = cognivium_query::compile(
            &request.cypher,
            &request.parameters,
            state.commit_seq,
            1,
            request.max_rows,
        )
        .unwrap();
        let statistics = query_statistics(
            &state,
            "tenant-a",
            &bound,
            index.watermark().delta_seq.0,
            access_capabilities,
        );
        let scan_statistics = scan_query_statistics(
            &state,
            "tenant-a",
            &bound,
            index.watermark().delta_seq.0,
            access_capabilities,
        );
        assert_eq!(statistics.claim_rows, scan_statistics.claim_rows);
        assert_eq!(statistics.resource_rows, scan_statistics.resource_rows);
        assert_eq!(
            statistics.left_filtered_rows,
            scan_statistics.left_filtered_rows
        );
        assert_eq!(
            statistics.access_paths[0].estimated_rows,
            scan_statistics.access_paths[0].estimated_rows
        );
        let plan = BuiltinCostPlanner
            .plan(&bound, &logical, &statistics)
            .unwrap();
        let limits = QueryExecutionLimits {
            max_scan_rows: 1_000,
            max_join_build_rows: 100,
            max_path_frontier: 100,
            max_expanded_edges: 1_000,
            max_sort_rows: 100,
        };
        let exact = execute_bound_query(
            &state,
            "tenant-a",
            &bound,
            &plan,
            QueryExecutionContext {
                started: Instant::now(),
                deadline: Duration::from_secs(1),
                limits,
                claim_index: claim_index.as_ref(),
                resource_index: index.as_ref(),
                result_memory: &db.query_result_memory,
            },
        )
        .unwrap();
        let mut scan_plan = plan.clone();
        scan_plan.access_paths.clear();
        scan_plan.operators[0] = PhysicalOperator::AuthorityResourceScan;
        let scan = execute_bound_query(
            &state,
            "tenant-a",
            &bound,
            &scan_plan,
            QueryExecutionContext {
                started: Instant::now(),
                deadline: Duration::from_secs(1),
                limits,
                claim_index: claim_index.as_ref(),
                resource_index: index.as_ref(),
                result_memory: &db.query_result_memory,
            },
        )
        .unwrap();
        assert_eq!(exact.rows, scan.rows);

        let stale_index = cognivium_index_scalar::ScalarIndex::empty(index.descriptor().clone());
        let fallback = execute_bound_query(
            &state,
            "tenant-a",
            &bound,
            &plan,
            QueryExecutionContext {
                started: Instant::now(),
                deadline: Duration::from_secs(1),
                limits,
                claim_index: claim_index.as_ref(),
                resource_index: &stale_index,
                result_memory: &db.query_result_memory,
            },
        )
        .unwrap();
        assert_eq!(fallback.rows, scan.rows);
        assert!(fallback.degraded);
        assert_eq!(
            fallback.degradation_reason.as_deref(),
            Some("INDEX_ACCESS_UNAVAILABLE")
        );
        assert_eq!(
            fallback.actual_access_operator,
            Some(PhysicalOperator::AuthorityResourceScan)
        );
    }
    let statistics_digest = db
        .state
        .read()
        .unwrap()
        .catalog
        .statistics
        .digest()
        .unwrap();
    drop(db);

    let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    assert_eq!(
        reopened
            .state
            .read()
            .unwrap()
            .catalog
            .statistics
            .digest()
            .unwrap(),
        statistics_digest
    );
    let restarted = reopened.query("tenant-a", &request).unwrap();
    assert_eq!(restarted.rows, indexed.rows);
    assert_eq!(
        restarted.plan.actual_access_operator,
        Some(PhysicalOperator::ExactIndexLookup)
    );
    let restarted_prefix = reopened.query("tenant-a", &prefix_request).unwrap();
    assert_eq!(restarted_prefix.rows, prefixed.rows);
    assert_eq!(
        restarted_prefix.plan.actual_access_operator,
        Some(PhysicalOperator::PrefixIndexLookup)
    );
    assert_eq!(restarted_prefix.plan.candidate_rows, Some(1));
}

#[test]
fn exact_claim_access_path_matches_authority_and_is_tenant_safe() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
    for number in 0..32 {
        let mut observation = input();
        observation.subject = if number == 11 {
            "entity:rare".into()
        } else {
            format!("entity:common-{number}")
        };
        observation.object = TypedValue::Resource(format!("entity:object-{number}"));
        db.ingest("tenant-a", &format!("claim-access-{number}"), observation)
            .unwrap();
    }
    let mut cross_tenant = input();
    cross_tenant.subject = "entity:rare".into();
    db.ingest("tenant-b", "claim-access-cross-tenant", cross_tenant)
        .unwrap();

    let result = db
        .query(
            "tenant-a",
            &QueryRequest {
                cypher: "EXPLAIN ANALYZE MATCH (c:Claim) WHERE c.subject = 'entity:rare' RETURN c.id, c.subject LIMIT 10".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 10,
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1_000,
                max_sort_rows: 100,
                deadline_ms: 1_000,
                consistency: "strict".into(),
            },
        )
        .unwrap();

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0]["subject"], "entity:rare");
    assert_eq!(
        result.plan.physical_operators[0],
        PhysicalOperator::ExactIndexLookup
    );
    assert_eq!(
        result.plan.actual_access_operator,
        Some(PhysicalOperator::ExactIndexLookup)
    );
    assert_eq!(result.plan.candidate_rows, Some(1));
    assert_eq!(result.plan.scanned_rows, Some(1));
    assert!(!result.plan.degraded);
}
fn regular_files_below(root: &Path) -> Result<Vec<PathBuf>> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut directories = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_symlink() {
                return Err(corrupt_message("test tree symlink"));
            }
            if metadata.is_dir() {
                directories.push(entry.path());
            } else if metadata.is_file() {
                files.push(entry.path());
            } else {
                return Err(corrupt_message("test tree special file"));
            }
        }
    }
    files.sort();
    Ok(files)
}
