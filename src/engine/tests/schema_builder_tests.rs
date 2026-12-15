use super::*;

#[test]
fn projection_set_registration_builder_binds_initial_state_and_compiler_proof() {
    let request = ProjectionSetRegistrationRequest {
        projection_set_id: "people-view".into(),
        document: serde_json::json!({"rules": [{
            "rule_id": "person-v1",
            "target_type": "urn:type:Person",
            "target_kind": "entity",
            "fields": [{
                "source": "@id",
                "target": "id",
                "datatype": "iri",
                "cardinality": "one",
                "required": true
            }]
        }]}),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let plan = super::semantic::prepare_projection_set_registration(
        "tenant-a",
        "projection-envelope",
        &request,
        deadline,
        None,
        &memory,
    )
    .unwrap();
    let (record, _admission) = plan
        .into_record("tenant-a", "projection-envelope", &request, 2, 11, 15, None)
        .unwrap();
    super::semantic::validate_projection_set_registration_envelope(&record).unwrap();

    let mut wrong_state = record.clone();
    let ManagementOperation::RegisterProjectionSet { projection_set } = &mut wrong_state.operation
    else {
        unreachable!()
    };
    projection_set.status = ProjectionGenerationStatus::Ready;
    projection_set.build_snapshot = Some(10);
    assert!(super::semantic::validate_projection_set_registration_envelope(&wrong_state).is_err());

    let mut wrong_audit = record.clone();
    wrong_audit.audit.action = "projection_set.changed".into();
    assert!(super::semantic::validate_projection_set_registration_envelope(&wrong_audit).is_err());

    let mut wrong_proof = record;
    let ManagementOperation::RegisterProjectionSet { projection_set } = &mut wrong_proof.operation
    else {
        unreachable!()
    };
    projection_set.content_hash = "blake3:bad".into();
    projection_set.compiled_digest = "blake3:bad".into();
    assert!(super::semantic::validate_projection_set_registration_envelope(&wrong_proof).is_err());
}
