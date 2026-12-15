use super::*;

#[test]
fn shape_set_registration_builder_binds_generation_and_compiler_proof() {
    let request = ShapeSetRegistrationRequest {
        shape_set_id: "service-contract".into(),
        document: serde_json::json!({
            "shapes": [{
                "shape_id": "service-shape",
                "target": "entity",
                "properties": [{
                    "path": "state",
                    "min_count": 1,
                    "max_count": 1,
                    "datatype": "string"
                }]
            }]
        }),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let memory = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let (record, operation_admission) = super::semantic::prepare_shape_set_registration(
        "tenant-a",
        "shape-envelope",
        &request,
        deadline,
        None,
        &memory,
    )
    .unwrap()
    .into_record("tenant-a", "shape-envelope", &request, 2, 7, 11, None)
    .unwrap();
    operation_admission.validate(&record).unwrap();
    super::semantic::validate_shape_set_registration_envelope(&record).unwrap();
    assert!(
        super::semantic::prepare_shape_set_registration(
            "tenant-a",
            &format!(
                "{}reserved",
                super::observation_quarantine::internal_idempotency_prefix()
            ),
            &request,
            deadline,
            None,
            &memory,
        )
        .is_err()
    );
    let mut wrong_generation = record.clone();
    let ManagementOperation::RegisterShapeSet { shape_set } = &mut wrong_generation.operation
    else {
        unreachable!()
    };
    shape_set.generation = 0;
    assert!(operation_admission.validate(&wrong_generation).is_err());
    assert!(super::semantic::validate_shape_set_registration_envelope(&wrong_generation).is_err());
    let mut active = record.clone();
    let ManagementOperation::RegisterShapeSet { shape_set } = &mut active.operation else {
        unreachable!()
    };
    shape_set.active = true;
    assert!(super::semantic::validate_shape_set_registration_envelope(&active).is_err());
    let mut wrong_audit = record.clone();
    wrong_audit.audit.object_ids[0] = "other-shape".into();
    assert!(super::semantic::validate_shape_set_registration_envelope(&wrong_audit).is_err());

    let mut wrong_outbox = record.clone();
    wrong_outbox.outbox.event_type = "shape_set.changed".into();
    assert!(super::semantic::validate_shape_set_registration_envelope(&wrong_outbox).is_err());

    let mut wrong_proof = record;
    let ManagementOperation::RegisterShapeSet { shape_set } = &mut wrong_proof.operation else {
        unreachable!()
    };
    shape_set.content_hash = "blake3:bad".into();
    shape_set.compiled_digest = "blake3:bad".into();
    assert!(super::semantic::validate_shape_set_registration_envelope(&wrong_proof).is_err());
}

#[test]
fn shape_set_activation_builder_binds_the_management_envelope() {
    let request = ShapeSetActivationRequest {
        generation: 2,
        expected_active_generation: Some(1),
        actor: "schema-admin".into(),
        deadline_ms: 1_000,
    };
    let legacy: ShapeSetActivationRequest = serde_json::from_value(serde_json::json!({
        "generation": 2,
        "expected_active_generation": 1,
        "actor": "schema-admin"
    }))
    .unwrap();
    assert_eq!(legacy.deadline_ms, 1_000);
    let mut invalid_deadline = request.clone();
    invalid_deadline.deadline_ms = 0;
    assert!(
        super::semantic::validate_shape_set_activation_request(
            "tenant-a",
            "service-contract",
            "shape-activate-envelope",
            &invalid_deadline,
        )
        .is_err()
    );
    let record = super::semantic::shape_set_activation_record(
        "tenant-a",
        "service-contract",
        "shape-activate-envelope",
        &request,
        8,
        12,
        None,
    );
    super::semantic::validate_shape_set_activation_envelope(&record).unwrap();

    let mut zero_generation = record.clone();
    let ManagementOperation::ActivateShapeSet { generation, .. } = &mut zero_generation.operation
    else {
        unreachable!()
    };
    *generation = 0;
    assert!(super::semantic::validate_shape_set_activation_envelope(&zero_generation).is_err());

    let mut wrong_audit = record.clone();
    wrong_audit.audit.action = "shape_set.register".into();
    assert!(super::semantic::validate_shape_set_activation_envelope(&wrong_audit).is_err());

    let mut wrong_outbox = record;
    wrong_outbox.outbox.aggregate_id = "other-shape".into();
    assert!(super::semantic::validate_shape_set_activation_envelope(&wrong_outbox).is_err());
}
