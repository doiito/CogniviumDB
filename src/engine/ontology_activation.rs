use super::*;

pub(super) struct OntologyActivationPlan {
    seq: u64,
    operation_wrapper: ontology_activation_memory::OntologyActivationWrapperAdmission,
}

pub(super) fn validate_ontology_activation_request(
    tenant: &str,
    ontology_id: &str,
    idempotency_key: &str,
    request: &OntologyActivationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(tenant, idempotency_key, ontology_id, &request.actor)?;
    if request.generation == 0 {
        return Err(Error::InvalidInput(
            "Ontology activation generation must be non-zero".into(),
        ));
    }
    semantic::validate_semantic_deadline(request.deadline_ms)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_ontology_activation(
    state: &State,
    tenant: &str,
    ontology_id: &str,
    idempotency_key: &str,
    request: &OntologyActivationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<OntologyActivationPlan> {
    validate_ontology_activation_request(tenant, ontology_id, idempotency_key, request)?;
    deadline.check().map_err(semantic_error)?;
    if state
        .knowledge
        .management_idempotency
        .keys()
        .any(|(owner, key)| owner == tenant && key == idempotency_key)
    {
        return Err(Error::Conflict(
            "committed Ontology activation must use the replay path".into(),
        ));
    }
    let target_exists = state
        .semantic
        .ontologies
        .keys()
        .any(|(owner, id, generation)| {
            owner == tenant && id == ontology_id && *generation == request.generation
        });
    let compiled_exists =
        state
            .semantic
            .compiled_ontologies
            .keys()
            .any(|(owner, id, generation)| {
                owner == tenant && id == ontology_id && *generation == request.generation
            });
    if !target_exists || !compiled_exists {
        return Err(Error::NotFound);
    }
    let active = state
        .semantic
        .active_ontologies
        .iter()
        .find(|((owner, id), _)| owner == tenant && id == ontology_id)
        .map(|(_, generation)| *generation);
    if active != request.expected_active_generation {
        return Err(Error::Conflict("active Ontology generation changed".into()));
    }
    let seq = next_sequence(state)?;
    let operation_wrapper = ontology_activation_memory::reserve_operation_wrapper(
        ontology_activation_memory::OntologyActivationInput {
            tenant,
            idempotency_key,
            ontology_id,
            actor: &request.actor,
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    deadline.check().map_err(semantic_error)?;
    Ok(OntologyActivationPlan {
        seq,
        operation_wrapper,
    })
}

impl OntologyActivationPlan {
    pub(super) fn into_record(
        self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        ontology_activation_memory::OntologyActivationAdmission,
    )> {
        let record = ontology_activation_record(
            tenant,
            ontology_id,
            idempotency_key,
            request,
            self.seq,
            now,
            event,
        );
        let admission = ontology_activation_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn ontology_activation_record(
    tenant: &str,
    ontology_id: &str,
    idempotency_key: &str,
    request: &OntologyActivationRequest,
    seq: u64,
    now: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> ManagementRecord {
    ManagementRecord {
        format_version: if event.is_some() { 8 } else { 1 },
        commit_seq: seq,
        committed_at: now,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        operation: ManagementOperation::ActivateOntology {
            ontology_id: ontology_id.to_owned(),
            generation: request.generation,
            expected_active_generation: request.expected_active_generation,
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "ontology.activate".into(),
            subject: request.actor.clone(),
            object_ids: vec![ontology_id.to_owned()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "ontology.activated".into(),
            aggregate_id: ontology_id.to_owned(),
            commit_seq: seq,
            created_at: now,
            hook: event,
        },
    }
}

pub(super) fn validate_ontology_activation_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ActivateOntology {
        ontology_id,
        generation,
        ..
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted Ontology activation operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        ontology_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (8, Some(_))
    );
    if !supported_event_pair
        || *generation == 0
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "ontology.activate"
        || record.audit.object_ids.as_slice() != std::slice::from_ref(ontology_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "ontology.activated"
        || record.outbox.aggregate_id.as_str() != ontology_id
    {
        return Err(Error::InvalidInput(
            "encrypted Ontology activation envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_one_recovery_keeps_legacy_envelope_and_rebuilds_active_owner() {
        let registration = OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:Employee", "object": "urn:Person"}
            ]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let transaction = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(2));
        let (registration_record, registration_admission) =
            ontology_registration::prepare_ontology_registration(
                "tenant-a",
                "ontology-register",
                &registration,
                deadline,
                None,
                &transaction,
            )
            .unwrap()
            .into_record(
                "tenant-a",
                "ontology-register",
                &registration,
                1,
                1,
                1,
                None,
            )
            .unwrap();
        drop(registration_admission);

        let parent = cognivium_common::SharedMemoryBudget::new(128 * 1024 * 1024);
        let limits = cognivium_retention_catalog::RetentionCatalogLimits::default();
        let mut state = State::for_retention_recovery(
            &parent,
            limits,
            16 * 1024 * 1024,
            cognivium_hook_ir::TrustedKeys::default(),
            None,
        )
        .unwrap();
        persistence::apply_management_record(&mut state, registration_record).unwrap();

        let request = OntologyActivationRequest {
            generation: 1,
            expected_active_generation: None,
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let mut record = ontology_activation_record(
            "tenant-a",
            "people",
            "ontology-activate",
            &request,
            2,
            2,
            None,
        );
        record.audit.action = "ontology.enable".into();
        record.outbox.event_type = "ontology.enabled".into();
        assert!(validate_ontology_activation_envelope(&record).is_err());

        persistence::apply_management_record(&mut state, record).unwrap();
        assert_eq!(
            state
                .semantic
                .active_ontologies
                .get(&("tenant-a".into(), "people".into())),
            Some(&1)
        );
        assert!(
            state
                .semantic
                .ontology_active_catalog_memory_bytes("tenant-a", "people")
                > 0
        );
    }
}
