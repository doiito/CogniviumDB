use super::*;

pub(super) struct OntologyRegistrationPlan {
    content_hash: String,
    processing_profile: String,
    operation_wrapper: ontology_registration_memory::OntologyOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledOntology,
}

pub(super) fn validate_ontology_registration_request(
    tenant: &str,
    idempotency_key: &str,
    request: &OntologyRegistrationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(
        tenant,
        idempotency_key,
        &request.ontology_id,
        &request.actor,
    )?;
    semantic::validate_semantic_deadline(request.deadline_ms)
}

pub(super) fn prepare_ontology_registration(
    tenant: &str,
    idempotency_key: &str,
    request: &OntologyRegistrationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<OntologyRegistrationPlan> {
    validate_ontology_registration_request(tenant, idempotency_key, request)?;
    let limits = SemanticLimits::default();
    let compilation =
        cognivium_semantic::plan_ontology_compilation(&request.document, limits, deadline, memory)
            .map_err(semantic::semantic_write_error)?;
    let compiled = compilation
        .execute(&request.document, limits, deadline, memory)
        .map_err(semantic::semantic_write_error)?;
    let content_hash_bytes = compiled
        .compiled()
        .digest
        .algorithm
        .len()
        .checked_add(1)
        .and_then(|bytes| bytes.checked_add(compiled.compiled().digest.value.len()))
        .ok_or_else(|| Error::InvalidInput("Ontology digest length overflows".into()))?;
    let operation_wrapper = ontology_registration_memory::reserve_operation_wrapper(
        ontology_registration_memory::OntologyOperationInput {
            tenant,
            idempotency_key,
            ontology_id: &request.ontology_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes,
            processing_profile_bytes: compiled.compiled().profile.len(),
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    Ok(OntologyRegistrationPlan {
        content_hash: semantic::digest_string(&compiled.compiled().digest),
        processing_profile: compiled.compiled().profile.clone(),
        operation_wrapper,
        compiled,
    })
}

impl OntologyRegistrationPlan {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn into_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
        generation: u64,
        seq: u64,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        ontology_registration_memory::OntologyOperationAdmission,
    )> {
        let ontology = OntologyRecord {
            ontology_id: request.ontology_id.clone(),
            tenant_id: tenant.to_owned(),
            document: request.document.clone(),
            content_hash: self.content_hash.clone(),
            compiled_digest: self.content_hash,
            processing_profile: self.processing_profile,
            generation,
            registered_at: now,
            active: false,
        };
        let aggregate_id = ontology.ontology_id.clone();
        let record = ManagementRecord {
            format_version: if event.is_some() { 8 } else { 1 },
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterOntology { ontology },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.to_owned(),
                action: "ontology.register".into(),
                subject: request.actor.clone(),
                object_ids: vec![aggregate_id.clone()],
                outcome: "committed".into(),
                timestamp: now,
                commit_seq: seq,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.to_owned(),
                event_type: "ontology.registered".into(),
                aggregate_id,
                commit_seq: seq,
                created_at: now,
                hook: event,
            },
        };
        let admission = ontology_registration_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
            self.compiled,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn validate_ontology_registration_envelope_fields(
    record: &ManagementRecord,
) -> Result<()> {
    let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted Ontology registration operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        &ontology.ontology_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (8, Some(_))
    );
    if !supported_event_pair
        || ontology.tenant_id != record.tenant_id
        || ontology.active
        || ontology.generation == 0
        || ontology.registered_at != record.committed_at
        || ontology.compiled_digest != ontology.content_hash
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "ontology.register"
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&ontology.ontology_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "ontology.registered"
        || record.outbox.aggregate_id != ontology.ontology_id
    {
        return Err(Error::InvalidInput(
            "encrypted Ontology registration envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn validate_ontology_registration_envelope(record: &ManagementRecord) -> Result<()> {
    validate_ontology_registration_envelope_fields(record)?;
    let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
        unreachable!("Ontology envelope fields validated the operation variant")
    };
    let compiled = cognivium_semantic::compile_ontology(
        &ontology.document,
        SemanticLimits::default(),
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(integration_corruption)?;
    ontology_registration_memory::validate_compiled_record(record, &compiled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_one_recovery_keeps_legacy_audit_compatibility_and_bounded_owner() {
        let request = OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:Employee", "object": "urn:Person"}
            ]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        };
        let transaction = cognivium_common::SharedMemoryBudget::new(64 * 1024 * 1024);
        let deadline = Deadline::after(Duration::from_secs(2));
        let (mut record, admission) = prepare_ontology_registration(
            "tenant-a",
            "ontology-register",
            &request,
            deadline,
            None,
            &transaction,
        )
        .unwrap()
        .into_record("tenant-a", "ontology-register", &request, 1, 1, 1, None)
        .unwrap();
        drop(admission);
        record.audit.action = "ontology.create".into();
        record.outbox.event_type = "ontology.created".into();
        assert!(validate_ontology_registration_envelope_fields(&record).is_err());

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
        persistence::apply_management_record(&mut state, record).unwrap();
        assert!(
            state
                .semantic
                .ontologies
                .contains_key(&("tenant-a".into(), "people".into(), 1))
        );
        assert!(
            state
                .semantic
                .ontology_catalog_memory_bytes("tenant-a", "people", 1)
                > 0
        );
    }
}
