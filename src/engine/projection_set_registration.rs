use super::*;

pub(super) struct ProjectionSetRegistrationPlan {
    content_hash: String,
    processing_profile: String,
    operation_wrapper: projection_set_registration_memory::ProjectionSetOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledProjectionSet,
}

pub(super) fn validate_projection_set_registration_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ProjectionSetRegistrationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(
        tenant,
        idempotency_key,
        &request.projection_set_id,
        &request.actor,
    )?;
    semantic::validate_semantic_deadline(request.deadline_ms)
}

pub(super) fn prepare_projection_set_registration(
    tenant: &str,
    idempotency_key: &str,
    request: &ProjectionSetRegistrationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<ProjectionSetRegistrationPlan> {
    validate_projection_set_registration_request(tenant, idempotency_key, request)?;
    let limits = SemanticLimits::default();
    let compilation = cognivium_semantic::plan_projection_compilation(
        &request.document,
        limits,
        deadline,
        memory,
    )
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
        .ok_or_else(|| Error::InvalidInput("ProjectionSet digest length overflows".into()))?;
    let operation_wrapper = projection_set_registration_memory::reserve_operation_wrapper(
        projection_set_registration_memory::ProjectionSetOperationInput {
            tenant,
            idempotency_key,
            projection_set_id: &request.projection_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes,
            processing_profile_bytes: compiled.compiled().profile.len(),
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    Ok(ProjectionSetRegistrationPlan {
        content_hash: format!(
            "{}:{}",
            compiled.compiled().digest.algorithm,
            compiled.compiled().digest.value
        ),
        processing_profile: compiled.compiled().profile.clone(),
        operation_wrapper,
        compiled,
    })
}

impl ProjectionSetRegistrationPlan {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn into_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
        generation: u64,
        seq: u64,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        projection_set_registration_memory::ProjectionSetOperationAdmission,
    )> {
        let projection_set = ProjectionSetRecord {
            projection_set_id: request.projection_set_id.clone(),
            tenant_id: tenant.to_owned(),
            document: request.document.clone(),
            content_hash: self.content_hash.clone(),
            compiled_digest: self.content_hash,
            processing_profile: self.processing_profile,
            generation,
            registered_at: now,
            status: ProjectionGenerationStatus::Registered,
            build_snapshot: None,
            row_count: 0,
            failure_count: 0,
            result_digest: None,
        };
        let aggregate_id = projection_set.projection_set_id.clone();
        let record = ManagementRecord {
            format_version: if event.is_some() { 9 } else { 1 },
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterProjectionSet { projection_set },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.to_owned(),
                action: "projection_set.register".into(),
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
                event_type: "projection_set.registered".into(),
                aggregate_id,
                commit_seq: seq,
                created_at: now,
                hook: event,
            },
        };
        let admission = projection_set_registration_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
            self.compiled,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn validate_projection_set_registration_envelope_fields(
    record: &ManagementRecord,
) -> Result<()> {
    let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet registration operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        &projection_set.projection_set_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (9, Some(_))
    );
    if !supported_event_pair
        || projection_set.tenant_id != record.tenant_id
        || projection_set.generation == 0
        || projection_set.registered_at != record.committed_at
        || projection_set.status != ProjectionGenerationStatus::Registered
        || projection_set.build_snapshot.is_some()
        || projection_set.row_count != 0
        || projection_set.failure_count != 0
        || projection_set.result_digest.is_some()
        || projection_set.compiled_digest != projection_set.content_hash
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "projection_set.register"
        || record.audit.object_ids.as_slice()
            != std::slice::from_ref(&projection_set.projection_set_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "projection_set.registered"
        || record.outbox.aggregate_id != projection_set.projection_set_id
    {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet registration envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn validate_projection_set_registration_envelope(
    record: &ManagementRecord,
) -> Result<()> {
    validate_projection_set_registration_envelope_fields(record)?;
    let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation else {
        unreachable!("ProjectionSet envelope fields validated the operation variant")
    };
    compile_verified_projection_set_record(projection_set).map(|_| ())
}

#[cfg(test)]
fn compile_verified_projection_set_record(
    projection_set: &ProjectionSetRecord,
) -> Result<CompiledProjectionSet> {
    let compiled =
        cognivium_semantic::compile_projection(&projection_set.document, SemanticLimits::default())
            .map_err(integration_corruption)?;
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != projection_set.content_hash
        || actual_digest != projection_set.compiled_digest
        || compiled.profile != projection_set.processing_profile
    {
        return Err(corrupt_message(
            "ProjectionSet compiler proof does not match durable metadata",
        ));
    }
    Ok(compiled)
}
