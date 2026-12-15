use super::*;

pub(super) struct ShapeSetRegistrationPlan {
    content_hash: String,
    processing_profile: String,
    operation_wrapper: shape_set_registration_memory::ShapeSetOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledShapeSet,
}

pub(super) fn validate_shape_set_registration_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ShapeSetRegistrationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(
        tenant,
        idempotency_key,
        &request.shape_set_id,
        &request.actor,
    )?;
    semantic::validate_semantic_deadline(request.deadline_ms)
}

pub(super) fn prepare_shape_set_registration(
    tenant: &str,
    idempotency_key: &str,
    request: &ShapeSetRegistrationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<ShapeSetRegistrationPlan> {
    validate_shape_set_registration_request(tenant, idempotency_key, request)?;
    let limits = SemanticLimits::default();
    let compilation =
        cognivium_semantic::plan_shape_compilation(&request.document, limits, deadline, memory)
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
        .ok_or_else(|| Error::InvalidInput("ShapeSet digest length overflows".into()))?;
    let operation_wrapper = shape_set_registration_memory::reserve_operation_wrapper(
        shape_set_registration_memory::ShapeSetOperationInput {
            tenant,
            idempotency_key,
            shape_set_id: &request.shape_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes,
            processing_profile_bytes: compiled.compiled().profile.len(),
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    Ok(ShapeSetRegistrationPlan {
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

impl ShapeSetRegistrationPlan {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn into_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
        generation: u64,
        seq: u64,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        shape_set_registration_memory::ShapeSetOperationAdmission,
    )> {
        let shape_set = ShapeSetRecord {
            shape_set_id: request.shape_set_id.clone(),
            tenant_id: tenant.to_owned(),
            document: request.document.clone(),
            content_hash: self.content_hash.clone(),
            compiled_digest: self.content_hash,
            processing_profile: self.processing_profile,
            generation,
            registered_at: now,
            active: false,
        };
        let aggregate_id = shape_set.shape_set_id.clone();
        let record = ManagementRecord {
            format_version: if event.is_some() { 7 } else { 1 },
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterShapeSet { shape_set },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.to_owned(),
                action: "shape_set.register".into(),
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
                event_type: "shape_set.registered".into(),
                aggregate_id,
                commit_seq: seq,
                created_at: now,
                hook: event,
            },
        };
        let admission = shape_set_registration_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
            self.compiled,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn validate_shape_set_registration_envelope_fields(
    record: &ManagementRecord,
) -> Result<()> {
    let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted ShapeSet registration operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        &shape_set.shape_set_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (7, Some(_))
    );
    if !supported_event_pair
        || shape_set.tenant_id != record.tenant_id
        || shape_set.active
        || shape_set.generation == 0
        || shape_set.registered_at != record.committed_at
        || shape_set.compiled_digest != shape_set.content_hash
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "shape_set.register"
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&shape_set.shape_set_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "shape_set.registered"
        || record.outbox.aggregate_id != shape_set.shape_set_id
    {
        return Err(Error::InvalidInput(
            "encrypted ShapeSet registration envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub(super) fn validate_shape_set_registration_envelope(record: &ManagementRecord) -> Result<()> {
    validate_shape_set_registration_envelope_fields(record)?;
    let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
        unreachable!("ShapeSet envelope fields validated the operation variant")
    };
    compile_verified_shape_set_record(shape_set).map(|_| ())
}

#[cfg(test)]
fn compile_verified_shape_set_record(shape_set: &ShapeSetRecord) -> Result<CompiledShapeSet> {
    let profile = cognivium_semantic::ShapeProfile::parse(&shape_set.processing_profile)
        .map_err(integration_corruption)?;
    let compiled = cognivium_semantic::compile_shapes_for_profile(
        &shape_set.document,
        SemanticLimits::default(),
        profile,
    )
    .map_err(integration_corruption)?;
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != shape_set.content_hash
        || actual_digest != shape_set.compiled_digest
        || compiled.profile != shape_set.processing_profile
    {
        return Err(corrupt_message(
            "ShapeSet compiler proof does not match durable metadata",
        ));
    }
    Ok(compiled)
}
