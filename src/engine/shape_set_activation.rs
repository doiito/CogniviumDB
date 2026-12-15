use super::*;

pub(super) struct ShapeSetActivationPlan {
    seq: u64,
    operation_wrapper: shape_set_activation_memory::ShapeSetActivationWrapperAdmission,
}

pub(super) fn validate_shape_set_activation_request(
    tenant: &str,
    shape_set_id: &str,
    idempotency_key: &str,
    request: &ShapeSetActivationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(tenant, idempotency_key, shape_set_id, &request.actor)?;
    if request.generation == 0 {
        return Err(Error::InvalidInput(
            "ShapeSet activation generation must be non-zero".into(),
        ));
    }
    semantic::validate_semantic_deadline(request.deadline_ms)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_shape_set_activation(
    state: &State,
    tenant: &str,
    shape_set_id: &str,
    idempotency_key: &str,
    request: &ShapeSetActivationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<ShapeSetActivationPlan> {
    validate_shape_set_activation_request(tenant, shape_set_id, idempotency_key, request)?;
    deadline.check().map_err(semantic_error)?;
    if state
        .knowledge
        .management_idempotency
        .keys()
        .any(|(owner, key)| owner == tenant && key == idempotency_key)
    {
        return Err(Error::Conflict(
            "committed ShapeSet activation must use the replay path".into(),
        ));
    }
    let target_exists = state
        .semantic
        .shape_sets
        .keys()
        .any(|(owner, id, generation)| {
            owner == tenant && id == shape_set_id && *generation == request.generation
        });
    let compiled_exists = state
        .semantic
        .compiled_shapes
        .keys()
        .any(|(owner, id, generation)| {
            owner == tenant && id == shape_set_id && *generation == request.generation
        });
    if !target_exists || !compiled_exists {
        return Err(Error::NotFound);
    }
    let active = state
        .semantic
        .active_shape_sets
        .iter()
        .find(|((owner, id), _)| owner == tenant && id == shape_set_id)
        .map(|(_, generation)| *generation);
    if active != request.expected_active_generation {
        return Err(Error::Conflict("active ShapeSet generation changed".into()));
    }
    let seq = next_sequence(state)?;
    let operation_wrapper = shape_set_activation_memory::reserve_operation_wrapper(
        shape_set_activation_memory::ShapeSetActivationInput {
            tenant,
            idempotency_key,
            shape_set_id,
            actor: &request.actor,
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    deadline.check().map_err(semantic_error)?;
    Ok(ShapeSetActivationPlan {
        seq,
        operation_wrapper,
    })
}

impl ShapeSetActivationPlan {
    pub(super) fn into_record(
        self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        shape_set_activation_memory::ShapeSetActivationAdmission,
    )> {
        let record = shape_set_activation_record(
            tenant,
            shape_set_id,
            idempotency_key,
            request,
            self.seq,
            now,
            event,
        );
        let admission = shape_set_activation_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn shape_set_activation_record(
    tenant: &str,
    shape_set_id: &str,
    idempotency_key: &str,
    request: &ShapeSetActivationRequest,
    seq: u64,
    now: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> ManagementRecord {
    ManagementRecord {
        format_version: if event.is_some() { 7 } else { 1 },
        commit_seq: seq,
        committed_at: now,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        operation: ManagementOperation::ActivateShapeSet {
            shape_set_id: shape_set_id.to_owned(),
            generation: request.generation,
            expected_active_generation: request.expected_active_generation,
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "shape_set.activate".into(),
            subject: request.actor.clone(),
            object_ids: vec![shape_set_id.to_owned()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "shape_set.activated".into(),
            aggregate_id: shape_set_id.to_owned(),
            commit_seq: seq,
            created_at: now,
            hook: event,
        },
    }
}

pub(super) fn validate_shape_set_activation_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ActivateShapeSet {
        shape_set_id,
        generation,
        ..
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted ShapeSet activation operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        shape_set_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (7, Some(_))
    );
    if !supported_event_pair
        || *generation == 0
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "shape_set.activate"
        || record.audit.object_ids.as_slice() != std::slice::from_ref(shape_set_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "shape_set.activated"
        || record.outbox.aggregate_id.as_str() != shape_set_id
    {
        return Err(Error::InvalidInput(
            "encrypted ShapeSet activation envelope is inconsistent".into(),
        ));
    }
    Ok(())
}
