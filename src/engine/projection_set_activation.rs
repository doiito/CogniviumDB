use super::*;

pub(super) struct ProjectionSetActivationPlan {
    seq: u64,
    operation_wrapper: projection_set_activation_memory::ProjectionSetActivationWrapperAdmission,
}

pub(super) fn validate_projection_set_activation_request(
    tenant: &str,
    projection_set_id: &str,
    idempotency_key: &str,
    request: &ProjectionSetActivationRequest,
) -> Result<()> {
    semantic::validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
    if request.generation == 0 {
        return Err(Error::InvalidInput(
            "ProjectionSet activation generation must be non-zero".into(),
        ));
    }
    semantic::validate_semantic_deadline(request.deadline_ms)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_projection_set_activation(
    state: &State,
    tenant: &str,
    projection_set_id: &str,
    idempotency_key: &str,
    request: &ProjectionSetActivationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<ProjectionSetActivationPlan> {
    validate_projection_set_activation_request(
        tenant,
        projection_set_id,
        idempotency_key,
        request,
    )?;
    deadline.check().map_err(semantic_error)?;
    if state
        .knowledge
        .management_idempotency
        .keys()
        .any(|(owner, key)| owner == tenant && key == idempotency_key)
    {
        return Err(Error::Conflict(
            "committed ProjectionSet activation must use the replay path".into(),
        ));
    }
    let target = state
        .semantic
        .projection_sets
        .iter()
        .find(|((owner, id, generation), _)| {
            owner == tenant && id == projection_set_id && *generation == request.generation
        })
        .map(|(_, record)| record)
        .ok_or(Error::NotFound)?;
    if !matches!(
        target.status,
        ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
    ) {
        return Err(Error::Conflict(
            "ProjectionSet generation is not ready".into(),
        ));
    }
    let compiled_exists =
        state
            .semantic
            .compiled_projection_sets
            .keys()
            .any(|(owner, id, generation)| {
                owner == tenant && id == projection_set_id && *generation == request.generation
            });
    if !compiled_exists {
        return Err(corrupt_message(
            "ProjectionSet activation compiled program is missing",
        ));
    }
    let active = state
        .semantic
        .active_projection_sets
        .iter()
        .find(|((owner, id), _)| owner == tenant && id == projection_set_id)
        .map(|(_, generation)| *generation);
    if active != request.expected_active_generation {
        return Err(Error::Conflict(
            "active ProjectionSet generation changed".into(),
        ));
    }
    let build_snapshot = target.build_snapshot.ok_or_else(|| {
        corrupt_message("ready ProjectionSet activation target has no build snapshot")
    })?;
    if projection_set_snapshot_is_stale(state, tenant, build_snapshot, deadline)? {
        return Err(Error::Conflict(
            "ProjectionSet build snapshot is stale; register and build a new generation".into(),
        ));
    }
    let seq = next_sequence(state)?;
    let operation_wrapper = projection_set_activation_memory::reserve_operation_wrapper(
        projection_set_activation_memory::ProjectionSetActivationInput {
            tenant,
            idempotency_key,
            projection_set_id,
            actor: &request.actor,
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    deadline.check().map_err(semantic_error)?;
    Ok(ProjectionSetActivationPlan {
        seq,
        operation_wrapper,
    })
}

fn projection_set_snapshot_is_stale(
    state: &State,
    tenant: &str,
    build_snapshot: u64,
    deadline: Deadline,
) -> Result<bool> {
    for document in &state.semantic.semantic_document_versions {
        deadline.check().map_err(semantic_error)?;
        if document.tenant_id == tenant && document.system_from > build_snapshot {
            return Ok(true);
        }
    }
    for document in state.semantic.semantic_documents.values() {
        deadline.check().map_err(semantic_error)?;
        if document.tenant_id == tenant && document.system_from > build_snapshot {
            return Ok(true);
        }
    }
    Ok(false)
}

impl ProjectionSetActivationPlan {
    pub(super) fn into_record(
        self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        projection_set_activation_memory::ProjectionSetActivationAdmission,
    )> {
        let record = projection_set_activation_record(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            self.seq,
            now,
            event,
        );
        let admission = projection_set_activation_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn projection_set_activation_record(
    tenant: &str,
    projection_set_id: &str,
    idempotency_key: &str,
    request: &ProjectionSetActivationRequest,
    seq: u64,
    now: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> ManagementRecord {
    ManagementRecord {
        format_version: if event.is_some() { 9 } else { 1 },
        commit_seq: seq,
        committed_at: now,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        operation: ManagementOperation::ActivateProjectionSet {
            projection_set_id: projection_set_id.to_owned(),
            generation: request.generation,
            expected_active_generation: request.expected_active_generation,
        },
        audit: AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "projection_set.activate".into(),
            subject: request.actor.clone(),
            object_ids: vec![projection_set_id.to_owned()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
            hook: None,
        },
        outbox: OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "projection_set.activated".into(),
            aggregate_id: projection_set_id.to_owned(),
            commit_seq: seq,
            created_at: now,
            hook: event,
        },
    }
}

pub(super) fn validate_projection_set_activation_envelope(record: &ManagementRecord) -> Result<()> {
    let ManagementOperation::ActivateProjectionSet {
        projection_set_id,
        generation,
        ..
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet activation operation is inconsistent".into(),
        ));
    };
    semantic::validate_schema_identity(
        &record.tenant_id,
        &record.idempotency_key,
        projection_set_id,
        &record.audit.subject,
    )?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (9, Some(_))
    );
    if !supported_event_pair
        || *generation == 0
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "projection_set.activate"
        || record.audit.object_ids.as_slice() != std::slice::from_ref(projection_set_id)
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "projection_set.activated"
        || record.outbox.aggregate_id.as_str() != projection_set_id
    {
        return Err(Error::InvalidInput(
            "encrypted ProjectionSet activation envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_defaults_and_deadline_are_bounded_before_state_work() {
        let request: ProjectionSetActivationRequest = serde_json::from_value(serde_json::json!({
            "generation": 1,
            "expected_active_generation": null,
            "actor": "schema-admin"
        }))
        .unwrap();
        assert_eq!(request.deadline_ms, 1_000);
        validate_projection_set_activation_request(
            "tenant-a",
            "people-view",
            "projection-activate",
            &request,
        )
        .unwrap();

        let mut zero = request.clone();
        zero.deadline_ms = 0;
        assert!(matches!(
            validate_projection_set_activation_request(
                "tenant-a",
                "people-view",
                "projection-activate",
                &zero,
            ),
            Err(Error::InvalidInput(_))
        ));

        let memory = cognivium_common::SharedMemoryBudget::new(1024);
        assert!(
            prepare_projection_set_activation(
                &State::default(),
                "tenant-a",
                "people-view",
                "projection-activate",
                &request,
                Deadline::after(Duration::ZERO),
                None,
                &memory,
            )
            .is_err()
        );
        assert_eq!(memory.usage().used, 0);
    }
}
