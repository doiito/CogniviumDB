use super::*;

#[path = "semantic_export.rs"]
pub(in crate::engine) mod export;

#[cfg(test)]
pub(super) use super::ontology_activation::ontology_activation_record;
pub(super) use super::ontology_activation::{
    prepare_ontology_activation, validate_ontology_activation_envelope,
    validate_ontology_activation_request,
};
#[cfg(test)]
pub(super) use super::ontology_registration::validate_ontology_registration_envelope;
pub(super) use super::ontology_registration::{
    prepare_ontology_registration, validate_ontology_registration_envelope_fields,
    validate_ontology_registration_request,
};
#[cfg(test)]
pub(super) use super::projection_set_activation::projection_set_activation_record;
pub(super) use super::projection_set_activation::{
    prepare_projection_set_activation, validate_projection_set_activation_envelope,
    validate_projection_set_activation_request,
};
#[cfg(test)]
pub(super) use super::projection_set_registration::validate_projection_set_registration_envelope;
pub(super) use super::projection_set_registration::{
    prepare_projection_set_registration, validate_projection_set_registration_envelope_fields,
    validate_projection_set_registration_request,
};

#[derive(Default)]
struct SchemaCommitInputs {
    projection_proof_memory_bytes: Option<usize>,
    projection_deadline: Option<Deadline>,
    context_commit: Option<(
        context_registration_memory::ContextOperationAdmission,
        Deadline,
    )>,
    shape_set_commit: Option<(
        shape_set_registration_memory::ShapeSetOperationAdmission,
        Deadline,
    )>,
    shape_set_activation_commit: Option<(
        shape_set_activation_memory::ShapeSetActivationAdmission,
        Deadline,
    )>,
    ontology_commit: Option<(
        ontology_registration_memory::OntologyOperationAdmission,
        Deadline,
    )>,
    ontology_activation_commit: Option<(
        ontology_activation_memory::OntologyActivationAdmission,
        Deadline,
    )>,
    projection_set_commit: Option<(
        projection_set_registration_memory::ProjectionSetOperationAdmission,
        Deadline,
    )>,
    projection_set_activation_commit: Option<(
        projection_set_activation_memory::ProjectionSetActivationAdmission,
        Deadline,
    )>,
}
#[cfg(test)]
pub(super) use super::shape_set_activation::shape_set_activation_record;
pub(super) use super::shape_set_activation::{
    prepare_shape_set_activation, validate_shape_set_activation_envelope,
    validate_shape_set_activation_request,
};
#[cfg(test)]
pub(super) use super::shape_set_registration::validate_shape_set_registration_envelope;
pub(super) use super::shape_set_registration::{
    prepare_shape_set_registration, validate_shape_set_registration_envelope_fields,
    validate_shape_set_registration_request,
};

pub(super) struct ContextRegistrationPlan {
    content_hash: String,
    processing_profile: String,
    operation_wrapper: context_registration_memory::ContextOperationWrapperAdmission,
}

pub(super) fn validate_context_registration_request(
    tenant: &str,
    idempotency_key: &str,
    request: &ContextRegistrationRequest,
) -> Result<()> {
    knowledge::validate_management_identity(tenant, idempotency_key)?;
    if request.actor.trim().is_empty() {
        return Err(Error::InvalidInput("context actor is required".into()));
    }
    validate_semantic_deadline(request.deadline_ms)?;
    validate_context_document(&request.context_id, &request.document)
}

pub(super) fn prepare_context_registration(
    tenant: &str,
    idempotency_key: &str,
    request: &ContextRegistrationRequest,
    deadline: Deadline,
    event: Option<&OutboxHookRoute>,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<ContextRegistrationPlan> {
    validate_context_registration_request(tenant, idempotency_key, request)?;
    deadline.check().map_err(semantic_error)?;
    let limits = SemanticLimits::default();
    let plan =
        cognivium_semantic::plan_context_compilation(&request.document, limits, deadline, memory)
            .map_err(semantic_write_error)?;
    let compiled = plan
        .execute(&request.document, limits, deadline, memory)
        .map_err(semantic_write_error)?;
    let content_hash_bytes = compiled
        .context()
        .digest
        .algorithm
        .len()
        .checked_add(1)
        .and_then(|bytes| bytes.checked_add(compiled.context().digest.value.len()))
        .ok_or_else(|| Error::InvalidInput("Context digest length overflows".into()))?;
    let profile = ProcessingProfile::for_context(compiled.context()).name();
    let operation_wrapper = context_registration_memory::reserve_operation_wrapper(
        context_registration_memory::ContextOperationInput {
            tenant,
            idempotency_key,
            context_id: &request.context_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes,
            processing_profile_bytes: profile.len(),
            event_route: event.and_then(|hook| hook.route.as_deref()),
        },
        memory,
    )?;
    let content_hash = format!(
        "{}:{}",
        compiled.context().digest.algorithm,
        compiled.context().digest.value
    );
    let processing_profile = profile.to_owned();
    drop(compiled);
    Ok(ContextRegistrationPlan {
        content_hash,
        processing_profile,
        operation_wrapper,
    })
}

impl ContextRegistrationPlan {
    pub(super) fn into_record(
        self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
        seq: u64,
        now: TimestampMillis,
        event: Option<OutboxHookRoute>,
    ) -> Result<(
        ManagementRecord,
        context_registration_memory::ContextOperationAdmission,
    )> {
        let context = ContextRecord {
            context_id: request.context_id.clone(),
            tenant_id: tenant.to_owned(),
            content_hash: self.content_hash.clone(),
            document: request.document.clone(),
            compiled_digest: self.content_hash.clone(),
            processing_profile: self.processing_profile,
            generation: seq,
            registered_at: now,
            active: true,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "context.register".into(),
            subject: request.actor.clone(),
            object_ids: vec![request.context_id.clone(), self.content_hash.clone()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
            hook: None,
        };
        let record = ManagementRecord {
            format_version: if event.is_some() { 6 } else { 1 },
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterContext { context },
            audit,
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.to_owned(),
                event_type: "context.registered".into(),
                aggregate_id: self.content_hash,
                commit_seq: seq,
                created_at: now,
                hook: event,
            },
        };
        let admission = context_registration_memory::finish_operation_admission(
            &record,
            self.operation_wrapper,
        )?;
        admission.validate(&record)?;
        Ok((record, admission))
    }
}

pub(super) fn validate_context_registration_envelope_fields(
    record: &ManagementRecord,
) -> Result<()> {
    let ManagementOperation::RegisterContext { context } = &record.operation else {
        return Err(Error::InvalidInput(
            "encrypted Context registration operation is inconsistent".into(),
        ));
    };
    knowledge::validate_management_identity(&record.tenant_id, &record.idempotency_key)?;
    let supported_event_pair = matches!(
        (record.format_version, record.outbox.hook.as_ref()),
        (1, None) | (6, Some(_))
    );
    if !supported_event_pair
        || context.tenant_id != record.tenant_id
        || !context.active
        || context.generation != record.commit_seq
        || context.registered_at != record.committed_at
        || context.compiled_digest != context.content_hash
        || !matches!(
            context.processing_profile.as_str(),
            cognivium_semantic::SEMANTIC_PROFILE
                | cognivium_semantic::CONTAINER_PROFILE
                | cognivium_semantic::FLATTENED_PROFILE
                | cognivium_semantic::DIRECTION_PROFILE
                | cognivium_semantic::LANGUAGE_PROFILE
                | cognivium_semantic::DATATYPE_PROFILE
        )
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.commit_seq != record.commit_seq
        || record.audit.timestamp != record.committed_at
        || record.audit.action != "context.register"
        || record.audit.subject.trim().is_empty()
        || record.audit.object_ids.len() != 2
        || record.audit.object_ids[0] != context.context_id
        || record.audit.object_ids[1] != context.content_hash
        || record.audit.outcome != "committed"
        || record.audit.hook.is_some()
        || record.outbox.id.is_empty()
        || record.outbox.tenant_id != record.tenant_id
        || record.outbox.commit_seq != record.commit_seq
        || record.outbox.created_at != record.committed_at
        || record.outbox.event_type != "context.registered"
        || record.outbox.aggregate_id != context.content_hash
    {
        return Err(Error::InvalidInput(
            "encrypted Context registration envelope is inconsistent".into(),
        ));
    }
    validate_context_document(&context.context_id, &context.document)
}

#[cfg(test)]
pub(super) fn validate_context_registration_envelope(record: &ManagementRecord) -> Result<()> {
    validate_context_registration_envelope_fields(record)?;
    let ManagementOperation::RegisterContext { context } = &record.operation else {
        unreachable!("Context envelope fields validated the operation variant")
    };
    validate_context_record(context)
}

pub(super) struct SemanticWritePreparation {
    pub document_id: String,
    pub version: u64,
    pub commit_seq: u64,
    pub operation: IntegrationOperation,
    pub admission: semantic_write_memory::SemanticOperationAdmission,
}

pub(super) fn prepare_semantic_write(
    state: &State,
    tenant: &str,
    request: &SemanticDocumentWriteRequest,
    deadline: Deadline,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<SemanticWritePreparation> {
    let id = request
        .id
        .clone()
        .unwrap_or_else(|| resource_id(tenant, "semantic-document"));
    if id.trim().is_empty() || id.len() > 1_024 {
        return Err(Error::InvalidInput(
            "semantic document ID must contain 1..1024 bytes".into(),
        ));
    }
    let existing = state
        .semantic
        .semantic_documents
        .get(&id)
        .filter(|record| record.tenant_id == tenant);
    if state
        .semantic
        .semantic_documents
        .get(&id)
        .is_some_and(|record| record.tenant_id != tenant)
    {
        return Err(Error::NotFound);
    }
    let version = next_object_version(
        existing.map(|record| record.version),
        request.expected_version,
    )?;
    let context_record = state
        .semantic
        .contexts
        .get(&(tenant.into(), request.context_hash.clone()))
        .filter(|record| record.active)
        .ok_or(Error::NotFound)?;
    let limits = SemanticLimits::default();
    let context_plan = cognivium_semantic::plan_registered_context_compilation(
        &context_record.document,
        limits,
        deadline,
        &context_record.processing_profile,
        memory,
    )
    .map_err(semantic_write_error)?;
    let bounded_context = context_plan
        .execute(&context_record.document, limits, deadline, memory)
        .map_err(semantic_write_error)?;
    if digest_string(&bounded_context.context().digest) != context_record.compiled_digest {
        return Err(corrupt_message("Context compiler proof changed"));
    }
    let profile = validate_compiled_context_record(context_record, bounded_context.context())?;
    let processing_plan = cognivium_semantic::plan_document_processing_for_profile(
        &request.document,
        bounded_context.context(),
        limits,
        deadline,
        profile,
    )
    .map_err(semantic_write_error)?;
    let bounded_processed = processing_plan
        .execute(
            &request.document,
            bounded_context.context(),
            limits,
            deadline,
            memory,
        )
        .map_err(semantic_write_error)?;
    drop(bounded_context);
    let (processed, processing_owner) = bounded_processed.into_parts();
    let (shape_generations, shape_generation_owner) =
        validate_semantic_shapes_bounded(state, tenant, &processed, deadline, memory)?;
    let ontology_entry = active_ontology(state, tenant, request.ontology_id.as_deref())?;
    let (derived_kernel, inference_owner) = if let Some((_, _, compiled)) = ontology_entry.as_ref()
    {
        let plan = cognivium_semantic::plan_inference_execution(
            &processed, compiled, limits, deadline, memory,
        )
        .map_err(semantic_write_error)?;
        let bounded = plan
            .execute(&processed, compiled, limits, deadline, memory)
            .map_err(semantic_write_error)?;
        let (statements, owner) = bounded.into_parts();
        (statements, Some(owner))
    } else {
        (Vec::new(), None)
    };
    let projection_entry = active_projection(state, tenant, request.projection_set_id.as_deref())?;
    let (projected_kernel, projection_owner, projection_error_code) =
        if let Some((_, _, compiled)) = projection_entry.as_ref() {
            match cognivium_semantic::plan_projection_execution(
                &processed,
                ontology_entry.as_ref().map(|(_, _, value)| *value),
                compiled,
                limits,
                cognivium_wal::MAX_FRAME_PAYLOAD_BYTES,
                deadline,
                memory,
            ) {
                Ok(plan) => {
                    let bounded = plan
                        .execute(
                            &processed,
                            ontology_entry.as_ref().map(|(_, _, value)| *value),
                            compiled,
                            limits,
                            deadline,
                            memory,
                        )
                        .map_err(semantic_write_error)?;
                    let (rows, owner) = bounded.into_parts();
                    (rows, Some(owner), None)
                }
                Err(error) if error.code == "PROJECTION_FAILED" => {
                    (Vec::new(), None, Some(error.code))
                }
                Err(error) => return Err(semantic_write_error(error)),
            }
        } else {
            (Vec::new(), None, None)
        };
    let seq = next_sequence(state)?;
    let ontology_wrapper = ontology_entry
        .as_ref()
        .map(|(record, digest, _)| {
            semantic_write_memory::digest_string_bytes(digest)
                .map(|bytes| (record.ontology_id.as_str(), bytes))
        })
        .transpose()?;
    let projection_wrapper = projection_entry
        .as_ref()
        .map(|(record, digest, _)| {
            semantic_write_memory::digest_string_bytes(digest)
                .map(|bytes| (record.projection_set_id.as_str(), bytes))
        })
        .transpose()?;
    let wrapper_owner = semantic_write_memory::reserve_operation_wrapper_memory(
        semantic_write_memory::SemanticOperationWrapperInput {
            tenant,
            document_id: &id,
            context_hash: &request.context_hash,
            source_document: &request.document,
            ontology: ontology_wrapper,
            projection: projection_wrapper,
            projection_error_code: projection_error_code.as_deref(),
            derived_count: derived_kernel.len(),
            row_count: projected_kernel.len(),
        },
        memory,
    )?;
    let derived = ontology_entry
        .as_ref()
        .map_or_else(Vec::new, |(record, _, _)| {
            derived_kernel
                .into_iter()
                .map(|statement| DerivedSemanticRecord {
                    tenant_id: tenant.into(),
                    semantic_document_id: id.clone(),
                    semantic_document_version: version,
                    ontology_id: record.ontology_id.clone(),
                    ontology_generation: record.generation,
                    statement,
                    system_from: seq,
                    system_to: None,
                })
                .collect()
        });
    let rows = projection_entry
        .as_ref()
        .map_or_else(Vec::new, |(record, _, _)| {
            projected_kernel
                .into_iter()
                .map(|row| TypedProjectionRecord {
                    tenant_id: tenant.into(),
                    semantic_document_id: id.clone(),
                    semantic_document_version: version,
                    projection_set_id: record.projection_set_id.clone(),
                    projection_generation: record.generation,
                    row,
                    system_from: seq,
                    system_to: None,
                })
                .collect()
        });
    let document = SemanticDocumentRecord {
        id: id.clone(),
        tenant_id: tenant.into(),
        source_document: request.document.clone(),
        context_hash: request.context_hash.clone(),
        context_generation: context_record.generation,
        processed,
        shape_generations,
        ontology_id: ontology_entry
            .as_ref()
            .map(|(record, _, _)| record.ontology_id.clone()),
        ontology_generation: ontology_entry
            .as_ref()
            .map(|(record, _, _)| record.generation),
        ontology_digest: ontology_entry
            .as_ref()
            .map(|(_, compiled, _)| digest_string(compiled)),
        projection_set_id: projection_entry
            .as_ref()
            .map(|(record, _, _)| record.projection_set_id.clone()),
        projection_generation: projection_entry
            .as_ref()
            .map(|(record, _, _)| record.generation),
        projection_digest: projection_entry
            .as_ref()
            .map(|(_, compiled, _)| digest_string(compiled)),
        projection_status: if projection_entry.is_none() {
            SemanticProjectionStatus::NotRequested
        } else if projection_error_code.is_some() {
            SemanticProjectionStatus::Failed
        } else {
            SemanticProjectionStatus::Succeeded
        },
        projection_error_code,
        version,
        system_from: seq,
        system_to: None,
        deleted: false,
    };
    let operation = IntegrationOperation::UpsertSemanticDocument {
        document: Box::new(document),
        derived,
        rows,
    };
    let admission = semantic_write_memory::finish_operation_admission(
        &operation,
        wrapper_owner,
        processing_owner,
        shape_generation_owner,
        inference_owner,
        projection_owner,
    )?;
    admission.validate(&operation)?;
    Ok(SemanticWritePreparation {
        document_id: id,
        version,
        commit_seq: seq,
        operation,
        admission,
    })
}

impl Database {
    pub fn register_context(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_context_registration_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let now = now_millis();
        let (seq, event) = {
            let state = self.state.read().map_err(lock_error)?;
            (
                next_sequence(&state)?,
                hook_rules::route_context_registration_outbox(&state, tenant, deadline, now)?,
            )
        };
        let plan = prepare_context_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            self.resource_governor.retained_memory(),
        )?;
        let (record, admission) =
            plan.into_record(tenant, idempotency_key, request, seq, now, event)?;
        self.commit_context_registration(record, admission, deadline)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_context_registration_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_context_registration_envelope(record)
    }

    pub fn contexts(&self, tenant: &str) -> Result<SchemaListResponse<ContextRecord>> {
        let deadline = schema_list::deadline();
        self.contexts_with_deadline(tenant, deadline)
    }

    pub(crate) fn contexts_with_deadline(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<SchemaListResponse<ContextRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        schema_list::contexts(
            &state,
            tenant,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }

    pub fn register_shape_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_shape_set_registration_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let now = now_millis();
        let (seq, generation, event) = {
            let state = self.state.read().map_err(lock_error)?;
            let generation = next_schema_generation(
                state
                    .semantic
                    .shape_sets
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.shape_set_id)
                    .map(|(_, _, generation)| *generation),
                "ShapeSet",
            )?;
            let event = hook_rules::route_shape_set_outbox(
                &state,
                tenant,
                "shape_set.registered",
                deadline,
                now,
            )?;
            (next_sequence(&state)?, generation, event)
        };
        let plan = prepare_shape_set_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            self.resource_governor.retained_memory(),
        )?;
        let (record, admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        self.commit_shape_set_registration(record, admission, deadline)
    }

    pub fn activate_shape_set(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_shape_set_activation_request(tenant, shape_set_id, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        let now = now_millis();
        let (plan, event) = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let event = hook_rules::route_shape_set_outbox(
                &state,
                tenant,
                "shape_set.activated",
                deadline,
                now,
            )?;
            let plan = prepare_shape_set_activation(
                &state,
                tenant,
                shape_set_id,
                idempotency_key,
                request,
                deadline,
                event.as_ref(),
                self.resource_governor.retained_memory(),
            )?;
            (plan, event)
        };
        let (record, admission) =
            plan.into_record(tenant, shape_set_id, idempotency_key, request, now, event)?;
        self.commit_shape_set_activation(record, admission, deadline)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_shape_set_registration_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_shape_set_registration_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_shape_set_activation_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_shape_set_activation_envelope(record)
    }

    pub fn shape_sets(&self, tenant: &str) -> Result<SchemaListResponse<ShapeSetRecord>> {
        let deadline = schema_list::deadline();
        self.shape_sets_with_deadline(tenant, deadline)
    }

    pub(crate) fn shape_sets_with_deadline(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<SchemaListResponse<ShapeSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        schema_list::shape_sets(
            &state,
            tenant,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }

    pub fn register_ontology(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_ontology_registration_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let now = now_millis();
        let (seq, generation, event) = {
            let state = self.state.read().map_err(lock_error)?;
            let generation = next_schema_generation(
                state
                    .semantic
                    .ontologies
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.ontology_id)
                    .map(|(_, _, generation)| *generation),
                "Ontology",
            )?;
            let event = hook_rules::route_ontology_outbox(
                &state,
                tenant,
                "ontology.registered",
                deadline,
                now,
            )?;
            (next_sequence(&state)?, generation, event)
        };
        let plan = prepare_ontology_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            self.resource_governor.retained_memory(),
        )?;
        let (record, admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        self.commit_ontology_registration(record, admission, deadline)
    }

    pub fn activate_ontology(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_ontology_activation_request(tenant, ontology_id, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        let now = now_millis();
        let (plan, event) = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let event = hook_rules::route_ontology_outbox(
                &state,
                tenant,
                "ontology.activated",
                deadline,
                now,
            )?;
            let plan = prepare_ontology_activation(
                &state,
                tenant,
                ontology_id,
                idempotency_key,
                request,
                deadline,
                event.as_ref(),
                self.resource_governor.retained_memory(),
            )?;
            (plan, event)
        };
        let (record, admission) =
            plan.into_record(tenant, ontology_id, idempotency_key, request, now, event)?;
        self.commit_ontology_activation(record, admission, deadline)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_ontology_registration_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_ontology_registration_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_ontology_activation_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_ontology_activation_envelope(record)
    }

    pub fn ontologies(&self, tenant: &str) -> Result<SchemaListResponse<OntologyRecord>> {
        let deadline = schema_list::deadline();
        self.ontologies_with_deadline(tenant, deadline)
    }

    pub(crate) fn ontologies_with_deadline(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<SchemaListResponse<OntologyRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        schema_list::ontologies(
            &state,
            tenant,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }

    pub fn register_projection_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_projection_set_registration_request(tenant, idempotency_key, request)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let now = now_millis();
        let (seq, generation, event) = {
            let state = self.state.read().map_err(lock_error)?;
            let generation = next_schema_generation(
                state
                    .semantic
                    .projection_sets
                    .keys()
                    .filter(|(owner, id, _)| owner == tenant && id == &request.projection_set_id)
                    .map(|(_, _, generation)| *generation),
                "ProjectionSet",
            )?;
            let event = hook_rules::route_projection_set_outbox(
                &state,
                tenant,
                "projection_set.registered",
                deadline,
                now,
            )?;
            (next_sequence(&state)?, generation, event)
        };
        let plan = prepare_projection_set_registration(
            tenant,
            idempotency_key,
            request,
            deadline,
            event.as_ref(),
            self.resource_governor.retained_memory(),
        )?;
        let (record, admission) = plan.into_record(
            tenant,
            idempotency_key,
            request,
            generation,
            seq,
            now,
            event,
        )?;
        self.commit_projection_set_registration(record, admission, deadline)
    }

    pub fn projection_sets(&self, tenant: &str) -> Result<SchemaListResponse<ProjectionSetRecord>> {
        let deadline = schema_list::deadline();
        self.projection_sets_with_deadline(tenant, deadline)
    }

    pub(crate) fn projection_sets_with_deadline(
        &self,
        tenant: &str,
        deadline: Deadline,
    ) -> Result<SchemaListResponse<ProjectionSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        schema_list::projection_sets(
            &state,
            tenant,
            self.resource_governor.retained_memory(),
            deadline,
        )
    }

    pub fn build_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let now = now_millis();
        let state = self.state.read().map_err(lock_error)?;
        let event = hook_rules::route_projection_set_outbox(
            &state,
            tenant,
            "projection_set.built",
            deadline,
            now,
        )?;
        let key = (tenant.into(), projection_set_id.into(), request.generation);
        let metadata = state
            .semantic
            .projection_sets
            .get(&key)
            .ok_or(Error::NotFound)?;
        if metadata.status != ProjectionGenerationStatus::Registered {
            return Err(Error::Conflict(
                "ProjectionSet generation is not registered".into(),
            ));
        }
        let compiled = state
            .semantic
            .compiled_projection_sets
            .get(&key)
            .ok_or_else(|| corrupt_message("ProjectionSet compiled program is missing"))?;
        let snapshot_seq = state.commit_seq;
        let seq = next_sequence(&state)?;
        let output = project_snapshot(
            &state,
            tenant,
            projection_set_id,
            request.generation,
            compiled,
            seq,
            deadline,
            self.resource_governor.retained_memory(),
        )?;
        let result_digest =
            output.result_digest(deadline, self.resource_governor.retained_memory())?;
        let proof_memory_bytes = output.proof_memory_bytes();
        let (rows, failure_count, _build_memory) = output.into_parts();
        drop(state);
        let record = projection_set_build_record(ProjectionBuildRecordInput {
            tenant,
            idempotency_key,
            actor: &request.actor,
            projection_set_id,
            generation: request.generation,
            snapshot_seq,
            commit_seq: seq,
            committed_at: now,
            rows,
            failure_count,
            result_digest,
            event,
        });
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                projection_proof_memory_bytes: Some(proof_memory_bytes),
                projection_deadline: Some(deadline),
                ..SchemaCommitInputs::default()
            },
        )
    }

    pub fn activate_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_projection_set_activation_request(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
        )?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        deadline.check().map_err(semantic_error)?;
        let now = now_millis();
        let (plan, event) = {
            let state = self.state.read().map_err(lock_error)?;
            if let Some(response) = knowledge::replay_management(&state, tenant, idempotency_key)? {
                return Ok(response);
            }
            let event = hook_rules::route_projection_set_outbox(
                &state,
                tenant,
                "projection_set.activated",
                deadline,
                now,
            )?;
            let plan = prepare_projection_set_activation(
                &state,
                tenant,
                projection_set_id,
                idempotency_key,
                request,
                deadline,
                event.as_ref(),
                self.resource_governor.retained_memory(),
            )?;
            (plan, event)
        };
        let (record, admission) = plan.into_record(
            tenant,
            projection_set_id,
            idempotency_key,
            request,
            now,
            event,
        )?;
        self.commit_projection_set_activation(record, admission, deadline)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_projection_set_registration_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_projection_set_registration_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_projection_set_build_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        super::semantic_projection_build::validate_projection_set_build_envelope(record)
    }

    #[cfg(test)]
    pub(crate) fn test_validate_projection_set_activation_record(
        &self,
        record: &ManagementRecord,
    ) -> Result<()> {
        validate_projection_set_activation_envelope(record)
    }

    pub fn upsert_semantic_document(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let memory = self.resource_governor.retained_memory();
        let prepared = prepare_semantic_write(&state, tenant, request, deadline, memory)?;
        drop(state);
        self.commit_semantic_integration(
            tenant,
            idempotency_key,
            prepared.operation,
            "semantic_document.upsert",
            "semantic_document.changed",
            &prepared.document_id,
            prepared.version,
            deadline,
            prepared.admission,
        )
    }

    pub fn semantic_document(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<SemanticDocumentRecord> {
        let state = self.state.read().map_err(lock_error)?;
        super::semantic_read::visible_document(
            &state,
            tenant,
            id,
            snapshot_seq,
            Deadline::unbounded(),
        )
        .cloned()
    }

    pub fn export_semantic_document(
        &self,
        tenant: &str,
        id: &str,
        request: &SemanticExportRequest,
    ) -> Result<SemanticDocumentExport> {
        self.read_semantic_dataset(tenant, id, request, None)
    }

    /// Select default or named RDF graph statements from one pinned document.
    /// The original dataset digest and the selected content digest are distinct.
    pub fn query_semantic_graph(
        &self,
        tenant: &str,
        id: &str,
        request: &SemanticExportRequest,
        pattern: crate::GraphPattern<'_>,
    ) -> Result<SemanticDocumentExport> {
        if request.format != SemanticExportFormat::NQuads {
            return Err(Error::InvalidInput("graph queries require N-Quads".into()));
        }
        self.read_semantic_dataset(tenant, id, request, Some(pattern))
    }

    fn read_semantic_dataset(
        &self,
        tenant: &str,
        id: &str,
        request: &SemanticExportRequest,
        pattern: Option<crate::GraphPattern<'_>>,
    ) -> Result<SemanticDocumentExport> {
        let duration = export::validate(tenant, request)?;
        let deadline = Deadline::after(duration);
        let (document, context, snapshot) = {
            let state = self.state.read().map_err(lock_error)?;
            let (document, context, snapshot) =
                export::inputs(&state, tenant, id, request, deadline)?;
            (document.clone(), context.clone(), snapshot)
        };
        export::render_selected(document, context, snapshot, request, deadline, pattern, Ok)
    }

    fn commit_context_registration(
        &self,
        record: ManagementRecord,
        operation_admission: context_registration_memory::ContextOperationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                context_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_shape_set_registration(
        &self,
        record: ManagementRecord,
        operation_admission: shape_set_registration_memory::ShapeSetOperationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                shape_set_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_shape_set_activation(
        &self,
        record: ManagementRecord,
        operation_admission: shape_set_activation_memory::ShapeSetActivationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                shape_set_activation_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_ontology_registration(
        &self,
        record: ManagementRecord,
        operation_admission: ontology_registration_memory::OntologyOperationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                ontology_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_ontology_activation(
        &self,
        record: ManagementRecord,
        operation_admission: ontology_activation_memory::OntologyActivationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                ontology_activation_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_projection_set_registration(
        &self,
        record: ManagementRecord,
        operation_admission: projection_set_registration_memory::ProjectionSetOperationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                projection_set_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_projection_set_activation(
        &self,
        record: ManagementRecord,
        operation_admission: projection_set_activation_memory::ProjectionSetActivationAdmission,
        deadline: Deadline,
    ) -> Result<ManagementResponse> {
        self.commit_schema_record_inner(
            record,
            SchemaCommitInputs {
                projection_set_activation_commit: Some((operation_admission, deadline)),
                ..SchemaCommitInputs::default()
            },
        )
    }

    fn commit_schema_record_inner(
        &self,
        record: ManagementRecord,
        inputs: SchemaCommitInputs,
    ) -> Result<ManagementResponse> {
        let SchemaCommitInputs {
            projection_proof_memory_bytes,
            projection_deadline,
            context_commit,
            shape_set_commit,
            shape_set_activation_commit,
            ontology_commit,
            ontology_activation_commit,
            projection_set_commit,
            projection_set_activation_commit,
        } = inputs;
        let seq = record.commit_seq;
        let response_key = (record.tenant_id.clone(), record.idempotency_key.clone());
        let context_registration = matches!(
            record.operation,
            ManagementOperation::RegisterContext { .. }
        );
        match (context_registration, context_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_context_registration_envelope_fields(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online Context registration is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-Context schema record has a Context operation admission",
                ));
            }
            (false, None) => {}
        }
        let shape_set_registration = matches!(
            record.operation,
            ManagementOperation::RegisterShapeSet { .. }
        );
        let shape_set_deadline = shape_set_commit.as_ref().map(|(_, deadline)| *deadline);
        match (shape_set_registration, shape_set_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_shape_set_registration_envelope_fields(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online ShapeSet registration is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-ShapeSet schema record has a ShapeSet operation admission",
                ));
            }
            (false, None) => {}
        }
        let shape_set_compiled = shape_set_commit
            .map(|(admission, _)| admission.into_compiled(&record))
            .transpose()?;
        let shape_set_activation = matches!(
            record.operation,
            ManagementOperation::ActivateShapeSet { .. }
        );
        let shape_set_activation_deadline = shape_set_activation_commit
            .as_ref()
            .map(|(_, deadline)| *deadline);
        match (shape_set_activation, shape_set_activation_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_shape_set_activation_envelope(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online ShapeSet activation is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-ShapeSet activation record has a ShapeSet activation admission",
                ));
            }
            (false, None) => {}
        }
        let ontology_registration = matches!(
            record.operation,
            ManagementOperation::RegisterOntology { .. }
        );
        let ontology_deadline = ontology_commit.as_ref().map(|(_, deadline)| *deadline);
        match (ontology_registration, ontology_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_ontology_registration_envelope_fields(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online Ontology registration is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-Ontology schema record has an Ontology operation admission",
                ));
            }
            (false, None) => {}
        }
        let ontology_compiled = ontology_commit
            .map(|(admission, _)| admission.into_compiled(&record))
            .transpose()?;
        let ontology_activation = matches!(
            record.operation,
            ManagementOperation::ActivateOntology { .. }
        );
        let ontology_activation_deadline = ontology_activation_commit
            .as_ref()
            .map(|(_, deadline)| *deadline);
        match (ontology_activation, ontology_activation_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_ontology_activation_envelope(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online Ontology activation is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-Ontology activation record has an Ontology activation admission",
                ));
            }
            (false, None) => {}
        }
        let projection_set_registration = matches!(
            record.operation,
            ManagementOperation::RegisterProjectionSet { .. }
        );
        let projection_set_deadline = projection_set_commit
            .as_ref()
            .map(|(_, deadline)| *deadline);
        match (projection_set_registration, projection_set_commit.as_ref()) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_projection_set_registration_envelope_fields(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online ProjectionSet registration is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-ProjectionSet registration record has a ProjectionSet operation admission",
                ));
            }
            (false, None) => {}
        }
        let projection_set_compiled = projection_set_commit
            .map(|(admission, _)| admission.into_compiled(&record))
            .transpose()?;
        let projection_set_activation = matches!(
            record.operation,
            ManagementOperation::ActivateProjectionSet { .. }
        );
        let projection_set_activation_deadline = projection_set_activation_commit
            .as_ref()
            .map(|(_, deadline)| *deadline);
        match (
            projection_set_activation,
            projection_set_activation_commit.as_ref(),
        ) {
            (true, Some((admission, deadline))) => {
                deadline.check().map_err(semantic_error)?;
                admission.validate(&record)?;
                validate_projection_set_activation_envelope(&record)?;
            }
            (true, None) => {
                return Err(corrupt_message(
                    "online ProjectionSet activation is missing its operation admission",
                ));
            }
            (false, Some(_)) => {
                return Err(corrupt_message(
                    "non-ProjectionSet activation record has a ProjectionSet activation admission",
                ));
            }
            (false, None) => {}
        }
        let context_catalog_admission = match &record.operation {
            ManagementOperation::RegisterContext { context } => {
                let state = self.state.read().map_err(lock_error)?;
                Some(state.semantic.prepare_context_catalog_admission(
                    &record.tenant_id,
                    context,
                    record.commit_seq,
                )?)
            }
            _ => None,
        };
        let shape_set_catalog_admission = match shape_set_compiled {
            Some(compiled) => {
                let state = self.state.read().map_err(lock_error)?;
                Some(
                    state
                        .semantic
                        .prepare_shape_set_catalog_admission(&record, compiled)?,
                )
            }
            None => None,
        };
        let shape_set_active_catalog_admission = if shape_set_activation {
            let state = self.state.read().map_err(lock_error)?;
            Some(
                state
                    .semantic
                    .prepare_shape_set_active_catalog_admission(&record)?,
            )
        } else {
            None
        };
        let ontology_catalog_admission = match ontology_compiled {
            Some(compiled) => {
                let state = self.state.read().map_err(lock_error)?;
                Some(
                    state
                        .semantic
                        .prepare_ontology_catalog_admission(&record, compiled)?,
                )
            }
            None => None,
        };
        let ontology_active_catalog_admission = if ontology_activation {
            let state = self.state.read().map_err(lock_error)?;
            Some(
                state
                    .semantic
                    .prepare_ontology_active_catalog_admission(&record)?,
            )
        } else {
            None
        };
        let projection_set_catalog_admission = match projection_set_compiled {
            Some(compiled) => {
                let state = self.state.read().map_err(lock_error)?;
                Some(
                    state
                        .semantic
                        .prepare_projection_set_catalog_admission(&record, compiled)?,
                )
            }
            None => None,
        };
        let projection_set_active_catalog_admission = if projection_set_activation {
            let state = self.state.read().map_err(lock_error)?;
            Some(
                state
                    .semantic
                    .prepare_projection_set_active_catalog_admission(&record)?,
            )
        } else {
            None
        };
        let projection_admission = match &record.operation {
            ManagementOperation::BuildProjectionSet {
                projection_set_id,
                generation,
                rows,
                failure_count,
                ..
            } if *failure_count == 0 && !rows.is_empty() => {
                let state = self.state.read().map_err(lock_error)?;
                state.semantic.prepare_projection_rows_admission(
                    &record.tenant_id,
                    projection_set_id,
                    *generation,
                    rows,
                )?
            }
            _ => None,
        };
        let projection_proof_memory = match (&record.operation, projection_proof_memory_bytes) {
            (ManagementOperation::BuildProjectionSet { .. }, Some(bytes)) => Some(
                self.resource_governor
                    .retained_memory()
                    .reserve(bytes)
                    .map_err(|error| Error::Backpressure {
                        code: "PROJECTION_MEMORY".into(),
                        message: format!(
                            "ProjectionSet apply-proof memory is exhausted: {}",
                            error.message
                        ),
                    })?
                    .into_prepaid_budget(),
            ),
            (ManagementOperation::BuildProjectionSet { .. }, None) => {
                return Err(corrupt_message(
                    "online ProjectionSet build is missing pre-WAL proof memory",
                ));
            }
            (_, Some(_)) => {
                return Err(corrupt_message(
                    "non-build schema record has ProjectionSet proof memory",
                ));
            }
            (_, None) => None,
        };
        let projection_apply_proof = match (
            &record.operation,
            projection_proof_memory.as_ref(),
            projection_deadline,
        ) {
            (ManagementOperation::BuildProjectionSet { .. }, Some(memory), Some(deadline)) => {
                let state = self.state.read().map_err(lock_error)?;
                Some(prepare_projection_build_apply_proof(
                    &state, &record, deadline, memory,
                )?)
            }
            (ManagementOperation::BuildProjectionSet { .. }, _, _) => {
                return Err(corrupt_message(
                    "online ProjectionSet build is missing its pre-WAL proof deadline",
                ));
            }
            (_, None, None) => None,
            _ => {
                return Err(corrupt_message(
                    "non-build schema record has ProjectionSet proof inputs",
                ));
            }
        };
        drop(projection_proof_memory);
        let projection_payload_admission =
            match (&record.operation, projection_apply_proof.as_ref()) {
                (ManagementOperation::BuildProjectionSet { .. }, Some(proof)) => {
                    let admission = reserve_projection_durable_payload(
                        proof,
                        2,
                        self.resource_governor.retained_memory(),
                    )?;
                    admission.validate(proof, 2)?;
                    Some(admission)
                }
                (ManagementOperation::BuildProjectionSet { .. }, None) => {
                    return Err(corrupt_message(
                        "online ProjectionSet build is missing durable payload admission proof",
                    ));
                }
                (_, None) => None,
                (_, Some(_)) => {
                    return Err(corrupt_message(
                        "non-build schema record has ProjectionSet apply proof",
                    ));
                }
            };
        if let Some(deadline) = projection_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        let context_payload_admission = if context_registration {
            let admission = context_registration_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let shape_set_payload_admission = if shape_set_registration {
            let admission = shape_set_registration_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let shape_set_activation_payload_admission = if shape_set_activation {
            let admission = shape_set_activation_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let ontology_payload_admission = if ontology_registration {
            let admission = ontology_registration_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let ontology_activation_payload_admission = if ontology_activation {
            let admission = ontology_activation_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let projection_set_payload_admission = if projection_set_registration {
            let admission = projection_set_registration_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        let projection_set_activation_payload_admission = if projection_set_activation {
            let admission = projection_set_activation_memory::prepare_durable_payload_admission(
                &record,
                self.resource_governor.retained_memory(),
            )?;
            admission.validate(&record)?;
            Some(admission)
        } else {
            None
        };
        if let Some((_, deadline)) = context_commit.as_ref() {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = shape_set_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = shape_set_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = ontology_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = ontology_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = projection_set_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = projection_set_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        {
            let state = self.state.read().map_err(lock_error)?;
            hook_rules::validate_management_outbox_route(&state, &record)?;
        }
        let durable = DurableRecord::Management(Box::new(record.clone()));
        let preparation_deadline = [
            projection_deadline,
            context_commit.as_ref().map(|(_, deadline)| *deadline),
            shape_set_deadline,
            shape_set_activation_deadline,
            ontology_deadline,
            ontology_activation_deadline,
            projection_set_deadline,
            projection_set_activation_deadline,
        ]
        .into_iter()
        .flatten()
        .reduce(Deadline::min);
        let prepared = self.prepare_storage_record_context(&durable, None, preparation_deadline)?;
        if let Some(deadline) = projection_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some((_, deadline)) = context_commit.as_ref() {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = shape_set_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = shape_set_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = ontology_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = ontology_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = projection_set_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        if let Some(deadline) = projection_set_activation_deadline {
            deadline.check().map_err(semantic_error)?;
        }
        self.append_wal_record(&durable)?;
        self.publish_prepared_record(prepared, seq)?;
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record_with_admissions(
            &mut state,
            record,
            ManagementApplyAdmissions {
                context_catalog: context_catalog_admission,
                context_prevalidated: context_registration,
                shape_set_catalog: shape_set_catalog_admission,
                shape_set_prevalidated: shape_set_registration,
                shape_set_active_catalog: shape_set_active_catalog_admission,
                ontology_catalog: ontology_catalog_admission,
                ontology_prevalidated: ontology_registration,
                ontology_active_catalog: ontology_active_catalog_admission,
                projection_set_catalog: projection_set_catalog_admission,
                projection_set_prevalidated: projection_set_registration,
                projection_set_active_catalog: projection_set_active_catalog_admission,
                projection_rows: projection_admission,
                projection_proof: projection_apply_proof,
            },
        )?;
        let response = state
            .knowledge
            .management_idempotency
            .get(&response_key)
            .cloned()
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "durable schema management response is absent after apply".into(),
            })?;
        let index_sync_failed = self.synchronize_indexes_after_commit(&state, seq).is_err();
        drop(state);
        let retention_sync_failed = !self.synchronize_retention_after_commit(&durable, seq);
        drop(context_payload_admission);
        drop(context_commit);
        drop(shape_set_payload_admission);
        drop(shape_set_activation_payload_admission);
        drop(shape_set_activation_commit);
        drop(ontology_payload_admission);
        drop(ontology_activation_payload_admission);
        drop(ontology_activation_commit);
        drop(projection_set_payload_admission);
        drop(projection_set_activation_payload_admission);
        drop(projection_set_activation_commit);
        drop(projection_payload_admission);
        if index_sync_failed || retention_sync_failed {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }
}

pub(super) fn apply_semantic_document(
    state: &mut State,
    tenant: &str,
    document: &SemanticDocumentRecord,
    derived: &[DerivedSemanticRecord],
    rows: &[TypedProjectionRecord],
    seq: u64,
) -> Result<()> {
    validate_owned(tenant, &document.tenant_id, &document.id)?;
    if document.system_from != seq || document.system_to.is_some() || document.deleted {
        return Err(corrupt_message(
            "semantic document version interval is inconsistent",
        ));
    }
    let current = state.semantic.semantic_documents.get(&document.id);
    let actual_next = current
        .map_or(0, |value| value.version)
        .checked_add(1)
        .ok_or_else(|| corrupt_message("semantic document version exhausted"))?;
    if document.version != actual_next
        || current.is_some_and(|value| value.tenant_id != tenant || value.deleted)
    {
        return Err(corrupt_message(
            "semantic document version is duplicate or non-monotonic",
        ));
    }
    let context_key = (tenant.into(), document.context_hash.clone());
    let context_record = state
        .semantic
        .contexts
        .get(&context_key)
        .filter(|record| record.generation == document.context_generation)
        .ok_or_else(|| corrupt_message("semantic document Context proof is missing"))?;
    let context = compile_registered_context(
        &context_record.document,
        SemanticLimits::default(),
        &context_record.processing_profile,
    )
    .map_err(integration_corruption)?;
    let profile = validate_compiled_context_record(context_record, &context)?;
    let processed = cognivium_semantic::process_document_for_profile(
        &document.source_document,
        &context,
        SemanticLimits::default(),
        Deadline::after(Duration::from_secs(30)),
        profile,
    )
    .map_err(integration_corruption)?;
    if processed != document.processed {
        return Err(corrupt_message(
            "semantic document canonical proof does not reproduce",
        ));
    }
    let active_shapes: BTreeMap<_, _> = state
        .semantic
        .active_shape_sets
        .iter()
        .filter(|((owner, _), _)| owner == tenant)
        .map(|((_, id), generation)| (id.clone(), *generation))
        .collect();
    if active_shapes != document.shape_generations {
        return Err(corrupt_message(
            "semantic document ShapeSet proof does not match active generations",
        ));
    }
    validate_semantic_shapes(
        state,
        tenant,
        &processed,
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(as_corruption)?;
    let ontology = match (
        document.ontology_id.as_deref(),
        document.ontology_generation,
        document.ontology_digest.as_deref(),
    ) {
        (None, None, None) => None,
        (Some(id), Some(generation), Some(digest)) => {
            if state
                .semantic
                .active_ontologies
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document Ontology generation was not active",
                ));
            }
            let compiled = state
                .semantic
                .compiled_ontologies
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document Ontology is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document Ontology digest does not match",
                ));
            }
            Some((id, generation, compiled))
        }
        _ => {
            return Err(corrupt_message(
                "semantic document Ontology proof is incomplete",
            ));
        }
    };
    let expected_derived = ontology
        .map(|(id, generation, compiled)| {
            infer_document(
                &processed,
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            )
            .map_err(integration_corruption)
            .map(|statements| {
                statements
                    .into_iter()
                    .map(|statement| DerivedSemanticRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: document.id.clone(),
                        semantic_document_version: document.version,
                        ontology_id: id.into(),
                        ontology_generation: generation,
                        statement,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?
        .unwrap_or_default();
    if semantic_value_digest(&expected_derived)? != semantic_value_digest(derived)? {
        return Err(corrupt_message(
            "semantic document derived proof does not reproduce",
        ));
    }
    match (
        document.projection_set_id.as_deref(),
        document.projection_generation,
        document.projection_digest.as_deref(),
        document.projection_status,
    ) {
        (None, None, None, SemanticProjectionStatus::NotRequested) if rows.is_empty() => {}
        (Some(id), Some(generation), Some(digest), status) => {
            if state
                .semantic
                .active_projection_sets
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document ProjectionSet generation was not active",
                ));
            }
            let compiled = state
                .semantic
                .compiled_projection_sets
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document ProjectionSet is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document ProjectionSet digest does not match",
                ));
            }
            let result = execute_projection(
                &processed,
                ontology.map(|(_, _, compiled)| compiled),
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            );
            match (status, result) {
                (SemanticProjectionStatus::Succeeded, Ok(projected)) => {
                    let expected_rows: Vec<_> = projected
                        .into_iter()
                        .map(|row| TypedProjectionRecord {
                            tenant_id: tenant.into(),
                            semantic_document_id: document.id.clone(),
                            semantic_document_version: document.version,
                            projection_set_id: id.into(),
                            projection_generation: generation,
                            row,
                            system_from: seq,
                            system_to: None,
                        })
                        .collect();
                    if projection_result_digest(&expected_rows)? != projection_result_digest(rows)?
                        || document.projection_error_code.is_some()
                    {
                        return Err(corrupt_message(
                            "semantic document projection proof does not reproduce",
                        ));
                    }
                }
                (SemanticProjectionStatus::Failed, Err(error))
                    if rows.is_empty()
                        && document.projection_error_code.as_deref() == Some(&error.code) => {}
                _ => {
                    return Err(corrupt_message(
                        "semantic document projection status is inconsistent",
                    ));
                }
            }
        }
        _ => {
            return Err(corrupt_message(
                "semantic document ProjectionSet proof is incomplete",
            ));
        }
    }
    let closes_previous = current.is_some();
    state.semantic.pin_context_for_document(&context_key)?;
    if closes_previous {
        state
            .semantic
            .semantic_document_versions
            .iter_mut()
            .rev()
            .find(|value| value.id == document.id && value.system_to.is_none())
            .ok_or_else(|| corrupt_message("semantic document open history is missing"))?
            .system_to = Some(seq);
        for value in
            state.semantic.derived_semantics.iter_mut().filter(|value| {
                value.semantic_document_id == document.id && value.system_to.is_none()
            })
        {
            value.system_to = Some(seq);
        }
        for value in
            state.semantic.projection_rows.iter_mut().filter(|value| {
                value.semantic_document_id == document.id && value.system_to.is_none()
            })
        {
            value.system_to = Some(seq);
        }
    }
    state
        .semantic
        .semantic_document_versions
        .push(document.clone());
    state
        .semantic
        .semantic_documents
        .insert(document.id.clone(), document.clone());
    state
        .semantic
        .derived_semantics
        .extend(derived.iter().cloned());
    Ok(())
}

pub(super) fn semantic_value_digest<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let value = serde_json::to_value(value)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

pub(super) fn derived_result_limits() -> SemanticLimits {
    SemanticLimits {
        max_bytes: 60 * 1024 * 1024,
        max_depth: 64,
        max_nodes: 2_000_000,
        max_terms: 4_096,
        max_values: 1_000_000,
    }
}

pub(super) fn validate_schema_identity(
    tenant: &str,
    idempotency_key: &str,
    schema_id: &str,
    actor: &str,
) -> Result<()> {
    if tenant.trim().is_empty()
        || idempotency_key.trim().is_empty()
        || idempotency_key.len() > 512
        || idempotency_key.starts_with(observation_quarantine::internal_idempotency_prefix())
        || schema_id.trim().is_empty()
        || schema_id.len() > 1_024
        || actor.trim().is_empty()
        || actor.len() > 1_024
    {
        return Err(Error::InvalidInput(
            "tenant, bounded idempotency key, schema ID and actor are required".into(),
        ));
    }
    Ok(())
}

pub(crate) const MAX_SEMANTIC_DEADLINE_MS: u64 = 30_000;

pub(crate) fn validate_semantic_deadline(deadline_ms: u64) -> Result<()> {
    if deadline_ms == 0 || deadline_ms > MAX_SEMANTIC_DEADLINE_MS {
        Err(Error::InvalidInput(
            "deadline_ms must be within 1..30000".into(),
        ))
    } else {
        Ok(())
    }
}

fn semantic_export_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if matches!(
        error.code.as_str(),
        "SEMANTIC_EXPORT_PROOF" | "SEMANTIC_EXPORT_ROUND_TRIP"
    ) {
        Error::Corruption {
            offset: 0,
            reason: format!("{}: {}", error.code, error.message),
        }
    } else if error.code == "NQUADS_UNSUPPORTED" {
        Error::CodedConflict {
            code: error.code,
            message: error.message,
        }
    } else {
        Error::InvalidInput(format!("semantic {}: {}", error.code, error.message))
    }
}

pub(super) fn digest_string(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

pub(super) fn next_schema_generation(
    generations: impl Iterator<Item = u64>,
    schema_kind: &str,
) -> Result<u64> {
    generations
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Conflict(format!("{schema_kind} generation exhausted")))
}

pub(super) fn validate_new_schema_generation<'a>(
    mut keys: impl Iterator<Item = &'a (String, String, u64)>,
    candidate: &(String, String, u64),
    message: &str,
) -> Result<()> {
    if keys.any(|(tenant, schema_id, generation)| {
        tenant == &candidate.0 && schema_id == &candidate.1 && generation >= &candidate.2
    }) {
        Err(corrupt_message(message))
    } else {
        Ok(())
    }
}

pub(super) fn management_replay(
    state: &RwLock<State>,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagementResponse>> {
    Ok(state
        .read()
        .map_err(lock_error)?
        .knowledge
        .management_idempotency
        .get(&(tenant.into(), idempotency_key.into()))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        }))
}

pub(super) fn next_object_version(current: Option<u64>, expected: Option<u64>) -> Result<u64> {
    match (current, expected) {
        (None, None) => Ok(1),
        (Some(actual), Some(expected)) if actual == expected => actual
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("object version exhausted".into())),
        (None, Some(_)) => Err(Error::NotFound),
        _ => Err(Error::Conflict("expected_version mismatch".into())),
    }
}

pub(super) fn active_ontology<'a>(
    state: &'a State,
    tenant: &str,
    ontology_id: Option<&str>,
) -> Result<Option<(&'a OntologyRecord, &'a Digest, &'a CompiledOntology)>> {
    let Some(ontology_id) = ontology_id else {
        return Ok(None);
    };
    let generation = state
        .semantic
        .active_ontologies
        .get(&(tenant.into(), ontology_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), ontology_id.into(), generation);
    let record = state
        .semantic
        .ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology generation record is missing"))?;
    let compiled = state
        .semantic
        .compiled_ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

pub(super) fn active_projection<'a>(
    state: &'a State,
    tenant: &str,
    projection_set_id: Option<&str>,
) -> Result<
    Option<(
        &'a ProjectionSetRecord,
        &'a Digest,
        &'a CompiledProjectionSet,
    )>,
> {
    let Some(projection_set_id) = projection_set_id else {
        return Ok(None);
    };
    let generation = state
        .semantic
        .active_projection_sets
        .get(&(tenant.into(), projection_set_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), projection_set_id.into(), generation);
    let record = state
        .semantic
        .projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet generation record is missing"))?;
    let compiled = state
        .semantic
        .compiled_projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

// Flattening omits reference-only nodes. Explicit document roots remain
// write-validation targets, except when their full definition was already checked.
fn visit_shape_focus(
    document: &ProcessedDocument,
    deadline: Deadline,
    mut validate: impl FnMut(&serde_json::Value) -> Result<()>,
) -> Result<()> {
    for node in &document.flattened {
        validate(node)?;
    }
    if !matches!(
        document.profile.as_str(),
        cognivium_semantic::FLATTENED_PROFILE
            | cognivium_semantic::DIRECTION_PROFILE
            | cognivium_semantic::LANGUAGE_PROFILE
            | cognivium_semantic::DATATYPE_PROFILE
    ) {
        return Ok(());
    }
    let root = document
        .expanded
        .as_object()
        .filter(|obj| obj.len() == 1)
        .and_then(|obj| obj.get("@graph"))
        .unwrap_or(&document.expanded);
    let roots = root
        .as_array()
        .map_or(std::slice::from_ref(root), Vec::as_slice);
    for node in roots {
        deadline.check().map_err(semantic_error)?;
        let Some(object) = node.as_object() else {
            continue;
        };
        if !object.keys().all(|key| {
            key == "@id"
                || (key == "@type" && object[key].as_array().is_some_and(Vec::is_empty))
                || object.contains_key("@value")
        }) {
            continue;
        }
        let defined = object
            .get("@id")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|id| {
                document
                    .flattened
                    .binary_search_by(|node| node["@id"].as_str().unwrap_or_default().cmp(id))
                    .is_ok()
            });
        if !defined {
            validate(node)?;
        }
    }
    Ok(())
}

pub(super) fn validate_semantic_shapes(
    state: &State,
    tenant: &str,
    processed: &ProcessedDocument,
    deadline: Deadline,
) -> Result<BTreeMap<String, u64>> {
    let mut generations = BTreeMap::new();
    for ((owner, shape_set_id), generation) in &state.semantic.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .semantic
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| corrupt_message("active ShapeSet compiled program is missing"))?;
        visit_shape_focus(processed, deadline, |node| {
            let report = cognivium_semantic::validate_semantic_node(
                compiled,
                ShapeTarget::Observation,
                node,
                SemanticLimits::default(),
                deadline,
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
            Ok(())
        })?;
        generations.insert(shape_set_id.clone(), *generation);
    }
    Ok(generations)
}

pub(super) fn validate_semantic_shapes_bounded(
    state: &State,
    tenant: &str,
    processed: &ProcessedDocument,
    deadline: Deadline,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<(BTreeMap<String, u64>, cognivium_common::MemoryReservation)> {
    let generations_owner =
        semantic_write_memory::reserve_shape_generation_memory(state, tenant, memory)?;
    let mut generations = BTreeMap::new();
    for ((owner, shape_set_id), generation) in &state.semantic.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .semantic
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| corrupt_message("active ShapeSet compiled program is missing"))?;
        visit_shape_focus(processed, deadline, |node| {
            let plan = cognivium_semantic::plan_semantic_shape_validation(
                compiled,
                ShapeTarget::Observation,
                node,
                SemanticLimits::default(),
                deadline,
                memory,
            )
            .map_err(semantic_write_error)?;
            let bounded = plan
                .execute(
                    compiled,
                    ShapeTarget::Observation,
                    node,
                    SemanticLimits::default(),
                    deadline,
                    memory,
                )
                .map_err(semantic_write_error)?;
            if let Some(violation) = bounded.violation() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
            Ok(())
        })?;
        generations.insert(shape_set_id.clone(), *generation);
    }
    Ok((generations, generations_owner))
}

pub(super) fn semantic_write_error(error: cognivium_common::StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "CONTEXT_MEMORY" | "SEMANTIC_MEMORY" | "ONTOLOGY_MEMORY" | "PROJECTION_MEMORY"
        | "SHAPE_MEMORY" => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        "CONTEXT_MEMORY_PLAN"
        | "SEMANTIC_MEMORY_PLAN"
        | "ONTOLOGY_MEMORY_PLAN"
        | "PROJECTION_MEMORY_PLAN"
        | "SHAPE_MEMORY_PLAN" => corrupt_message(format!(
            "semantic write memory proof failed ({}): {}",
            error.code, error.message
        )),
        _ => semantic_error(error),
    }
}

pub(super) fn projection_result_digest(rows: &[TypedProjectionRecord]) -> Result<String> {
    let value = serde_json::to_value(rows)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

pub(super) fn validate_resource_shapes(
    state: &State,
    tenant: &str,
    resource_id: &str,
    payload: &ResourcePayload,
    attributes: &BTreeMap<String, serde_json::Value>,
) -> Result<()> {
    if state
        .semantic
        .active_shape_sets
        .keys()
        .all(|(owner, _)| owner != tenant)
    {
        return Ok(());
    }
    let (node, specific_target) = resource_shape_node(resource_id, payload, attributes);
    for ((owner, shape_set_id), generation) in &state.semantic.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .semantic
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "active ShapeSet compiled program is missing".into(),
            })?;
        let targets = if specific_target == ShapeTarget::Resource {
            vec![ShapeTarget::Resource]
        } else {
            vec![ShapeTarget::Resource, specific_target]
        };
        for target in targets {
            let report = validate_node(
                compiled,
                target,
                &node,
                SemanticLimits::default(),
                Deadline::after(Duration::from_millis(100)),
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
        }
    }
    Ok(())
}

pub(super) fn resource_shape_node(
    resource_id: &str,
    payload: &ResourcePayload,
    attributes: &BTreeMap<String, serde_json::Value>,
) -> (serde_json::Value, ShapeTarget) {
    let mut node = serde_json::Map::from_iter([
        ("id".into(), serde_json::Value::String(resource_id.into())),
        (
            "kind".into(),
            serde_json::Value::String(payload.type_name().into()),
        ),
    ]);
    let target = match payload {
        ResourcePayload::Resource { iri, types, scope } => {
            node.insert("iri".into(), iri.clone().into());
            node.insert(
                "types".into(),
                serde_json::Value::Array(types.iter().cloned().map(Into::into).collect()),
            );
            node.insert("scope".into(), scope.clone().into());
            ShapeTarget::Resource
        }
        ResourcePayload::Entity {
            canonical_id,
            entity_type,
            state,
            aliases,
        } => {
            node.insert("canonical_id".into(), canonical_id.clone().into());
            node.insert("entity_type".into(), entity_type.clone().into());
            node.insert("state".into(), state.clone().into());
            node.insert(
                "aliases".into(),
                serde_json::Value::Array(aliases.iter().cloned().map(Into::into).collect()),
            );
            ShapeTarget::Entity
        }
        ResourcePayload::Artifact {
            uri,
            content_digest,
            mime_type,
            license,
            retention_class,
            retention_until,
            legal_hold,
        } => {
            node.insert("uri".into(), uri.clone().into());
            node.insert("content_digest".into(), content_digest.clone().into());
            node.insert("mime_type".into(), mime_type.clone().into());
            node.insert("legal_hold".into(), (*legal_hold).into());
            if let Some(value) = license {
                node.insert("license".into(), value.clone().into());
            }
            if let Some(value) = retention_class {
                node.insert("retention_class".into(), value.clone().into());
            }
            if let Some(value) = retention_until {
                node.insert("retention_until".into(), (*value).into());
            }
            ShapeTarget::Artifact
        }
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            text,
            content_digest,
        } => {
            node.insert("artifact_id".into(), artifact_id.clone().into());
            node.insert("locator".into(), locator.clone().into());
            node.insert("text".into(), text.clone().into());
            if let Some(value) = content_digest {
                node.insert("content_digest".into(), value.clone().into());
            }
            ShapeTarget::Chunk
        }
    };
    for (key, value) in attributes {
        node.entry(key.clone()).or_insert_with(|| value.clone());
    }
    (serde_json::Value::Object(node), target)
}

pub(super) fn validate_context_document(
    context_id: &str,
    document: &serde_json::Value,
) -> Result<()> {
    if context_id.trim().is_empty() || context_id.len() > 1024 {
        return Err(Error::InvalidInput(
            "context_id must contain 1..1024 bytes".into(),
        ));
    }
    if crate::wire_json::encoded_len(document)? > 1024 * 1024 {
        return Err(Error::InvalidInput("context document exceeds 1 MiB".into()));
    }
    let object = document
        .as_object()
        .ok_or_else(|| Error::InvalidInput("context document must be an object".into()))?;
    let context = object
        .get("@context")
        .ok_or_else(|| Error::InvalidInput("context document requires @context".into()))?;
    if context.as_str().is_some()
        || context
            .as_array()
            .is_some_and(|values| values.iter().any(serde_json::Value::is_string))
    {
        return Err(Error::InvalidInput(
            "remote context references are not allowed in a registered document".into(),
        ));
    }
    if let Some(definitions) = context.as_object() {
        for protected in ["tenant_id", "security_labels", "acl", "purpose"] {
            if definitions.contains_key(protected) {
                return Err(Error::InvalidInput(format!(
                    "security-critical term {protected} cannot be redefined"
                )));
            }
        }
    }
    let mut nodes = 0_usize;
    validate_json_limits(document, 0, &mut nodes)
}

#[cfg(test)]
pub(super) fn validate_context_record(context: &ContextRecord) -> Result<()> {
    compile_verified_context_record(context).map(|_| ())
}

pub(super) fn validate_context_record_bounded(
    context: &ContextRecord,
    deadline: Deadline,
    memory: &cognivium_common::SharedMemoryBudget,
) -> Result<()> {
    let limits = SemanticLimits::default();
    let plan = cognivium_semantic::plan_registered_context_compilation(
        &context.document,
        limits,
        deadline,
        &context.processing_profile,
        memory,
    )
    .map_err(semantic_write_error)?;
    let compiled = plan
        .execute(&context.document, limits, deadline, memory)
        .map_err(semantic_write_error)?;
    validate_compiled_context_record(context, compiled.context()).map(|_| ())
}

fn compile_verified_context_record(
    context: &ContextRecord,
) -> Result<cognivium_semantic::ActiveContext> {
    let compiled = compile_registered_context(
        &context.document,
        SemanticLimits::default(),
        &context.processing_profile,
    )
    .map_err(integration_corruption)?;
    validate_compiled_context_record(context, &compiled)?;
    Ok(compiled)
}

pub(super) fn validate_compiled_context_record(
    context: &ContextRecord,
    compiled: &cognivium_semantic::ActiveContext,
) -> Result<ProcessingProfile> {
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != context.content_hash
        || (!context.compiled_digest.is_empty() && actual_digest != context.compiled_digest)
    {
        return Err(corrupt_message(
            "Context compiler proof does not match durable metadata",
        ));
    }
    ProcessingProfile::registered(&context.processing_profile, compiled)
        .map_err(integration_corruption)
}

pub(super) fn validate_json_limits(
    value: &serde_json::Value,
    depth: usize,
    nodes: &mut usize,
) -> Result<()> {
    *nodes = nodes
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("context node count overflow".into()))?;
    if depth > 64 || *nodes > 100_000 {
        return Err(Error::InvalidInput(
            "context exceeds depth or node-count limit".into(),
        ));
    }
    match value {
        serde_json::Value::Object(map) => {
            if map.contains_key("@import") {
                return Err(Error::InvalidInput(
                    "@import is not allowed in registered contexts".into(),
                ));
            }
            for (key, child) in map {
                if key.len() > 4096 {
                    return Err(Error::InvalidInput("context key exceeds 4096 bytes".into()));
                }
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::String(value) if value.len() > 64 * 1024 => {
            return Err(Error::InvalidInput("context string exceeds 64 KiB".into()));
        }
        _ => {}
    }
    Ok(())
}
