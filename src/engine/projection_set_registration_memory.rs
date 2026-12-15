use std::mem::size_of;

use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;
pub(super) const PROJECTION_RESULT_DIGEST_BYTES: usize = 71;

pub(super) struct ProjectionSetOperationInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub projection_set_id: &'a str,
    pub document: &'a serde_json::Value,
    pub actor: &'a str,
    pub content_hash_bytes: usize,
    pub processing_profile_bytes: usize,
    pub event_route: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct ProjectionSetOperationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct ProjectionSetOperationAdmission {
    binding_digest: Digest,
    wrapper_owner: MemoryReservation,
    compiled: cognivium_semantic::BoundedCompiledProjectionSet,
}

#[derive(Debug)]
pub(in crate::engine) struct ProjectionSetCompiledAdmission {
    binding_digest: Digest,
    compiled: CompiledProjectionSet,
    compiled_owner: MemoryReservation,
    operation_owner: Option<MemoryReservation>,
}

#[derive(Debug)]
pub(super) struct ProjectionSetDurablePayloadAdmission {
    binding_digest: Digest,
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ProjectionSetCatalogPlan {
    pub key: (String, String, u64),
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub bytes: usize,
}

pub(super) fn reserve_operation_wrapper(
    input: ProjectionSetOperationInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionSetOperationWrapperAdmission> {
    let planned_bytes = operation_input_bytes(input)?;
    let owner = reserve(
        memory,
        planned_bytes,
        "PROJECTION_MEMORY",
        "ProjectionSet record memory",
    )?;
    Ok(ProjectionSetOperationWrapperAdmission {
        planned_bytes,
        owner,
    })
}

pub(super) fn finish_operation_admission(
    record: &ManagementRecord,
    wrapper: ProjectionSetOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledProjectionSet,
) -> Result<ProjectionSetOperationAdmission> {
    let expected = management_record_clone_bytes(record)?;
    validate_compiled_record(record, compiled.compiled())?;
    if expected != wrapper.planned_bytes || wrapper.owner.bytes() != expected {
        return Err(corrupt_message(
            "ProjectionSet operation memory admission does not match its record",
        ));
    }
    Ok(ProjectionSetOperationAdmission {
        binding_digest: record_binding(record)?,
        wrapper_owner: wrapper.owner,
        compiled,
    })
}

impl ProjectionSetOperationAdmission {
    /// Split the original online wrapper after validation while data and
    /// ownership are still together. Catalog admission rechecks the compiled
    /// binding; the real record charge stays outside it until final response.
    pub(super) fn into_compiled_and_record_owner(
        self,
    ) -> (ProjectionSetCompiledAdmission, MemoryReservation) {
        let (compiled, compiled_owner) = self.compiled.into_parts();
        (
            ProjectionSetCompiledAdmission {
                binding_digest: self.binding_digest,
                compiled,
                compiled_owner,
                operation_owner: None,
            },
            self.wrapper_owner,
        )
    }

    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        if self.binding_digest != record_binding(record)?
            || self.wrapper_owner.bytes() != management_record_clone_bytes(record)?
            || self.compiled.memory_bytes()
                != cognivium_semantic::compiled_projection_set_retained_bytes(
                    self.compiled.compiled(),
                )
                .map_err(semantic_error)?
        {
            return Err(corrupt_message(
                "ProjectionSet operation memory admission does not match durable content",
            ));
        }
        validate_compiled_record(record, self.compiled.compiled())
    }

    pub(super) fn into_compiled(
        self,
        record: &ManagementRecord,
    ) -> Result<ProjectionSetCompiledAdmission> {
        self.validate(record)?;
        let (compiled, compiled_owner) = self.compiled.into_parts();
        Ok(ProjectionSetCompiledAdmission {
            binding_digest: self.binding_digest,
            compiled,
            compiled_owner,
            operation_owner: Some(self.wrapper_owner),
        })
    }

    #[cfg(test)]
    pub(super) fn memory_bytes(&self) -> usize {
        self.wrapper_owner.bytes() + self.compiled.memory_bytes()
    }
}

pub(super) fn recovery_compiled_admission(
    record: &ManagementRecord,
    deadline: Deadline,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionSetCompiledAdmission> {
    let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation else {
        return Err(corrupt_message(
            "ProjectionSet compiled admission requires a registration record",
        ));
    };
    let limits = SemanticLimits::default();
    let plan = cognivium_semantic::plan_projection_compilation(
        &projection_set.document,
        limits,
        deadline,
        memory,
    )
    .map_err(semantic::semantic_write_error)?;
    let bounded = plan
        .execute(&projection_set.document, limits, deadline, memory)
        .map_err(semantic::semantic_write_error)?;
    validate_compiled_record(record, bounded.compiled())?;
    let (compiled, compiled_owner) = bounded.into_parts();
    Ok(ProjectionSetCompiledAdmission {
        binding_digest: record_binding(record)?,
        compiled,
        compiled_owner,
        operation_owner: None,
    })
}

impl ProjectionSetCompiledAdmission {
    pub(in crate::engine) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let expected_operation_bytes = management_record_clone_bytes(record)?;
        if self.binding_digest != record_binding(record)?
            || self.compiled_owner.bytes()
                != cognivium_semantic::compiled_projection_set_retained_bytes(&self.compiled)
                    .map_err(semantic_error)?
            || self
                .operation_owner
                .as_ref()
                .is_some_and(|owner| owner.bytes() != expected_operation_bytes)
        {
            return Err(corrupt_message(
                "ProjectionSet compiled admission does not match durable content",
            ));
        }
        validate_compiled_record(record, &self.compiled)
    }

    pub(in crate::engine) const fn compiled(&self) -> &CompiledProjectionSet {
        &self.compiled
    }

    pub(in crate::engine) fn into_compiled(self) -> CompiledProjectionSet {
        self.compiled
    }
}

pub(super) fn prepare_durable_payload_admission(
    record: &ManagementRecord,
    memory: &SharedMemoryBudget,
) -> Result<ProjectionSetDurablePayloadAdmission> {
    if !matches!(
        record.operation,
        ManagementOperation::RegisterProjectionSet { .. }
    ) {
        return Err(corrupt_message(
            "ProjectionSet durable admission requires a registration record",
        ));
    }
    let encoded_bytes = wal::validate_management_record_size(record)?;
    let clone_bytes = management_record_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(
            encoded_bytes,
            2,
            "ProjectionSet durable payload memory overflows",
        )?,
        "ProjectionSet durable payload memory overflows",
    )?;
    Ok(ProjectionSetDurablePayloadAdmission {
        binding_digest: record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner: reserve(
            memory,
            bytes,
            "PROJECTION_PAYLOAD_MEMORY",
            "ProjectionSet durable payload memory",
        )?,
    })
}

impl ProjectionSetDurablePayloadAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let encoded_bytes = wal::validate_management_record_size(record)?;
        let clone_bytes = management_record_clone_bytes(record)?;
        let expected = add(
            clone_bytes,
            mul(
                encoded_bytes,
                2,
                "ProjectionSet durable payload memory overflows",
            )?,
            "ProjectionSet durable payload memory overflows",
        )?;
        if self.binding_digest != record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected
        {
            return Err(corrupt_message(
                "ProjectionSet durable payload admission does not match its record",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.owner.bytes()
    }
}

pub(super) fn catalog_plan(
    tenant: &str,
    projection_set: &ProjectionSetRecord,
    compiled: &CompiledProjectionSet,
    commit_seq: u64,
) -> Result<ProjectionSetCatalogPlan> {
    Ok(ProjectionSetCatalogPlan {
        key: (
            tenant.to_owned(),
            projection_set.projection_set_id.clone(),
            projection_set.generation,
        ),
        commit_seq,
        binding_digest: catalog_binding(tenant, projection_set, compiled, commit_seq)?,
        bytes: catalog_memory_bytes(tenant, projection_set, compiled)?,
    })
}

pub(super) fn catalog_memory_bytes(
    tenant: &str,
    projection_set: &ProjectionSetRecord,
    compiled: &CompiledProjectionSet,
) -> Result<usize> {
    let key_bytes = || -> Result<usize> {
        add(
            owned_string_bytes(tenant.len())?,
            owned_string_bytes(projection_set.projection_set_id.len())?,
            "ProjectionSet catalog key memory overflows",
        )
    };
    let record_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            projection_set_catalog_record_bytes(projection_set)?,
            "ProjectionSet record catalog memory overflows",
        )?,
        "ProjectionSet record catalog memory overflows",
    )?;
    let compiled_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            cognivium_semantic::compiled_projection_set_retained_bytes(compiled)
                .map_err(semantic_error)?,
            "ProjectionSet compiled catalog memory overflows",
        )?,
        "ProjectionSet compiled catalog memory overflows",
    )?;
    let owner_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            allocation_bytes(mul(
                size_of::<MemoryReservation>(),
                2,
                "ProjectionSet owner slot memory overflows",
            )?)?,
            "ProjectionSet owner catalog memory overflows",
        )?,
        "ProjectionSet owner catalog memory overflows",
    )?;
    add(
        record_entry,
        add(
            compiled_entry,
            owner_entry,
            "ProjectionSet catalog memory overflows",
        )?,
        "ProjectionSet catalog memory overflows",
    )
}

pub(super) fn validate_catalog_plan(
    plan: &ProjectionSetCatalogPlan,
    tenant: &str,
    projection_set: &ProjectionSetRecord,
    compiled: &CompiledProjectionSet,
    commit_seq: u64,
) -> Result<()> {
    if plan.key.0 != tenant
        || plan.key.1 != projection_set.projection_set_id
        || plan.key.2 != projection_set.generation
        || plan.commit_seq != commit_seq
        || plan.binding_digest != catalog_binding(tenant, projection_set, compiled, commit_seq)?
        || plan.bytes != catalog_memory_bytes(tenant, projection_set, compiled)?
    {
        return Err(corrupt_message(
            "ProjectionSet catalog admission does not match durable content",
        ));
    }
    Ok(())
}

fn validate_compiled_record(
    record: &ManagementRecord,
    compiled: &CompiledProjectionSet,
) -> Result<()> {
    let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation else {
        return Err(corrupt_message(
            "ProjectionSet compiler proof requires a registration record",
        ));
    };
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != projection_set.content_hash
        || actual_digest != projection_set.compiled_digest
        || compiled.profile != projection_set.processing_profile
    {
        return Err(corrupt_message(
            "ProjectionSet compiler proof does not match durable metadata",
        ));
    }
    Ok(())
}

fn operation_input_bytes(input: ProjectionSetOperationInput<'_>) -> Result<usize> {
    let projection_set = projection_set_record_bytes_from_input(&input)?;
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ProjectionSet record wrapper overflows",
    )?)?;
    for len in [
        input.tenant.len(),
        input.idempotency_key.len(),
        resource_id_bytes(input.tenant, "audit")?,
        input.tenant.len(),
        "projection_set.register".len(),
        input.actor.len(),
        input.projection_set_id.len(),
        "committed".len(),
        resource_id_bytes(input.tenant, "outbox")?,
        input.tenant.len(),
        "projection_set.registered".len(),
        input.projection_set_id.len(),
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "ProjectionSet record strings overflow",
        )?;
    }
    if let Some(route) = input.event_route {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "ProjectionSet Event route memory overflows",
        )?;
    }
    bytes = add(
        bytes,
        projection_set,
        "ProjectionSet record wrapper overflows",
    )?;
    add(
        bytes,
        allocation_bytes(mul(
            size_of::<String>(),
            2,
            "ProjectionSet audit object IDs overflow",
        )?)?,
        "ProjectionSet record wrapper overflows",
    )
}

fn management_record_clone_bytes(record: &ManagementRecord) -> Result<usize> {
    let ManagementOperation::RegisterProjectionSet { projection_set } = &record.operation else {
        return Err(corrupt_message(
            "ProjectionSet memory plan requires a registration record",
        ));
    };
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ProjectionSet record clone overflows",
    )?)?;
    for value in [
        &record.tenant_id,
        &record.idempotency_key,
        &record.audit.id,
        &record.audit.tenant_id,
        &record.audit.action,
        &record.audit.subject,
        &record.audit.outcome,
        &record.outbox.id,
        &record.outbox.tenant_id,
        &record.outbox.event_type,
        &record.outbox.aggregate_id,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(value.len())?,
            "ProjectionSet record strings overflow",
        )?;
    }
    if let Some(route) = record
        .outbox
        .hook
        .as_ref()
        .and_then(|hook| hook.route.as_deref())
    {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "ProjectionSet Event route memory overflows",
        )?;
    }
    let object_id_slots = mul(
        record.audit.object_ids.len(),
        mul(
            size_of::<String>(),
            2,
            "ProjectionSet audit object IDs overflow",
        )?,
        "ProjectionSet audit object IDs overflow",
    )?;
    bytes = record.audit.object_ids.iter().try_fold(
        add(
            bytes,
            allocation_bytes(object_id_slots)?,
            "ProjectionSet record clone overflows",
        )?,
        |total, value| {
            add(
                total,
                owned_string_bytes(value.len())?,
                "ProjectionSet audit object IDs overflow",
            )
        },
    )?;
    add(
        bytes,
        projection_set_record_clone_bytes(projection_set)?,
        "ProjectionSet record clone overflows",
    )
}

fn projection_set_record_bytes_from_input(
    input: &ProjectionSetOperationInput<'_>,
) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ProjectionSetRecord>(),
        2,
        "ProjectionSet record clone overflows",
    )?)?;
    for len in [
        input.projection_set_id.len(),
        input.tenant.len(),
        input.content_hash_bytes,
        input.content_hash_bytes,
        input.processing_profile_bytes,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "ProjectionSet record strings overflow",
        )?;
    }
    add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(input.document)
            .map_err(semantic_error)?,
        "ProjectionSet record document memory overflows",
    )
}

pub(super) fn projection_set_record_clone_bytes(
    projection_set: &ProjectionSetRecord,
) -> Result<usize> {
    let bytes = projection_set_record_bytes_from_input(&ProjectionSetOperationInput {
        tenant: &projection_set.tenant_id,
        idempotency_key: "",
        projection_set_id: &projection_set.projection_set_id,
        document: &projection_set.document,
        actor: "",
        content_hash_bytes: projection_set.content_hash.len(),
        processing_profile_bytes: projection_set.processing_profile.len(),
        event_route: None,
    })?;
    projection_set
        .result_digest
        .as_ref()
        .map_or(Ok(bytes), |digest| {
            add(
                bytes,
                owned_string_bytes(digest.len())?,
                "ProjectionSet result digest memory overflows",
            )
        })
}

fn projection_set_catalog_record_bytes(projection_set: &ProjectionSetRecord) -> Result<usize> {
    if projection_set
        .result_digest
        .as_ref()
        .is_some_and(|digest| digest.len() != PROJECTION_RESULT_DIGEST_BYTES)
    {
        return Err(corrupt_message(
            "ProjectionSet result digest has an invalid retained length",
        ));
    }
    let bytes = projection_set_record_bytes_from_input(&ProjectionSetOperationInput {
        tenant: &projection_set.tenant_id,
        idempotency_key: "",
        projection_set_id: &projection_set.projection_set_id,
        document: &projection_set.document,
        actor: "",
        content_hash_bytes: projection_set.content_hash.len(),
        processing_profile_bytes: projection_set.processing_profile.len(),
        event_route: None,
    })?;
    add(
        bytes,
        owned_string_bytes(PROJECTION_RESULT_DIGEST_BYTES)?,
        "ProjectionSet result digest memory overflows",
    )
}

fn resource_id_bytes(tenant: &str, kind: &str) -> Result<usize> {
    add(
        add(
            tenant.len(),
            kind.len(),
            "ProjectionSet resource ID overflows",
        )?,
        41,
        "ProjectionSet resource ID overflows",
    )
}

fn record_binding(record: &ManagementRecord) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn catalog_binding(
    tenant: &str,
    projection_set: &ProjectionSetRecord,
    compiled: &CompiledProjectionSet,
    commit_seq: u64,
) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(tenant, projection_set, compiled, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "ProjectionSet string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "ProjectionSet allocation memory overflows",
        )
    }
}

fn reserve(
    memory: &SharedMemoryBudget,
    bytes: usize,
    code: &str,
    domain: &str,
) -> Result<MemoryReservation> {
    memory.reserve(bytes).map_err(|error| Error::Backpressure {
        code: code.into(),
        message: format!("{domain} is exhausted: {}", error.message),
    })
}

fn add(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

fn mul(left: usize, right: usize, message: &str) -> Result<usize> {
    left.checked_mul(right)
        .ok_or_else(|| Error::InvalidInput(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request() -> ProjectionSetRegistrationRequest {
        ProjectionSetRegistrationRequest {
            projection_set_id: "service-contract".into(),
            document: serde_json::json!({"rules": [{
                "rule_id": "service",
                "target_kind": "entity",
                "fields": [{
                    "source": "urn:field:state",
                    "target": "state",
                    "datatype": "string",
                    "cardinality": "one"
                }]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        }
    }

    fn bounded_compiled(
        request: &ProjectionSetRegistrationRequest,
        memory: &SharedMemoryBudget,
    ) -> cognivium_semantic::BoundedCompiledProjectionSet {
        let limits = SemanticLimits::default();
        let deadline = Deadline::after(Duration::from_secs(1));
        cognivium_semantic::plan_projection_compilation(&request.document, limits, deadline, memory)
            .unwrap()
            .execute(&request.document, limits, deadline, memory)
            .unwrap()
    }

    fn record(
        request: &ProjectionSetRegistrationRequest,
        compiled: &CompiledProjectionSet,
    ) -> ManagementRecord {
        let tenant = "tenant-a";
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let projection_set = ProjectionSetRecord {
            projection_set_id: request.projection_set_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile.clone(),
            generation: 2,
            registered_at: 11,
            status: ProjectionGenerationStatus::Registered,
            build_snapshot: None,
            row_count: 0,
            failure_count: 0,
            result_digest: None,
        };
        ManagementRecord {
            format_version: 1,
            commit_seq: 7,
            committed_at: 11,
            tenant_id: tenant.into(),
            idempotency_key: "projection-memory".into(),
            operation: ManagementOperation::RegisterProjectionSet { projection_set },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.into(),
                action: "projection_set.register".into(),
                subject: request.actor.clone(),
                object_ids: vec![request.projection_set_id.clone()],
                outcome: "committed".into(),
                timestamp: 11,
                commit_seq: 7,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.into(),
                event_type: "projection_set.registered".into(),
                aggregate_id: request.projection_set_id.clone(),
                commit_seq: 7,
                created_at: 11,
                hook: None,
            },
        }
    }

    #[test]
    fn operation_and_plaintext_payload_admissions_are_exact_and_bound() {
        let request = request();
        let compilation_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let compiled = bounded_compiled(&request, &compilation_memory);
        let record = record(&request, compiled.compiled());
        let input = || ProjectionSetOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            projection_set_id: &request.projection_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterProjectionSet { projection_set } => {
                    projection_set.content_hash.len()
                }
                _ => unreachable!(),
            },
            processing_profile_bytes: compiled.compiled().profile.len(),
            event_route: record
                .outbox
                .hook
                .as_ref()
                .and_then(|hook| hook.route.as_deref()),
        };
        let operation_bytes = operation_input_bytes(input()).unwrap();
        assert_eq!(
            operation_bytes,
            management_record_clone_bytes(&record).unwrap()
        );
        let short = SharedMemoryBudget::new(operation_bytes - 1);
        assert!(matches!(
            reserve_operation_wrapper(input(), &short),
            Err(Error::Backpressure { ref code, .. }) if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let wrapper_memory = SharedMemoryBudget::new(operation_bytes);
        let wrapper = reserve_operation_wrapper(input(), &wrapper_memory).unwrap();
        let admission = finish_operation_admission(&record, wrapper, compiled).unwrap();
        assert_eq!(
            admission.memory_bytes(),
            operation_bytes
                + cognivium_semantic::compiled_projection_set_retained_bytes(
                    admission.compiled.compiled()
                )
                .unwrap()
        );
        let mut changed = record.clone();
        changed.audit.subject = "other-admin".into();
        assert!(matches!(
            admission.validate(&changed),
            Err(Error::Corruption { .. })
        ));

        let encoded_bytes = wal::validate_management_record_size(&record).unwrap();
        let payload_bytes = operation_bytes + encoded_bytes * 2;
        let short = SharedMemoryBudget::new(payload_bytes - 1);
        assert!(matches!(
            prepare_durable_payload_admission(&record, &short),
            Err(Error::Backpressure { ref code, .. }) if code == "PROJECTION_PAYLOAD_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);
        let exact = SharedMemoryBudget::new(payload_bytes);
        let payload = prepare_durable_payload_admission(&record, &exact).unwrap();
        assert_eq!(payload.bytes(), payload_bytes);
        assert!(matches!(
            payload.validate(&changed),
            Err(Error::Corruption { .. })
        ));
        drop(payload);
        assert_eq!(exact.usage().used, 0);
        drop(admission);
        assert_eq!(wrapper_memory.usage().used, 0);
        assert_eq!(compilation_memory.usage().used, 0);
    }

    #[test]
    fn routed_event_string_is_included_in_exact_registration_admission() {
        let request = request();
        let compilation_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let compiled = bounded_compiled(&request, &compilation_memory);
        let mut record = record(&request, compiled.compiled());
        record.format_version = 9;
        record.outbox.hook = Some(OutboxHookRoute {
            stamp: cognivium_hook_ir::RuleStamp {
                generation: 7,
                digest: [7; 32],
            },
            route: Some("projection-catalog-index".into()),
        });
        let input = || ProjectionSetOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            projection_set_id: &request.projection_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterProjectionSet { projection_set } => {
                    projection_set.content_hash.len()
                }
                _ => unreachable!(),
            },
            processing_profile_bytes: compiled.compiled().profile.len(),
            event_route: record
                .outbox
                .hook
                .as_ref()
                .and_then(|hook| hook.route.as_deref()),
        };
        let expected = management_record_clone_bytes(&record).unwrap();
        assert_eq!(operation_input_bytes(input()).unwrap(), expected);

        let short = SharedMemoryBudget::new(expected - 1);
        assert!(matches!(
            reserve_operation_wrapper(input(), &short),
            Err(Error::Backpressure { ref code, .. }) if code == "PROJECTION_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(expected);
        let wrapper = reserve_operation_wrapper(input(), &exact).unwrap();
        let admission = finish_operation_admission(&record, wrapper, compiled).unwrap();
        admission.validate(&record).unwrap();
        drop(admission);
        assert_eq!(exact.usage().used, 0);
        assert_eq!(compilation_memory.usage().used, 0);
    }
}
