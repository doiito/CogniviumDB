use std::mem::size_of;

use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;

pub(super) struct ShapeSetOperationInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub shape_set_id: &'a str,
    pub document: &'a serde_json::Value,
    pub actor: &'a str,
    pub content_hash_bytes: usize,
    pub processing_profile_bytes: usize,
    pub event_route: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct ShapeSetOperationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct ShapeSetOperationAdmission {
    binding_digest: Digest,
    wrapper_owner: MemoryReservation,
    compiled: cognivium_semantic::BoundedCompiledShapeSet,
}

#[derive(Debug)]
pub(in crate::engine) struct ShapeSetCompiledAdmission {
    binding_digest: Digest,
    compiled: CompiledShapeSet,
    compiled_owner: MemoryReservation,
    operation_owner: Option<MemoryReservation>,
}

#[derive(Debug)]
pub(super) struct ShapeSetDurablePayloadAdmission {
    binding_digest: Digest,
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ShapeSetCatalogPlan {
    pub key: (String, String, u64),
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub bytes: usize,
}

pub(super) fn reserve_operation_wrapper(
    input: ShapeSetOperationInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<ShapeSetOperationWrapperAdmission> {
    let planned_bytes = operation_input_bytes(input)?;
    let owner = reserve(
        memory,
        planned_bytes,
        "SHAPE_MEMORY",
        "ShapeSet record memory",
    )?;
    Ok(ShapeSetOperationWrapperAdmission {
        planned_bytes,
        owner,
    })
}

pub(super) fn finish_operation_admission(
    record: &ManagementRecord,
    wrapper: ShapeSetOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledShapeSet,
) -> Result<ShapeSetOperationAdmission> {
    let expected = management_record_clone_bytes(record)?;
    validate_compiled_record(record, compiled.compiled())?;
    if expected != wrapper.planned_bytes || wrapper.owner.bytes() != expected {
        return Err(corrupt_message(
            "ShapeSet operation memory admission does not match its record",
        ));
    }
    Ok(ShapeSetOperationAdmission {
        binding_digest: record_binding(record)?,
        wrapper_owner: wrapper.owner,
        compiled,
    })
}

impl ShapeSetOperationAdmission {
    /// Split the original online wrapper after validation while data and
    /// ownership are still together. Catalog admission rechecks the compiled
    /// binding; the real record charge stays outside it until final response.
    pub(super) fn into_compiled_and_record_owner(
        self,
    ) -> (ShapeSetCompiledAdmission, MemoryReservation) {
        let (compiled, compiled_owner) = self.compiled.into_parts();
        (
            ShapeSetCompiledAdmission {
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
                != cognivium_semantic::compiled_shape_set_retained_bytes(self.compiled.compiled())
                    .map_err(semantic_error)?
        {
            return Err(corrupt_message(
                "ShapeSet operation memory admission does not match durable content",
            ));
        }
        validate_compiled_record(record, self.compiled.compiled())
    }

    pub(super) fn into_compiled(
        self,
        record: &ManagementRecord,
    ) -> Result<ShapeSetCompiledAdmission> {
        self.validate(record)?;
        let (compiled, compiled_owner) = self.compiled.into_parts();
        Ok(ShapeSetCompiledAdmission {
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
) -> Result<ShapeSetCompiledAdmission> {
    let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet compiled admission requires a registration record",
        ));
    };
    let limits = SemanticLimits::default();
    let profile = cognivium_semantic::ShapeProfile::parse(&shape_set.processing_profile)
        .map_err(integration_corruption)?;
    let plan = cognivium_semantic::plan_shape_compilation_for_profile(
        &shape_set.document,
        limits,
        deadline,
        memory,
        profile,
    )
    .map_err(semantic::semantic_write_error)?;
    let bounded = plan
        .execute(&shape_set.document, limits, deadline, memory)
        .map_err(semantic::semantic_write_error)?;
    validate_compiled_record(record, bounded.compiled())?;
    let (compiled, compiled_owner) = bounded.into_parts();
    Ok(ShapeSetCompiledAdmission {
        binding_digest: record_binding(record)?,
        compiled,
        compiled_owner,
        operation_owner: None,
    })
}

impl ShapeSetCompiledAdmission {
    pub(in crate::engine) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let expected_operation_bytes = management_record_clone_bytes(record)?;
        if self.binding_digest != record_binding(record)?
            || self.compiled_owner.bytes()
                != cognivium_semantic::compiled_shape_set_retained_bytes(&self.compiled)
                    .map_err(semantic_error)?
            || self
                .operation_owner
                .as_ref()
                .is_some_and(|owner| owner.bytes() != expected_operation_bytes)
        {
            return Err(corrupt_message(
                "ShapeSet compiled admission does not match durable content",
            ));
        }
        validate_compiled_record(record, &self.compiled)
    }

    pub(in crate::engine) const fn compiled(&self) -> &CompiledShapeSet {
        &self.compiled
    }

    pub(in crate::engine) fn into_compiled(self) -> CompiledShapeSet {
        self.compiled
    }
}

pub(super) fn prepare_durable_payload_admission(
    record: &ManagementRecord,
    memory: &SharedMemoryBudget,
) -> Result<ShapeSetDurablePayloadAdmission> {
    if !matches!(
        record.operation,
        ManagementOperation::RegisterShapeSet { .. }
    ) {
        return Err(corrupt_message(
            "ShapeSet durable admission requires a registration record",
        ));
    }
    let encoded_bytes = wal::validate_management_record_size(record)?;
    let clone_bytes = management_record_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(
            encoded_bytes,
            2,
            "ShapeSet durable payload memory overflows",
        )?,
        "ShapeSet durable payload memory overflows",
    )?;
    Ok(ShapeSetDurablePayloadAdmission {
        binding_digest: record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner: reserve(
            memory,
            bytes,
            "SHAPE_PAYLOAD_MEMORY",
            "ShapeSet durable payload memory",
        )?,
    })
}

impl ShapeSetDurablePayloadAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let encoded_bytes = wal::validate_management_record_size(record)?;
        let clone_bytes = management_record_clone_bytes(record)?;
        let expected = add(
            clone_bytes,
            mul(
                encoded_bytes,
                2,
                "ShapeSet durable payload memory overflows",
            )?,
            "ShapeSet durable payload memory overflows",
        )?;
        if self.binding_digest != record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected
        {
            return Err(corrupt_message(
                "ShapeSet durable payload admission does not match its record",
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
    shape_set: &ShapeSetRecord,
    compiled: &CompiledShapeSet,
    commit_seq: u64,
) -> Result<ShapeSetCatalogPlan> {
    Ok(ShapeSetCatalogPlan {
        key: (
            tenant.to_owned(),
            shape_set.shape_set_id.clone(),
            shape_set.generation,
        ),
        commit_seq,
        binding_digest: catalog_binding(tenant, shape_set, compiled, commit_seq)?,
        bytes: catalog_memory_bytes(tenant, shape_set, compiled)?,
    })
}

pub(super) fn catalog_memory_bytes(
    tenant: &str,
    shape_set: &ShapeSetRecord,
    compiled: &CompiledShapeSet,
) -> Result<usize> {
    let key_bytes = || -> Result<usize> {
        add(
            owned_string_bytes(tenant.len())?,
            owned_string_bytes(shape_set.shape_set_id.len())?,
            "ShapeSet catalog key memory overflows",
        )
    };
    let record_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            shape_set_record_clone_bytes(shape_set)?,
            "ShapeSet record catalog memory overflows",
        )?,
        "ShapeSet record catalog memory overflows",
    )?;
    let compiled_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            cognivium_semantic::compiled_shape_set_retained_bytes(compiled)
                .map_err(semantic_error)?,
            "ShapeSet compiled catalog memory overflows",
        )?,
        "ShapeSet compiled catalog memory overflows",
    )?;
    let owner_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            allocation_bytes(mul(
                size_of::<MemoryReservation>(),
                2,
                "ShapeSet owner slot memory overflows",
            )?)?,
            "ShapeSet owner catalog memory overflows",
        )?,
        "ShapeSet owner catalog memory overflows",
    )?;
    add(
        record_entry,
        add(
            compiled_entry,
            owner_entry,
            "ShapeSet catalog memory overflows",
        )?,
        "ShapeSet catalog memory overflows",
    )
}

pub(super) fn validate_catalog_plan(
    plan: &ShapeSetCatalogPlan,
    tenant: &str,
    shape_set: &ShapeSetRecord,
    compiled: &CompiledShapeSet,
    commit_seq: u64,
) -> Result<()> {
    if plan.key.0 != tenant
        || plan.key.1 != shape_set.shape_set_id
        || plan.key.2 != shape_set.generation
        || plan.commit_seq != commit_seq
        || plan.binding_digest != catalog_binding(tenant, shape_set, compiled, commit_seq)?
        || plan.bytes != catalog_memory_bytes(tenant, shape_set, compiled)?
    {
        return Err(corrupt_message(
            "ShapeSet catalog admission does not match durable content",
        ));
    }
    Ok(())
}

fn validate_compiled_record(record: &ManagementRecord, compiled: &CompiledShapeSet) -> Result<()> {
    let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet compiler proof requires a registration record",
        ));
    };
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != shape_set.content_hash
        || actual_digest != shape_set.compiled_digest
        || compiled.profile != shape_set.processing_profile
    {
        return Err(corrupt_message(
            "ShapeSet compiler proof does not match durable metadata",
        ));
    }
    Ok(())
}

fn operation_input_bytes(input: ShapeSetOperationInput<'_>) -> Result<usize> {
    let shape_set = shape_set_record_bytes_from_input(&input)?;
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ShapeSet record wrapper overflows",
    )?)?;
    for len in [
        input.tenant.len(),
        input.idempotency_key.len(),
        resource_id_bytes(input.tenant, "audit")?,
        input.tenant.len(),
        "shape_set.register".len(),
        input.actor.len(),
        input.shape_set_id.len(),
        "committed".len(),
        resource_id_bytes(input.tenant, "outbox")?,
        input.tenant.len(),
        "shape_set.registered".len(),
        input.shape_set_id.len(),
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "ShapeSet record strings overflow",
        )?;
    }
    if let Some(route) = input.event_route {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "ShapeSet Event route memory overflows",
        )?;
    }
    bytes = add(bytes, shape_set, "ShapeSet record wrapper overflows")?;
    add(
        bytes,
        allocation_bytes(mul(
            size_of::<String>(),
            2,
            "ShapeSet audit object IDs overflow",
        )?)?,
        "ShapeSet record wrapper overflows",
    )
}

fn management_record_clone_bytes(record: &ManagementRecord) -> Result<usize> {
    let ManagementOperation::RegisterShapeSet { shape_set } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet memory plan requires a registration record",
        ));
    };
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ShapeSet record clone overflows",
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
            "ShapeSet record strings overflow",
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
            "ShapeSet Event route memory overflows",
        )?;
    }
    let object_id_slots = mul(
        record.audit.object_ids.len(),
        mul(size_of::<String>(), 2, "ShapeSet audit object IDs overflow")?,
        "ShapeSet audit object IDs overflow",
    )?;
    bytes = record.audit.object_ids.iter().try_fold(
        add(
            bytes,
            allocation_bytes(object_id_slots)?,
            "ShapeSet record clone overflows",
        )?,
        |total, value| {
            add(
                total,
                owned_string_bytes(value.len())?,
                "ShapeSet audit object IDs overflow",
            )
        },
    )?;
    add(
        bytes,
        shape_set_record_clone_bytes(shape_set)?,
        "ShapeSet record clone overflows",
    )
}

fn shape_set_record_bytes_from_input(input: &ShapeSetOperationInput<'_>) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ShapeSetRecord>(),
        2,
        "ShapeSet record clone overflows",
    )?)?;
    for len in [
        input.shape_set_id.len(),
        input.tenant.len(),
        input.content_hash_bytes,
        input.content_hash_bytes,
        input.processing_profile_bytes,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "ShapeSet record strings overflow",
        )?;
    }
    add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(input.document)
            .map_err(semantic_error)?,
        "ShapeSet record document memory overflows",
    )
}

pub(super) fn shape_set_record_clone_bytes(shape_set: &ShapeSetRecord) -> Result<usize> {
    shape_set_record_bytes_from_input(&ShapeSetOperationInput {
        tenant: &shape_set.tenant_id,
        idempotency_key: "",
        shape_set_id: &shape_set.shape_set_id,
        document: &shape_set.document,
        actor: "",
        content_hash_bytes: shape_set.content_hash.len(),
        processing_profile_bytes: shape_set.processing_profile.len(),
        event_route: None,
    })
}

fn resource_id_bytes(tenant: &str, kind: &str) -> Result<usize> {
    add(
        add(tenant.len(), kind.len(), "ShapeSet resource ID overflows")?,
        41,
        "ShapeSet resource ID overflows",
    )
}

fn record_binding(record: &ManagementRecord) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn catalog_binding(
    tenant: &str,
    shape_set: &ShapeSetRecord,
    compiled: &CompiledShapeSet,
    commit_seq: u64,
) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(tenant, shape_set, compiled, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "ShapeSet string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "ShapeSet allocation memory overflows",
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

    fn request() -> ShapeSetRegistrationRequest {
        ShapeSetRegistrationRequest {
            shape_set_id: "service-contract".into(),
            document: serde_json::json!({"shapes": [{
                "shape_id": "service",
                "target": "entity",
                "properties": [{
                    "path": "state",
                    "min_count": 1,
                    "datatype": "string"
                }]
            }]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        }
    }

    fn bounded_compiled(
        request: &ShapeSetRegistrationRequest,
        memory: &SharedMemoryBudget,
    ) -> cognivium_semantic::BoundedCompiledShapeSet {
        let limits = SemanticLimits::default();
        let deadline = Deadline::after(Duration::from_secs(1));
        cognivium_semantic::plan_shape_compilation(&request.document, limits, deadline, memory)
            .unwrap()
            .execute(&request.document, limits, deadline, memory)
            .unwrap()
    }

    fn record(
        request: &ShapeSetRegistrationRequest,
        compiled: &CompiledShapeSet,
    ) -> ManagementRecord {
        let tenant = "tenant-a";
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let shape_set = ShapeSetRecord {
            shape_set_id: request.shape_set_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile.clone(),
            generation: 2,
            registered_at: 11,
            active: false,
        };
        ManagementRecord {
            format_version: 1,
            commit_seq: 7,
            committed_at: 11,
            tenant_id: tenant.into(),
            idempotency_key: "shape-memory".into(),
            operation: ManagementOperation::RegisterShapeSet { shape_set },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.into(),
                action: "shape_set.register".into(),
                subject: request.actor.clone(),
                object_ids: vec![request.shape_set_id.clone()],
                outcome: "committed".into(),
                timestamp: 11,
                commit_seq: 7,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.into(),
                event_type: "shape_set.registered".into(),
                aggregate_id: request.shape_set_id.clone(),
                commit_seq: 7,
                created_at: 11,
                hook: None,
            },
        }
    }

    #[test]
    fn recovery_compilation_keeps_core1_and_rejects_unknown_or_tampered_profiles() {
        let request = request();
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        for profile in [
            cognivium_semantic::ShapeProfile::Legacy,
            cognivium_semantic::ShapeProfile::ExpandedValues,
            cognivium_semantic::ShapeProfile::StrictFields,
            cognivium_semantic::ShapeProfile::RdfProperties,
            cognivium_semantic::ShapeProfile::RdfTerms,
        ] {
            let compiled = cognivium_semantic::compile_shapes_for_profile(
                &request.document,
                SemanticLimits::default(),
                profile,
            )
            .unwrap();
            let record = record(&request, &compiled);
            let admission =
                recovery_compiled_admission(&record, Deadline::unbounded(), &memory).unwrap();
            assert_eq!(admission.compiled().profile, profile.as_str());
            drop(admission);
            assert_eq!(memory.usage().used, 0);
            let mut unknown = record.clone();
            let ManagementOperation::RegisterShapeSet { shape_set } = &mut unknown.operation else {
                unreachable!()
            };
            shape_set.processing_profile = "cognivium-shape-core-999".into();
            assert!(matches!(
                recovery_compiled_admission(&unknown, Deadline::unbounded(), &memory),
                Err(Error::Corruption { .. })
            ));
            let mut tampered = record;
            let ManagementOperation::RegisterShapeSet { shape_set } = &mut tampered.operation
            else {
                unreachable!()
            };
            shape_set.compiled_digest = "blake3:invalid".into();
            assert!(matches!(
                recovery_compiled_admission(&tampered, Deadline::unbounded(), &memory),
                Err(Error::Corruption { .. })
            ));
            assert_eq!(memory.usage().used, 0);
        }
    }

    #[test]
    fn operation_and_plaintext_payload_admissions_are_exact_and_bound() {
        let request = request();
        let compilation_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let compiled = bounded_compiled(&request, &compilation_memory);
        let record = record(&request, compiled.compiled());
        let input = || ShapeSetOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            shape_set_id: &request.shape_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterShapeSet { shape_set } => shape_set.content_hash.len(),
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
            Err(Error::Backpressure { ref code, .. }) if code == "SHAPE_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let wrapper_memory = SharedMemoryBudget::new(operation_bytes);
        let wrapper = reserve_operation_wrapper(input(), &wrapper_memory).unwrap();
        let admission = finish_operation_admission(&record, wrapper, compiled).unwrap();
        assert_eq!(
            admission.memory_bytes(),
            operation_bytes
                + cognivium_semantic::compiled_shape_set_retained_bytes(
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
            Err(Error::Backpressure { ref code, .. }) if code == "SHAPE_PAYLOAD_MEMORY"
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
        record.format_version = 7;
        record.outbox.hook = Some(OutboxHookRoute {
            stamp: cognivium_hook_ir::RuleStamp {
                generation: 3,
                digest: [8; 32],
            },
            route: Some("shape-set-catalog-index".into()),
        });
        let input = || ShapeSetOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            shape_set_id: &request.shape_set_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterShapeSet { shape_set } => shape_set.content_hash.len(),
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
            Err(Error::Backpressure { ref code, .. }) if code == "SHAPE_MEMORY"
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
