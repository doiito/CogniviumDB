use std::mem::size_of;

use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;

pub(super) struct OntologyOperationInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub ontology_id: &'a str,
    pub document: &'a serde_json::Value,
    pub actor: &'a str,
    pub content_hash_bytes: usize,
    pub processing_profile_bytes: usize,
    pub event_route: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct OntologyOperationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct OntologyOperationAdmission {
    binding_digest: Digest,
    wrapper_owner: MemoryReservation,
    compiled: cognivium_semantic::BoundedCompiledOntology,
}

#[derive(Debug)]
pub(in crate::engine) struct OntologyCompiledAdmission {
    binding_digest: Digest,
    compiled: CompiledOntology,
    compiled_owner: MemoryReservation,
    operation_owner: Option<MemoryReservation>,
}

#[derive(Debug)]
pub(super) struct OntologyDurablePayloadAdmission {
    binding_digest: Digest,
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct OntologyCatalogPlan {
    pub key: (String, String, u64),
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub bytes: usize,
}

pub(super) fn reserve_operation_wrapper(
    input: OntologyOperationInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<OntologyOperationWrapperAdmission> {
    let planned_bytes = operation_input_bytes(input)?;
    let owner = reserve(
        memory,
        planned_bytes,
        "ONTOLOGY_MEMORY",
        "Ontology record memory",
    )?;
    Ok(OntologyOperationWrapperAdmission {
        planned_bytes,
        owner,
    })
}

pub(super) fn finish_operation_admission(
    record: &ManagementRecord,
    wrapper: OntologyOperationWrapperAdmission,
    compiled: cognivium_semantic::BoundedCompiledOntology,
) -> Result<OntologyOperationAdmission> {
    let expected = management_record_clone_bytes(record)?;
    validate_compiled_record(record, compiled.compiled())?;
    if expected != wrapper.planned_bytes || wrapper.owner.bytes() != expected {
        return Err(corrupt_message(
            "Ontology operation memory admission does not match its record",
        ));
    }
    Ok(OntologyOperationAdmission {
        binding_digest: record_binding(record)?,
        wrapper_owner: wrapper.owner,
        compiled,
    })
}

impl OntologyOperationAdmission {
    /// Split the original online wrapper after validation while data and
    /// ownership are still together. Catalog admission rechecks the compiled
    /// binding; the real record charge stays outside it until final response.
    pub(super) fn into_compiled_and_record_owner(
        self,
    ) -> (OntologyCompiledAdmission, MemoryReservation) {
        let (compiled, compiled_owner) = self.compiled.into_parts();
        (
            OntologyCompiledAdmission {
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
                != cognivium_semantic::compiled_ontology_retained_bytes(self.compiled.compiled())
                    .map_err(semantic_error)?
        {
            return Err(corrupt_message(
                "Ontology operation memory admission does not match durable content",
            ));
        }
        validate_compiled_record(record, self.compiled.compiled())
    }

    pub(super) fn into_compiled(
        self,
        record: &ManagementRecord,
    ) -> Result<OntologyCompiledAdmission> {
        self.validate(record)?;
        let (compiled, compiled_owner) = self.compiled.into_parts();
        Ok(OntologyCompiledAdmission {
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
) -> Result<OntologyCompiledAdmission> {
    let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
        return Err(corrupt_message(
            "Ontology compiled admission requires a registration record",
        ));
    };
    let limits = SemanticLimits::default();
    let plan =
        cognivium_semantic::plan_ontology_compilation(&ontology.document, limits, deadline, memory)
            .map_err(semantic::semantic_write_error)?;
    let bounded = plan
        .execute(&ontology.document, limits, deadline, memory)
        .map_err(semantic::semantic_write_error)?;
    validate_compiled_record(record, bounded.compiled())?;
    let (compiled, compiled_owner) = bounded.into_parts();
    Ok(OntologyCompiledAdmission {
        binding_digest: record_binding(record)?,
        compiled,
        compiled_owner,
        operation_owner: None,
    })
}

impl OntologyCompiledAdmission {
    pub(in crate::engine) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let expected_operation_bytes = management_record_clone_bytes(record)?;
        if self.binding_digest != record_binding(record)?
            || self.compiled_owner.bytes()
                != cognivium_semantic::compiled_ontology_retained_bytes(&self.compiled)
                    .map_err(semantic_error)?
            || self
                .operation_owner
                .as_ref()
                .is_some_and(|owner| owner.bytes() != expected_operation_bytes)
        {
            return Err(corrupt_message(
                "Ontology compiled admission does not match durable content",
            ));
        }
        validate_compiled_record(record, &self.compiled)
    }

    pub(in crate::engine) const fn compiled(&self) -> &CompiledOntology {
        &self.compiled
    }

    pub(in crate::engine) fn into_compiled(self) -> CompiledOntology {
        self.compiled
    }
}

pub(super) fn prepare_durable_payload_admission(
    record: &ManagementRecord,
    memory: &SharedMemoryBudget,
) -> Result<OntologyDurablePayloadAdmission> {
    if !matches!(
        record.operation,
        ManagementOperation::RegisterOntology { .. }
    ) {
        return Err(corrupt_message(
            "Ontology durable admission requires a registration record",
        ));
    }
    let encoded_bytes = wal::validate_management_record_size(record)?;
    let clone_bytes = management_record_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(
            encoded_bytes,
            2,
            "Ontology durable payload memory overflows",
        )?,
        "Ontology durable payload memory overflows",
    )?;
    Ok(OntologyDurablePayloadAdmission {
        binding_digest: record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner: reserve(
            memory,
            bytes,
            "ONTOLOGY_PAYLOAD_MEMORY",
            "Ontology durable payload memory",
        )?,
    })
}

impl OntologyDurablePayloadAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let encoded_bytes = wal::validate_management_record_size(record)?;
        let clone_bytes = management_record_clone_bytes(record)?;
        let expected = add(
            clone_bytes,
            mul(
                encoded_bytes,
                2,
                "Ontology durable payload memory overflows",
            )?,
            "Ontology durable payload memory overflows",
        )?;
        if self.binding_digest != record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected
        {
            return Err(corrupt_message(
                "Ontology durable payload admission does not match its record",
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
    ontology: &OntologyRecord,
    compiled: &CompiledOntology,
    commit_seq: u64,
) -> Result<OntologyCatalogPlan> {
    Ok(OntologyCatalogPlan {
        key: (
            tenant.to_owned(),
            ontology.ontology_id.clone(),
            ontology.generation,
        ),
        commit_seq,
        binding_digest: catalog_binding(tenant, ontology, compiled, commit_seq)?,
        bytes: catalog_memory_bytes(tenant, ontology, compiled)?,
    })
}

pub(super) fn catalog_memory_bytes(
    tenant: &str,
    ontology: &OntologyRecord,
    compiled: &CompiledOntology,
) -> Result<usize> {
    let key_bytes = || -> Result<usize> {
        add(
            owned_string_bytes(tenant.len())?,
            owned_string_bytes(ontology.ontology_id.len())?,
            "Ontology catalog key memory overflows",
        )
    };
    let record_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            ontology_record_clone_bytes(ontology)?,
            "Ontology record catalog memory overflows",
        )?,
        "Ontology record catalog memory overflows",
    )?;
    let compiled_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            cognivium_semantic::compiled_ontology_retained_bytes(compiled)
                .map_err(semantic_error)?,
            "Ontology compiled catalog memory overflows",
        )?,
        "Ontology compiled catalog memory overflows",
    )?;
    let owner_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            allocation_bytes(mul(
                size_of::<MemoryReservation>(),
                2,
                "Ontology owner slot memory overflows",
            )?)?,
            "Ontology owner catalog memory overflows",
        )?,
        "Ontology owner catalog memory overflows",
    )?;
    add(
        record_entry,
        add(
            compiled_entry,
            owner_entry,
            "Ontology catalog memory overflows",
        )?,
        "Ontology catalog memory overflows",
    )
}

pub(super) fn validate_catalog_plan(
    plan: &OntologyCatalogPlan,
    tenant: &str,
    ontology: &OntologyRecord,
    compiled: &CompiledOntology,
    commit_seq: u64,
) -> Result<()> {
    if plan.key.0 != tenant
        || plan.key.1 != ontology.ontology_id
        || plan.key.2 != ontology.generation
        || plan.commit_seq != commit_seq
        || plan.binding_digest != catalog_binding(tenant, ontology, compiled, commit_seq)?
        || plan.bytes != catalog_memory_bytes(tenant, ontology, compiled)?
    {
        return Err(corrupt_message(
            "Ontology catalog admission does not match durable content",
        ));
    }
    Ok(())
}

pub(super) fn validate_compiled_record(
    record: &ManagementRecord,
    compiled: &CompiledOntology,
) -> Result<()> {
    let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
        return Err(corrupt_message(
            "Ontology compiler proof requires a registration record",
        ));
    };
    let actual_digest = semantic::digest_string(&compiled.digest);
    if actual_digest != ontology.content_hash
        || actual_digest != ontology.compiled_digest
        || compiled.profile != ontology.processing_profile
    {
        return Err(corrupt_message(
            "Ontology compiler proof does not match durable metadata",
        ));
    }
    Ok(())
}

fn operation_input_bytes(input: OntologyOperationInput<'_>) -> Result<usize> {
    let ontology = ontology_record_bytes_from_input(&input)?;
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "Ontology record wrapper overflows",
    )?)?;
    for len in [
        input.tenant.len(),
        input.idempotency_key.len(),
        resource_id_bytes(input.tenant, "audit")?,
        input.tenant.len(),
        "ontology.register".len(),
        input.actor.len(),
        input.ontology_id.len(),
        "committed".len(),
        resource_id_bytes(input.tenant, "outbox")?,
        input.tenant.len(),
        "ontology.registered".len(),
        input.ontology_id.len(),
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "Ontology record strings overflow",
        )?;
    }
    if let Some(route) = input.event_route {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "Ontology Event route memory overflows",
        )?;
    }
    bytes = add(bytes, ontology, "Ontology record wrapper overflows")?;
    add(
        bytes,
        allocation_bytes(mul(
            size_of::<String>(),
            2,
            "Ontology audit object IDs overflow",
        )?)?,
        "Ontology record wrapper overflows",
    )
}

fn management_record_clone_bytes(record: &ManagementRecord) -> Result<usize> {
    let ManagementOperation::RegisterOntology { ontology } = &record.operation else {
        return Err(corrupt_message(
            "Ontology memory plan requires a registration record",
        ));
    };
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "Ontology record clone overflows",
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
            "Ontology record strings overflow",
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
            "Ontology Event route memory overflows",
        )?;
    }
    let object_id_slots = mul(
        record.audit.object_ids.len(),
        mul(size_of::<String>(), 2, "Ontology audit object IDs overflow")?,
        "Ontology audit object IDs overflow",
    )?;
    bytes = record.audit.object_ids.iter().try_fold(
        add(
            bytes,
            allocation_bytes(object_id_slots)?,
            "Ontology record clone overflows",
        )?,
        |total, value| {
            add(
                total,
                owned_string_bytes(value.len())?,
                "Ontology audit object IDs overflow",
            )
        },
    )?;
    add(
        bytes,
        ontology_record_clone_bytes(ontology)?,
        "Ontology record clone overflows",
    )
}

fn ontology_record_bytes_from_input(input: &OntologyOperationInput<'_>) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<OntologyRecord>(),
        2,
        "Ontology record clone overflows",
    )?)?;
    for len in [
        input.ontology_id.len(),
        input.tenant.len(),
        input.content_hash_bytes,
        input.content_hash_bytes,
        input.processing_profile_bytes,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "Ontology record strings overflow",
        )?;
    }
    add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(input.document)
            .map_err(semantic_error)?,
        "Ontology record document memory overflows",
    )
}

pub(super) fn ontology_record_clone_bytes(ontology: &OntologyRecord) -> Result<usize> {
    ontology_record_bytes_from_input(&OntologyOperationInput {
        tenant: &ontology.tenant_id,
        idempotency_key: "",
        ontology_id: &ontology.ontology_id,
        document: &ontology.document,
        actor: "",
        content_hash_bytes: ontology.content_hash.len(),
        processing_profile_bytes: ontology.processing_profile.len(),
        event_route: None,
    })
}

fn resource_id_bytes(tenant: &str, kind: &str) -> Result<usize> {
    add(
        add(tenant.len(), kind.len(), "Ontology resource ID overflows")?,
        41,
        "Ontology resource ID overflows",
    )
}

fn record_binding(record: &ManagementRecord) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn catalog_binding(
    tenant: &str,
    ontology: &OntologyRecord,
    compiled: &CompiledOntology,
    commit_seq: u64,
) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(tenant, ontology, compiled, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "Ontology string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "Ontology allocation memory overflows",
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

    fn request() -> OntologyRegistrationRequest {
        OntologyRegistrationRequest {
            ontology_id: "people".into(),
            document: serde_json::json!({"axioms": [
                {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
                {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
            ]}),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        }
    }

    fn record(
        request: &OntologyRegistrationRequest,
        compiled: &CompiledOntology,
    ) -> ManagementRecord {
        let tenant = "tenant-a";
        let content_hash = semantic::digest_string(&compiled.digest);
        let ontology = OntologyRecord {
            ontology_id: request.ontology_id.clone(),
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
            idempotency_key: "ontology-memory".into(),
            operation: ManagementOperation::RegisterOntology { ontology },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.into(),
                action: "ontology.register".into(),
                subject: request.actor.clone(),
                object_ids: vec![request.ontology_id.clone()],
                outcome: "committed".into(),
                timestamp: 11,
                commit_seq: 7,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.into(),
                event_type: "ontology.registered".into(),
                aggregate_id: request.ontology_id.clone(),
                commit_seq: 7,
                created_at: 11,
                hook: None,
            },
        }
    }

    #[test]
    fn operation_and_plaintext_payload_admissions_are_exact_and_bound() {
        let request = request();
        let deadline = Deadline::after(Duration::from_secs(2));
        let compilation_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let limits = SemanticLimits::default();
        let compiled = cognivium_semantic::plan_ontology_compilation(
            &request.document,
            limits,
            deadline,
            &compilation_memory,
        )
        .unwrap()
        .execute(&request.document, limits, deadline, &compilation_memory)
        .unwrap();
        let record = record(&request, compiled.compiled());
        let input = || OntologyOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            ontology_id: &request.ontology_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterOntology { ontology } => ontology.content_hash.len(),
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
            Err(Error::Backpressure { ref code, .. }) if code == "ONTOLOGY_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let wrapper_memory = SharedMemoryBudget::new(operation_bytes);
        let wrapper = reserve_operation_wrapper(input(), &wrapper_memory).unwrap();
        let admission = finish_operation_admission(&record, wrapper, compiled).unwrap();
        assert_eq!(
            admission.memory_bytes(),
            operation_bytes
                + cognivium_semantic::compiled_ontology_retained_bytes(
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
            Err(Error::Backpressure { ref code, .. }) if code == "ONTOLOGY_PAYLOAD_MEMORY"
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
        let deadline = Deadline::after(Duration::from_secs(2));
        let compilation_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let limits = SemanticLimits::default();
        let compiled = cognivium_semantic::plan_ontology_compilation(
            &request.document,
            limits,
            deadline,
            &compilation_memory,
        )
        .unwrap()
        .execute(&request.document, limits, deadline, &compilation_memory)
        .unwrap();
        let mut record = record(&request, compiled.compiled());
        record.format_version = 8;
        record.outbox.hook = Some(OutboxHookRoute {
            stamp: cognivium_hook_ir::RuleStamp {
                generation: 5,
                digest: [7; 32],
            },
            route: Some("ontology-catalog-index".into()),
        });
        let input = || OntologyOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            ontology_id: &request.ontology_id,
            document: &request.document,
            actor: &request.actor,
            content_hash_bytes: match &record.operation {
                ManagementOperation::RegisterOntology { ontology } => ontology.content_hash.len(),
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
            Err(Error::Backpressure { ref code, .. }) if code == "ONTOLOGY_MEMORY"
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
