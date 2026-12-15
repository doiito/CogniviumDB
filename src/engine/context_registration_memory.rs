use std::mem::size_of;

use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const MAP_ENTRY_UPPER_BYTES: usize = 512;

pub(super) struct ContextOperationInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub context_id: &'a str,
    pub document: &'a serde_json::Value,
    pub actor: &'a str,
    pub content_hash_bytes: usize,
    pub processing_profile_bytes: usize,
    pub event_route: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct ContextOperationAdmission {
    binding_digest: Digest,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct ContextOperationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct ContextDurablePayloadAdmission {
    binding_digest: Digest,
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ContextCatalogPlan {
    pub record_key: (String, String),
    pub active_key: (String, String),
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub record_bytes: usize,
    pub active_bytes: usize,
}

pub(super) fn reserve_operation_wrapper(
    input: ContextOperationInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<ContextOperationWrapperAdmission> {
    let planned_bytes = operation_input_bytes(input)?;
    let owner = reserve(
        memory,
        planned_bytes,
        "CONTEXT_MEMORY",
        "Context record memory",
    )?;
    Ok(ContextOperationWrapperAdmission {
        planned_bytes,
        owner,
    })
}

pub(super) fn finish_operation_admission(
    record: &ManagementRecord,
    wrapper: ContextOperationWrapperAdmission,
) -> Result<ContextOperationAdmission> {
    let expected = management_record_clone_bytes(record)?;
    if !matches!(
        record.operation,
        ManagementOperation::RegisterContext { .. }
    ) || expected != wrapper.planned_bytes
        || wrapper.owner.bytes() != expected
    {
        return Err(corrupt_message(
            "Context operation memory admission does not match its record",
        ));
    }
    Ok(ContextOperationAdmission {
        binding_digest: record_binding(record)?,
        owner: wrapper.owner,
    })
}

impl ContextOperationAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        if !matches!(
            record.operation,
            ManagementOperation::RegisterContext { .. }
        ) || self.binding_digest != record_binding(record)?
            || self.owner.bytes() != management_record_clone_bytes(record)?
        {
            return Err(corrupt_message(
                "Context operation memory admission does not match durable content",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.owner.bytes()
    }
}

pub(super) fn prepare_durable_payload_admission(
    record: &ManagementRecord,
    memory: &SharedMemoryBudget,
) -> Result<ContextDurablePayloadAdmission> {
    if !matches!(
        record.operation,
        ManagementOperation::RegisterContext { .. }
    ) {
        return Err(corrupt_message(
            "Context durable admission requires a Context registration",
        ));
    }
    let encoded_bytes = wal::validate_management_record_size(record)?;
    let clone_bytes = management_record_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(encoded_bytes, 2, "Context durable payload memory overflows")?,
        "Context durable payload memory overflows",
    )?;
    Ok(ContextDurablePayloadAdmission {
        binding_digest: record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner: reserve(
            memory,
            bytes,
            "CONTEXT_PAYLOAD_MEMORY",
            "Context durable payload memory",
        )?,
    })
}

impl ContextDurablePayloadAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let encoded_bytes = wal::validate_management_record_size(record)?;
        let clone_bytes = management_record_clone_bytes(record)?;
        let expected = add(
            clone_bytes,
            mul(encoded_bytes, 2, "Context durable payload memory overflows")?,
            "Context durable payload memory overflows",
        )?;
        if self.binding_digest != record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected
        {
            return Err(corrupt_message(
                "Context durable payload admission does not match its record",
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
    context: &ContextRecord,
    commit_seq: u64,
) -> Result<ContextCatalogPlan> {
    let (record_bytes, active_bytes) = catalog_memory_bytes(tenant, context)?;
    let record_key = (tenant.to_owned(), context.content_hash.clone());
    let active_key = (tenant.to_owned(), context.context_id.clone());
    Ok(ContextCatalogPlan {
        record_key,
        active_key,
        commit_seq,
        binding_digest: context_binding(tenant, context, commit_seq)?,
        record_bytes,
        active_bytes,
    })
}

pub(super) fn catalog_memory_bytes(
    tenant: &str,
    context: &ContextRecord,
) -> Result<(usize, usize)> {
    let record_bytes = add(
        MAP_ENTRY_UPPER_BYTES,
        add(
            owned_string_bytes(tenant.len())?,
            add(
                owned_string_bytes(context.content_hash.len())?,
                context_record_clone_bytes(context)?,
                "Context catalog record memory overflows",
            )?,
            "Context catalog record memory overflows",
        )?,
        "Context catalog record memory overflows",
    )?;
    let active_bytes = add(
        MAP_ENTRY_UPPER_BYTES,
        add(
            owned_string_bytes(tenant.len())?,
            add(
                owned_string_bytes(context.context_id.len())?,
                owned_string_bytes(context.content_hash.len())?,
                "active Context catalog memory overflows",
            )?,
            "active Context catalog memory overflows",
        )?,
        "active Context catalog memory overflows",
    )?;
    let record_owner_entry = add(
        MAP_ENTRY_UPPER_BYTES,
        add(
            owned_string_bytes(tenant.len())?,
            add(
                owned_string_bytes(context.content_hash.len())?,
                owner_slot_bytes::<(MemoryReservation, bool)>()?,
                "Context catalog owner entry overflows",
            )?,
            "Context catalog owner entry overflows",
        )?,
        "Context catalog owner entry overflows",
    )?;
    let active_owner_entry = add(
        MAP_ENTRY_UPPER_BYTES,
        add(
            owned_string_bytes(tenant.len())?,
            add(
                owned_string_bytes(context.context_id.len())?,
                owner_slot_bytes::<MemoryReservation>()?,
                "active Context catalog owner entry overflows",
            )?,
            "active Context catalog owner entry overflows",
        )?,
        "active Context catalog owner entry overflows",
    )?;
    Ok((
        add(
            record_bytes,
            record_owner_entry,
            "Context catalog record memory overflows",
        )?,
        add(
            active_bytes,
            active_owner_entry,
            "active Context catalog memory overflows",
        )?,
    ))
}

pub(super) fn validate_catalog_plan(
    plan: &ContextCatalogPlan,
    tenant: &str,
    context: &ContextRecord,
    commit_seq: u64,
) -> Result<()> {
    let (record_bytes, active_bytes) = catalog_memory_bytes(tenant, context)?;
    if plan.record_key.0 != tenant
        || plan.record_key.1 != context.content_hash
        || plan.active_key.0 != tenant
        || plan.active_key.1 != context.context_id
        || plan.commit_seq != commit_seq
        || plan.binding_digest != context_binding(tenant, context, commit_seq)?
        || plan.record_bytes != record_bytes
        || plan.active_bytes != active_bytes
    {
        return Err(corrupt_message(
            "Context catalog memory admission does not match durable content",
        ));
    }
    Ok(())
}

fn operation_input_bytes(input: ContextOperationInput<'_>) -> Result<usize> {
    let context = context_record_bytes_from_input(&input)?;
    let audit_id_bytes = resource_id_bytes(input.tenant, "audit")?;
    let outbox_id_bytes = resource_id_bytes(input.tenant, "outbox")?;
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "Context record wrapper overflows",
    )?)?;
    for len in [
        input.tenant.len(),
        input.idempotency_key.len(),
        audit_id_bytes,
        input.tenant.len(),
        "context.register".len(),
        input.actor.len(),
        input.context_id.len(),
        input.content_hash_bytes,
        "committed".len(),
        outbox_id_bytes,
        input.tenant.len(),
        "context.registered".len(),
        input.content_hash_bytes,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "Context record strings overflow",
        )?;
    }
    if let Some(route) = input.event_route {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "Context Event route memory overflows",
        )?;
    }
    bytes = add(bytes, context, "Context record wrapper overflows")?;
    add(
        bytes,
        allocation_bytes(mul(
            2,
            size_of::<String>(),
            "Context audit object IDs overflow",
        )?)?,
        "Context record wrapper overflows",
    )
}

fn management_record_clone_bytes(record: &ManagementRecord) -> Result<usize> {
    let ManagementOperation::RegisterContext { context } = &record.operation else {
        return Err(corrupt_message(
            "Context memory plan requires a Context registration",
        ));
    };
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "Context record clone overflows",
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
            "Context record strings overflow",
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
            "Context Event route memory overflows",
        )?;
    }
    bytes = record.audit.object_ids.iter().try_fold(
        add(
            bytes,
            allocation_bytes(mul(
                record.audit.object_ids.len(),
                size_of::<String>(),
                "Context audit object IDs overflow",
            )?)?,
            "Context record clone overflows",
        )?,
        |total, value| {
            add(
                total,
                owned_string_bytes(value.len())?,
                "Context audit object IDs overflow",
            )
        },
    )?;
    add(
        bytes,
        context_record_clone_bytes(context)?,
        "Context record clone overflows",
    )
}

fn context_record_bytes_from_input(input: &ContextOperationInput<'_>) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ContextRecord>(),
        2,
        "Context record clone overflows",
    )?)?;
    for len in [
        input.context_id.len(),
        input.tenant.len(),
        input.content_hash_bytes,
        input.content_hash_bytes,
        input.processing_profile_bytes,
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "Context record strings overflow",
        )?;
    }
    add(
        bytes,
        cognivium_semantic::json_value_cloned_retained_bytes(input.document)
            .map_err(semantic_error)?,
        "Context record document memory overflows",
    )
}

pub(super) fn context_record_clone_bytes(context: &ContextRecord) -> Result<usize> {
    let input = ContextOperationInput {
        tenant: &context.tenant_id,
        idempotency_key: "",
        context_id: &context.context_id,
        document: &context.document,
        actor: "",
        content_hash_bytes: context.content_hash.len(),
        processing_profile_bytes: context.processing_profile.len(),
        event_route: None,
    };
    context_record_bytes_from_input(&input)
}

fn resource_id_bytes(tenant: &str, kind: &str) -> Result<usize> {
    add(
        add(tenant.len(), kind.len(), "Context resource ID overflows")?,
        41,
        "Context resource ID overflows",
    )
}

fn record_binding(record: &ManagementRecord) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn context_binding(tenant: &str, context: &ContextRecord, commit_seq: u64) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, &(tenant, context, commit_seq))?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn owner_slot_bytes<T>() -> Result<usize> {
    allocation_bytes(mul(
        size_of::<T>(),
        2,
        "Context catalog owner slot overflows",
    )?)
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "Context string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "Context allocation memory overflows",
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

    fn record() -> ManagementRecord {
        let tenant = "tenant-a";
        let context_id = "urn:cognivium:context:memory:v1";
        let content_hash = format!("blake3:{}", "a".repeat(64));
        let context = ContextRecord {
            context_id: context_id.into(),
            tenant_id: tenant.into(),
            content_hash: content_hash.clone(),
            document: serde_json::json!({
                "@context": {"name": "https://schema.example/name"}
            }),
            compiled_digest: content_hash.clone(),
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation: 7,
            registered_at: 11,
            active: true,
        };
        ManagementRecord {
            format_version: 1,
            commit_seq: 7,
            committed_at: 11,
            tenant_id: tenant.into(),
            idempotency_key: "context-memory".into(),
            operation: ManagementOperation::RegisterContext { context },
            audit: AuditEvent {
                id: resource_id(tenant, "audit"),
                tenant_id: tenant.into(),
                action: "context.register".into(),
                subject: "schema-admin".into(),
                object_ids: vec![context_id.into(), content_hash.clone()],
                outcome: "committed".into(),
                timestamp: 11,
                commit_seq: 7,
                hook: None,
            },
            outbox: OutboxEvent {
                id: resource_id(tenant, "outbox"),
                tenant_id: tenant.into(),
                event_type: "context.registered".into(),
                aggregate_id: content_hash,
                commit_seq: 7,
                created_at: 11,
                hook: None,
            },
        }
    }

    #[test]
    fn operation_and_plaintext_payload_admissions_are_exact_and_bound() {
        let record = record();
        let ManagementOperation::RegisterContext { context } = &record.operation else {
            unreachable!()
        };
        let input = || ContextOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            context_id: &context.context_id,
            document: &context.document,
            actor: &record.audit.subject,
            content_hash_bytes: context.content_hash.len(),
            processing_profile_bytes: context.processing_profile.len(),
            event_route: record
                .outbox
                .hook
                .as_ref()
                .and_then(|hook| hook.route.as_deref()),
        };
        let operation_bytes = management_record_clone_bytes(&record).unwrap();
        assert_eq!(operation_input_bytes(input()).unwrap(), operation_bytes);
        let short = SharedMemoryBudget::new(operation_bytes - 1);
        assert!(matches!(
            reserve_operation_wrapper(input(), &short),
            Err(Error::Backpressure { ref code, .. }) if code == "CONTEXT_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(operation_bytes);
        let wrapper = reserve_operation_wrapper(input(), &exact).unwrap();
        let admission = finish_operation_admission(&record, wrapper).unwrap();
        assert_eq!(admission.bytes(), operation_bytes);
        let mut changed = record.clone();
        changed.audit.subject = "other-admin".into();
        assert!(matches!(
            admission.validate(&changed),
            Err(Error::Corruption { .. })
        ));
        drop(admission);
        assert_eq!(exact.usage().used, 0);

        let encoded_bytes = wal::validate_management_record_size(&record).unwrap();
        let payload_bytes = operation_bytes + encoded_bytes * 2;
        let short = SharedMemoryBudget::new(payload_bytes - 1);
        assert!(matches!(
            prepare_durable_payload_admission(&record, &short),
            Err(Error::Backpressure { ref code, .. }) if code == "CONTEXT_PAYLOAD_MEMORY"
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
    }

    #[test]
    fn routed_event_string_is_included_in_exact_operation_admission() {
        let mut record = record();
        record.format_version = 6;
        record.outbox.hook = Some(OutboxHookRoute {
            stamp: cognivium_hook_ir::RuleStamp {
                generation: 3,
                digest: [7; 32],
            },
            route: Some("context-catalog-index".into()),
        });
        let ManagementOperation::RegisterContext { context } = &record.operation else {
            unreachable!()
        };
        let input = || ContextOperationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            context_id: &context.context_id,
            document: &context.document,
            actor: &record.audit.subject,
            content_hash_bytes: context.content_hash.len(),
            processing_profile_bytes: context.processing_profile.len(),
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
            Err(Error::Backpressure { ref code, .. }) if code == "CONTEXT_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(expected);
        let wrapper = reserve_operation_wrapper(input(), &exact).unwrap();
        let admission = finish_operation_admission(&record, wrapper).unwrap();
        admission.validate(&record).unwrap();
        assert_eq!(admission.bytes(), expected);
        drop(admission);
        assert_eq!(exact.usage().used, 0);
    }
}
