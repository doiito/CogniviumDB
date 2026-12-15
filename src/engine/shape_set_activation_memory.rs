use std::mem::size_of;

use cognivium_common::{Digest, MemoryReservation, SharedMemoryBudget, stream_io::DigestWriter};

use super::*;

const ALLOCATION_OVERHEAD_BYTES: usize = 64;
const TREE_ENTRY_UPPER_BYTES: usize = 512;

pub(super) struct ShapeSetActivationInput<'a> {
    pub tenant: &'a str,
    pub idempotency_key: &'a str,
    pub shape_set_id: &'a str,
    pub actor: &'a str,
    pub event_route: Option<&'a str>,
}

#[derive(Debug)]
pub(super) struct ShapeSetActivationWrapperAdmission {
    planned_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(in crate::engine) struct ShapeSetActivationAdmission {
    binding_digest: Digest,
    owner: MemoryReservation,
}

#[derive(Debug)]
pub(super) struct ShapeSetActivationPayloadAdmission {
    binding_digest: Digest,
    encoded_bytes: usize,
    clone_bytes: usize,
    owner: MemoryReservation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ShapeSetActiveCatalogPlan {
    pub key: (String, String),
    pub commit_seq: u64,
    pub binding_digest: Digest,
    pub bytes: usize,
}

pub(super) fn reserve_operation_wrapper(
    input: ShapeSetActivationInput<'_>,
    memory: &SharedMemoryBudget,
) -> Result<ShapeSetActivationWrapperAdmission> {
    let planned_bytes = operation_input_bytes(input)?;
    Ok(ShapeSetActivationWrapperAdmission {
        planned_bytes,
        owner: reserve(
            memory,
            planned_bytes,
            "SHAPE_ACTIVATION_MEMORY",
            "ShapeSet activation record memory",
        )?,
    })
}

pub(super) fn finish_operation_admission(
    record: &ManagementRecord,
    wrapper: ShapeSetActivationWrapperAdmission,
) -> Result<ShapeSetActivationAdmission> {
    let expected = management_record_clone_bytes(record)?;
    if wrapper.planned_bytes != expected || wrapper.owner.bytes() != expected {
        return Err(corrupt_message(
            "ShapeSet activation memory admission does not match its record",
        ));
    }
    Ok(ShapeSetActivationAdmission {
        binding_digest: record_binding(record)?,
        owner: wrapper.owner,
    })
}

impl ShapeSetActivationAdmission {
    pub(in crate::engine) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        if self.binding_digest != record_binding(record)?
            || self.owner.bytes() != management_record_clone_bytes(record)?
        {
            return Err(corrupt_message(
                "ShapeSet activation admission does not match durable content",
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
) -> Result<ShapeSetActivationPayloadAdmission> {
    let encoded_bytes = wal::validate_management_record_size(record)?;
    let clone_bytes = management_record_clone_bytes(record)?;
    let bytes = add(
        clone_bytes,
        mul(
            encoded_bytes,
            2,
            "ShapeSet activation durable payload memory overflows",
        )?,
        "ShapeSet activation durable payload memory overflows",
    )?;
    Ok(ShapeSetActivationPayloadAdmission {
        binding_digest: record_binding(record)?,
        encoded_bytes,
        clone_bytes,
        owner: reserve(
            memory,
            bytes,
            "SHAPE_ACTIVATION_PAYLOAD_MEMORY",
            "ShapeSet activation durable payload memory",
        )?,
    })
}

impl ShapeSetActivationPayloadAdmission {
    pub(super) fn validate(&self, record: &ManagementRecord) -> Result<()> {
        let encoded_bytes = wal::validate_management_record_size(record)?;
        let clone_bytes = management_record_clone_bytes(record)?;
        let expected = add(
            clone_bytes,
            mul(
                encoded_bytes,
                2,
                "ShapeSet activation durable payload memory overflows",
            )?,
            "ShapeSet activation durable payload memory overflows",
        )?;
        if self.binding_digest != record_binding(record)?
            || self.encoded_bytes != encoded_bytes
            || self.clone_bytes != clone_bytes
            || self.owner.bytes() != expected
        {
            return Err(corrupt_message(
                "ShapeSet activation durable payload admission does not match its record",
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) const fn bytes(&self) -> usize {
        self.owner.bytes()
    }
}

pub(super) fn active_catalog_plan(record: &ManagementRecord) -> Result<ShapeSetActiveCatalogPlan> {
    let ManagementOperation::ActivateShapeSet { shape_set_id, .. } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet active catalog plan requires an activation record",
        ));
    };
    Ok(ShapeSetActiveCatalogPlan {
        key: (record.tenant_id.clone(), shape_set_id.clone()),
        commit_seq: record.commit_seq,
        binding_digest: record_binding(record)?,
        bytes: active_catalog_memory_bytes(&record.tenant_id, shape_set_id)?,
    })
}

pub(super) fn validate_active_catalog_plan(
    plan: &ShapeSetActiveCatalogPlan,
    record: &ManagementRecord,
) -> Result<()> {
    let ManagementOperation::ActivateShapeSet { shape_set_id, .. } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet active catalog plan requires an activation record",
        ));
    };
    if plan.key.0.as_str() != record.tenant_id
        || plan.key.1.as_str() != shape_set_id
        || plan.commit_seq != record.commit_seq
        || plan.binding_digest != record_binding(record)?
        || plan.bytes != active_catalog_memory_bytes(&record.tenant_id, shape_set_id)?
    {
        return Err(corrupt_message(
            "ShapeSet active catalog admission does not match durable content",
        ));
    }
    Ok(())
}

pub(super) fn active_catalog_memory_bytes(tenant: &str, shape_set_id: &str) -> Result<usize> {
    let key_bytes = || {
        add(
            owned_string_bytes(tenant.len())?,
            owned_string_bytes(shape_set_id.len())?,
            "ShapeSet active catalog key memory overflows",
        )
    };
    let active_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        key_bytes()?,
        "ShapeSet active catalog memory overflows",
    )?;
    let owner_entry = add(
        TREE_ENTRY_UPPER_BYTES,
        add(
            key_bytes()?,
            allocation_bytes(mul(
                size_of::<MemoryReservation>(),
                2,
                "ShapeSet active owner slot memory overflows",
            )?)?,
            "ShapeSet active owner memory overflows",
        )?,
        "ShapeSet active owner memory overflows",
    )?;
    add(
        active_entry,
        owner_entry,
        "ShapeSet active catalog memory overflows",
    )
}

fn operation_input_bytes(input: ShapeSetActivationInput<'_>) -> Result<usize> {
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ShapeSet activation record wrapper overflows",
    )?)?;
    for len in [
        input.tenant.len(),
        input.idempotency_key.len(),
        input.shape_set_id.len(),
        resource_id_bytes(input.tenant, "audit")?,
        input.tenant.len(),
        "shape_set.activate".len(),
        input.actor.len(),
        input.shape_set_id.len(),
        "committed".len(),
        resource_id_bytes(input.tenant, "outbox")?,
        input.tenant.len(),
        "shape_set.activated".len(),
        input.shape_set_id.len(),
    ] {
        bytes = add(
            bytes,
            owned_string_bytes(len)?,
            "ShapeSet activation record strings overflow",
        )?;
    }
    if let Some(route) = input.event_route {
        bytes = add(
            bytes,
            owned_string_bytes(route.len())?,
            "ShapeSet activation Event route memory overflows",
        )?;
    }
    add(
        bytes,
        allocation_bytes(mul(
            size_of::<String>(),
            2,
            "ShapeSet activation audit object IDs overflow",
        )?)?,
        "ShapeSet activation record wrapper overflows",
    )
}

fn management_record_clone_bytes(record: &ManagementRecord) -> Result<usize> {
    let ManagementOperation::ActivateShapeSet { shape_set_id, .. } = &record.operation else {
        return Err(corrupt_message(
            "ShapeSet activation memory plan requires an activation record",
        ));
    };
    let mut bytes = allocation_bytes(mul(
        size_of::<ManagementRecord>(),
        2,
        "ShapeSet activation record clone overflows",
    )?)?;
    for value in [
        &record.tenant_id,
        &record.idempotency_key,
        shape_set_id,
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
            "ShapeSet activation record strings overflow",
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
            "ShapeSet activation Event route memory overflows",
        )?;
    }
    let slots = mul(
        record.audit.object_ids.len(),
        mul(
            size_of::<String>(),
            2,
            "ShapeSet activation audit object IDs overflow",
        )?,
        "ShapeSet activation audit object IDs overflow",
    )?;
    record.audit.object_ids.iter().try_fold(
        add(
            bytes,
            allocation_bytes(slots)?,
            "ShapeSet activation record clone overflows",
        )?,
        |total, value| {
            add(
                total,
                owned_string_bytes(value.len())?,
                "ShapeSet activation audit object IDs overflow",
            )
        },
    )
}

fn record_binding(record: &ManagementRecord) -> Result<Digest> {
    let mut writer = DigestWriter::default();
    serde_json::to_writer(&mut writer, record)?;
    Ok(Digest::from_blake3_bytes(writer.finish().0))
}

fn resource_id_bytes(tenant: &str, kind: &str) -> Result<usize> {
    add(
        add(
            tenant.len(),
            kind.len(),
            "ShapeSet activation resource ID overflows",
        )?,
        41,
        "ShapeSet activation resource ID overflows",
    )
}

fn owned_string_bytes(len: usize) -> Result<usize> {
    allocation_bytes(mul(len, 2, "ShapeSet activation string memory overflows")?)
}

fn allocation_bytes(bytes: usize) -> Result<usize> {
    if bytes == 0 {
        Ok(0)
    } else {
        add(
            bytes,
            ALLOCATION_OVERHEAD_BYTES,
            "ShapeSet activation allocation memory overflows",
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

    fn request() -> ShapeSetActivationRequest {
        ShapeSetActivationRequest {
            generation: 2,
            expected_active_generation: Some(1),
            actor: "schema-admin".into(),
            deadline_ms: 1_000,
        }
    }

    fn record(request: &ShapeSetActivationRequest) -> ManagementRecord {
        shape_set_activation::shape_set_activation_record(
            "tenant-a",
            "service-contract",
            "shape-activate",
            request,
            7,
            11,
            None,
        )
    }

    #[test]
    fn operation_and_plaintext_payload_admissions_are_exact_and_bound() {
        let request = request();
        let record = record(&request);
        let input = || ShapeSetActivationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            shape_set_id: "service-contract",
            actor: &request.actor,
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
            Err(Error::Backpressure { ref code, .. }) if code == "SHAPE_ACTIVATION_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let operation_memory = SharedMemoryBudget::new(operation_bytes);
        let wrapper = reserve_operation_wrapper(input(), &operation_memory).unwrap();
        let admission = finish_operation_admission(&record, wrapper).unwrap();
        assert_eq!(admission.bytes(), operation_bytes);
        let mut changed = record.clone();
        changed.audit.subject = "other-admin".into();
        assert!(matches!(
            admission.validate(&changed),
            Err(Error::Corruption { .. })
        ));
        let mut changed_cas = record.clone();
        let ManagementOperation::ActivateShapeSet {
            expected_active_generation,
            ..
        } = &mut changed_cas.operation
        else {
            unreachable!()
        };
        *expected_active_generation = None;
        assert!(matches!(
            admission.validate(&changed_cas),
            Err(Error::Corruption { .. })
        ));

        let encoded_bytes = wal::validate_management_record_size(&record).unwrap();
        let payload_bytes = operation_bytes + encoded_bytes * 2;
        let short = SharedMemoryBudget::new(payload_bytes - 1);
        assert!(matches!(
            prepare_durable_payload_admission(&record, &short),
            Err(Error::Backpressure { ref code, .. })
                if code == "SHAPE_ACTIVATION_PAYLOAD_MEMORY"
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
        assert_eq!(operation_memory.usage().used, 0);
    }

    #[test]
    fn routed_event_string_is_included_in_exact_activation_admission() {
        let request = request();
        let mut record = record(&request);
        record.format_version = 7;
        record.outbox.hook = Some(OutboxHookRoute {
            stamp: cognivium_hook_ir::RuleStamp {
                generation: 4,
                digest: [9; 32],
            },
            route: Some("shape-set-active-index".into()),
        });
        let input = || ShapeSetActivationInput {
            tenant: &record.tenant_id,
            idempotency_key: &record.idempotency_key,
            shape_set_id: "service-contract",
            actor: &request.actor,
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
            Err(Error::Backpressure { ref code, .. }) if code == "SHAPE_ACTIVATION_MEMORY"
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
