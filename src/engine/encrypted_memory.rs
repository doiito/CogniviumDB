//! Strict Integration envelope for public encrypted Memory mutations.

use cognivium_resource_api::ManagedWriteResponse;

mod planning;
pub(super) use planning::{reserve_delete, reserve_upsert};

use super::{
    AuditEvent, Error, IntegrationOperation, IntegrationRecord, OutboxEvent, OutboxHookRoute,
    Result, State, TimestampMillis, memory_authority::MemoryMutationPlan,
};

pub(super) fn replay(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagedWriteResponse>> {
    let Some(cached) = state
        .resource
        .integration_idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
    else {
        return Ok(None);
    };
    super::encrypted_commit_receipt::verify_replay_action(
        state,
        tenant,
        cached.commit_seq,
        &cached.trace_id,
        |action| matches!(action, "memory.upsert" | "memory.delete"),
    )?;
    let mut response = cached.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

pub(super) fn into_record(
    tenant: &str,
    idempotency_key: &str,
    plan: MemoryMutationPlan,
    committed_at: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> Result<IntegrationRecord> {
    let MemoryMutationPlan {
        operation,
        id,
        version: _,
        action,
        event_type,
    } = plan;
    let commit_seq = match &operation {
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => memory.system_from,
        _ => unreachable!("Memory planner produced a non-Memory operation"),
    };
    let record = IntegrationRecord {
        decoded_memory: None,
        format_version: if event.is_some() { 8 } else { 1 },
        commit_seq,
        committed_at,
        tenant_id: tenant.to_owned(),
        idempotency_key: idempotency_key.to_owned(),
        request_digest: None,
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: super::resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.into(),
            subject: tenant.to_owned(),
            object_ids: vec![id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: super::resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.into(),
            aggregate_id: id,
            commit_seq,
            created_at: committed_at,
            hook: event,
        }),
    };
    validate_envelope(&record)?;
    Ok(record)
}

pub(super) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    super::resources::validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let (memory, expected_action, expected_event, expected_deleted) = match &record.operation {
        IntegrationOperation::UpsertMemory { memory } => {
            (memory, "memory.upsert", "memory.changed", false)
        }
        IntegrationOperation::DeleteMemory { memory } => {
            (memory, "memory.delete", "memory.deleted", true)
        }
        _ => {
            return Err(Error::InvalidInput(
                "encrypted Memory transaction requires an upsert or delete".into(),
            ));
        }
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "encrypted Memory transaction requires its business outbox".into(),
        ));
    };
    let hook_format_valid = record.hook_stamp.is_none()
        && record.audit.hook.is_none()
        && matches!(
            (record.format_version, outbox.hook.as_ref()),
            (1, None) | (8, Some(_))
        );
    if !hook_format_valid
        || record.request_digest.is_some()
        || memory.id.is_empty()
        || memory.tenant_id != record.tenant_id
        || memory.version == 0
        || memory.system_from != record.commit_seq
        || memory.system_to.is_some()
        || memory.deleted != expected_deleted
        || memory.derivation.is_some()
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != expected_action
        || record.audit.subject != record.tenant_id
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&memory.id)
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != expected_event
        || outbox.aggregate_id != memory.id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "encrypted Memory transaction envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{MemoryKind, MemoryRecord};

    fn record(deleted: bool) -> IntegrationRecord {
        let memory = MemoryRecord {
            id: "memory-1".into(),
            tenant_id: "tenant-a".into(),
            kind: MemoryKind::Episodic,
            agent_id: "agent-a".into(),
            content: serde_json::json!({"fact": "bounded"}),
            text: "bounded fact".into(),
            source_digest: Some("sha256:source".into()),
            provenance_ids: Vec::new(),
            event_time: Some(10),
            expires_at: None,
            version: 1,
            system_from: 7,
            system_to: None,
            deleted,
            derivation: None,
        };
        IntegrationRecord {
            decoded_memory: None,
            format_version: 1,
            commit_seq: 7,
            committed_at: 11,
            tenant_id: "tenant-a".into(),
            idempotency_key: "memory-key".into(),
            request_digest: None,
            hook_stamp: None,
            operation: if deleted {
                IntegrationOperation::DeleteMemory { memory }
            } else {
                IntegrationOperation::UpsertMemory { memory }
            },
            audit: AuditEvent {
                id: "audit-1".into(),
                tenant_id: "tenant-a".into(),
                action: if deleted {
                    "memory.delete".into()
                } else {
                    "memory.upsert".into()
                },
                subject: "tenant-a".into(),
                object_ids: vec!["memory-1".into()],
                outcome: "committed".into(),
                timestamp: 11,
                commit_seq: 7,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: "outbox-1".into(),
                tenant_id: "tenant-a".into(),
                event_type: if deleted {
                    "memory.deleted".into()
                } else {
                    "memory.changed".into()
                },
                aggregate_id: "memory-1".into(),
                commit_seq: 7,
                created_at: 11,
                hook: None,
            }),
        }
    }

    #[test]
    fn envelope_binds_operation_and_delivery_identity() {
        validate_envelope(&record(false)).unwrap();
        validate_envelope(&record(true)).unwrap();
        assert!(record(false).supported_format_pair());
        assert!(record(true).supported_format_pair());

        let mut changed = record(false);
        changed.audit.action = "memory.delete".into();
        assert!(validate_envelope(&changed).is_err());

        let mut changed = record(false);
        changed.outbox.as_mut().unwrap().aggregate_id = "other".into();
        assert!(validate_envelope(&changed).is_err());

        let mut changed = record(true);
        let IntegrationOperation::DeleteMemory { memory } = &mut changed.operation else {
            unreachable!()
        };
        memory.deleted = false;
        assert!(validate_envelope(&changed).is_err());
    }
}
