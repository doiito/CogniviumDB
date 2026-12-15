//! Strict durable envelope shared by plaintext and encrypted semantic commits.
//!
//! The bounded semantic planner remains shared with the plaintext runtime. This
//! module owns the encrypted profile's replay lookup and the shared canonical
//! Integration envelope, keeping semantic operations out of generic encrypted
//! index and management commit entry points.

use cognivium_resource_api::ManagedWriteResponse;

use super::{
    Error, IntegrationOperation, IntegrationRecord, OutboxHookRoute, Result, State,
    encrypted_commit_receipt::verify_replay_action, semantic::SemanticWritePreparation,
    semantic_write_memory,
};
use crate::model::{AuditEvent, OutboxEvent, SemanticProjectionStatus, TimestampMillis};

pub(super) fn replay_management(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
    action: &str,
) -> Result<Option<crate::model::ManagementResponse>> {
    super::knowledge::validate_management_identity(tenant, idempotency_key)?;
    let Some(saved) = state
        .knowledge
        .management_idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
    else {
        return Ok(None);
    };
    verify_replay_action(state, tenant, saved.commit_seq, &saved.trace_id, |stored| {
        stored == action
    })?;
    let mut response = saved.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

pub(super) fn replay_document(
    state: &State,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagedWriteResponse>> {
    let Some(saved) = state
        .resource
        .integration_idempotency
        .get(&(tenant.to_owned(), idempotency_key.to_owned()))
    else {
        return Ok(None);
    };
    verify_replay_action(state, tenant, saved.commit_seq, &saved.trace_id, |stored| {
        stored == "semantic_document.upsert"
    })?;
    let mut response = saved.clone();
    response.idempotent_replay = true;
    Ok(Some(response))
}

pub(super) fn into_record(
    tenant: &str,
    idempotency_key: &str,
    prepared: SemanticWritePreparation,
    committed_at: TimestampMillis,
    event: Option<OutboxHookRoute>,
) -> Result<(
    IntegrationRecord,
    semantic_write_memory::SemanticOperationAdmission,
)> {
    let SemanticWritePreparation {
        document_id,
        version,
        commit_seq,
        operation,
        admission,
    } = prepared;
    let record = IntegrationRecord {
        decoded_memory: None,
        format_version: if event.is_some() { 13 } else { 1 },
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
            action: "semantic_document.upsert".into(),
            subject: tenant.to_owned(),
            object_ids: vec![document_id.clone()],
            outcome: "committed".into(),
            timestamp: committed_at,
            commit_seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: super::resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "semantic_document.changed".into(),
            aggregate_id: document_id,
            commit_seq,
            created_at: committed_at,
            hook: event,
        }),
    };
    validate_envelope(&record)?;
    admission.validate(&record.operation)?;
    let IntegrationOperation::UpsertSemanticDocument { document, .. } = &record.operation else {
        unreachable!("validated semantic operation")
    };
    if document.version != version {
        return Err(Error::InvalidInput(
            "encrypted semantic document version differs from its preparation".into(),
        ));
    }
    Ok((record, admission))
}

pub(super) fn validate_envelope(record: &IntegrationRecord) -> Result<()> {
    super::resources::validate_integration_identity(&record.tenant_id, &record.idempotency_key)?;
    let IntegrationOperation::UpsertSemanticDocument {
        document,
        derived,
        rows,
    } = &record.operation
    else {
        return Err(Error::InvalidInput(
            "semantic document transaction requires a document upsert".into(),
        ));
    };
    let Some(outbox) = record.outbox.as_ref() else {
        return Err(Error::InvalidInput(
            "semantic document transaction requires its business outbox".into(),
        ));
    };
    let document_identity_valid = !document.id.is_empty()
        && document.tenant_id == record.tenant_id
        && document.version != 0
        && document.system_from == record.commit_seq
        && document.system_to.is_none()
        && !document.deleted;
    let derived_identity_valid = derived.iter().all(|entry| {
        entry.tenant_id == record.tenant_id
            && entry.semantic_document_id == document.id
            && entry.semantic_document_version == document.version
            && entry.system_from == record.commit_seq
            && entry.system_to.is_none()
    });
    let row_identity_valid = rows.iter().all(|row| {
        row.tenant_id == record.tenant_id
            && row.semantic_document_id == document.id
            && row.semantic_document_version == document.version
            && row.system_from == record.commit_seq
            && row.system_to.is_none()
    });
    let projection_shape_valid = match document.projection_status {
        SemanticProjectionStatus::NotRequested => {
            document.projection_set_id.is_none()
                && document.projection_generation.is_none()
                && document.projection_digest.is_none()
                && document.projection_error_code.is_none()
                && rows.is_empty()
        }
        SemanticProjectionStatus::Succeeded => {
            document.projection_set_id.is_some()
                && document.projection_generation.is_some()
                && document.projection_digest.is_some()
                && document.projection_error_code.is_none()
        }
        SemanticProjectionStatus::Failed => {
            document.projection_set_id.is_some()
                && document.projection_generation.is_some()
                && document.projection_digest.is_some()
                && document.projection_error_code.as_deref() == Some("PROJECTION_FAILED")
                && rows.is_empty()
        }
    };
    let hook_format_valid = matches!(
        (record.format_version, outbox.hook.as_ref()),
        (1, None) | (13, Some(_))
    );
    if !hook_format_valid
        || record.request_digest.is_some()
        || record.hook_stamp.is_some()
        || !document_identity_valid
        || !derived_identity_valid
        || !row_identity_valid
        || !projection_shape_valid
        || record.audit.id.is_empty()
        || record.audit.tenant_id != record.tenant_id
        || record.audit.action != "semantic_document.upsert"
        || record.audit.subject != record.tenant_id
        || record.audit.object_ids.as_slice() != std::slice::from_ref(&document.id)
        || record.audit.outcome != "committed"
        || record.audit.timestamp != record.committed_at
        || record.audit.commit_seq != record.commit_seq
        || record.audit.hook.is_some()
        || outbox.id.is_empty()
        || outbox.tenant_id != record.tenant_id
        || outbox.event_type != "semantic_document.changed"
        || outbox.aggregate_id != document.id
        || outbox.commit_seq != record.commit_seq
        || outbox.created_at != record.committed_at
    {
        return Err(Error::InvalidInput(
            "semantic document envelope is inconsistent".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cognivium_common::Digest;

    use super::*;
    use crate::model::SemanticDocumentRecord;

    fn record() -> IntegrationRecord {
        let source = serde_json::json!({"@id": "urn:document:1"});
        IntegrationRecord {
            decoded_memory: None,
            format_version: 1,
            commit_seq: 7,
            committed_at: 123,
            tenant_id: "tenant-a".into(),
            idempotency_key: "semantic-write-1".into(),
            request_digest: None,
            hook_stamp: None,
            operation: IntegrationOperation::UpsertSemanticDocument {
                document: Box::new(SemanticDocumentRecord {
                    id: "document-1".into(),
                    tenant_id: "tenant-a".into(),
                    source_document: source.clone(),
                    context_hash: "context-hash".into(),
                    context_generation: 3,
                    processed: cognivium_semantic::ProcessedDocument {
                        profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
                        context_digest: Digest::blake3(b"context"),
                        expanded: source.clone(),
                        flattened: vec![source],
                        canonical_json: "canonical".into(),
                        dataset_digest: Digest::blake3(b"dataset"),
                    },
                    shape_generations: BTreeMap::new(),
                    ontology_id: None,
                    ontology_generation: None,
                    ontology_digest: None,
                    projection_set_id: None,
                    projection_generation: None,
                    projection_digest: None,
                    projection_status: SemanticProjectionStatus::NotRequested,
                    projection_error_code: None,
                    version: 1,
                    system_from: 7,
                    system_to: None,
                    deleted: false,
                }),
                derived: Vec::new(),
                rows: Vec::new(),
            },
            audit: AuditEvent {
                id: "audit-1".into(),
                tenant_id: "tenant-a".into(),
                action: "semantic_document.upsert".into(),
                subject: "tenant-a".into(),
                object_ids: vec!["document-1".into()],
                outcome: "committed".into(),
                timestamp: 123,
                commit_seq: 7,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: "outbox-1".into(),
                tenant_id: "tenant-a".into(),
                event_type: "semantic_document.changed".into(),
                aggregate_id: "document-1".into(),
                commit_seq: 7,
                created_at: 123,
                hook: None,
            }),
        }
    }

    #[test]
    fn encrypted_semantic_envelope_rejects_identity_and_event_tampering() {
        let record = record();
        validate_envelope(&record).unwrap();

        let mut wrong_document_tenant = record.clone();
        let IntegrationOperation::UpsertSemanticDocument { document, .. } =
            &mut wrong_document_tenant.operation
        else {
            unreachable!()
        };
        document.tenant_id = "tenant-b".into();

        let mut wrong_version_sequence = record.clone();
        let IntegrationOperation::UpsertSemanticDocument { document, .. } =
            &mut wrong_version_sequence.operation
        else {
            unreachable!()
        };
        document.system_from += 1;

        let mut wrong_audit = record.clone();
        wrong_audit.audit.action = "semantic_document.changed".into();

        let mut wrong_outbox = record.clone();
        wrong_outbox.outbox.as_mut().unwrap().aggregate_id = "document-2".into();

        let mut unexpected_digest = record.clone();
        unexpected_digest.request_digest = Some("a".repeat(64));

        for changed in [
            wrong_document_tenant,
            wrong_version_sequence,
            wrong_audit,
            wrong_outbox,
            unexpected_digest,
        ] {
            assert!(matches!(
                validate_envelope(&changed),
                Err(Error::InvalidInput(_))
            ));
        }
    }
}
