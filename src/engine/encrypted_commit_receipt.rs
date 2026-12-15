//! Bounded, same-request commit observations for the encrypted owner.

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use cognivium_hook_ir::{Rule, RuleStamp, Stage};
use cognivium_resource_api::ManagedWriteResponse;
use cognivium_storage_local::LocalStorage;
use cognivium_types::CommitSeq;

use super::authority::AuthorityRepository;
use super::{Error, Result, State, corrupt_message};
use crate::model::{
    AuditEvent, DurableRecord, IntegrationOperation, IntegrationRecord, OutboxEvent,
    ResourceListTransformation, ResourceObject,
};

const MAXIMUM_RECEIPT_RECORD_BYTES: usize = 4 * 1024 * 1024;
const RECEIPT_FIXED_BYTES: usize = 1024;

pub(super) fn verify_replay_action(
    state: &State,
    tenant: &str,
    commit_seq: u64,
    trace_id: &str,
    accepts: impl FnOnce(&str) -> bool,
) -> Result<()> {
    // Applied records append one audit for each cached receipt in commit order.
    // Some unrelated commits have no audit, so a sequence is not a vector offset.
    let audit = state
        .delivery
        .audits
        .binary_search_by_key(&commit_seq, |event| event.commit_seq)
        .ok()
        .map(|index| &state.delivery.audits[index])
        .filter(|event| event.tenant_id == tenant && event.id == trace_id)
        .ok_or_else(|| Error::Corruption {
            offset: commit_seq,
            reason: "encrypted write receipt has no matching audit".into(),
        })?;
    if !accepts(&audit.action) {
        return Err(Error::Conflict(
            "idempotency key belongs to a different operation".into(),
        ));
    }
    Ok(())
}

/// Management-authorized observation of one exact encrypted Hook Rule commit.
///
/// The receipt is neither cloneable nor deserializable. It can only be
/// produced by publishing or replaying the same signed request.
pub struct EncryptedHookRuleCommitReceipt {
    response: ManagedWriteResponse,
    stamp: RuleStamp,
    audit: AuditEvent,
    outbox: OutboxEvent,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for EncryptedHookRuleCommitReceipt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedHookRuleCommitReceipt")
            .field("commit_seq", &self.response.commit_seq)
            .field("generation", &self.stamp.generation)
            .finish_non_exhaustive()
    }
}

impl EncryptedHookRuleCommitReceipt {
    pub fn response(&self) -> &ManagedWriteResponse {
        &self.response
    }

    pub fn stamp(&self) -> RuleStamp {
        self.stamp
    }

    pub fn audit(&self) -> &AuditEvent {
        &self.audit
    }

    pub fn outbox(&self) -> &OutboxEvent {
        &self.outbox
    }
}

/// Identity-authorized observation of one exact encrypted Resource commit.
///
/// The original list witness and effective object are returned together so a
/// caller never has to infer the signed Gate result from the current catalog.
pub struct EncryptedResourceCommitReceipt {
    response: ManagedWriteResponse,
    format_version: u16,
    resource: ResourceObject,
    original_list: Option<ResourceListTransformation>,
    resource_write_stamp: Option<RuleStamp>,
    audit: AuditEvent,
    outbox: OutboxEvent,
    _memory: MemoryReservation,
}

impl std::fmt::Debug for EncryptedResourceCommitReceipt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedResourceCommitReceipt")
            .field("commit_seq", &self.response.commit_seq)
            .field("version", &self.response.version)
            .field("format_version", &self.format_version)
            .finish_non_exhaustive()
    }
}

impl EncryptedResourceCommitReceipt {
    pub fn response(&self) -> &ManagedWriteResponse {
        &self.response
    }

    pub fn format_version(&self) -> u16 {
        self.format_version
    }

    pub fn resource(&self) -> &ResourceObject {
        &self.resource
    }

    pub fn original_list(&self) -> Option<&ResourceListTransformation> {
        self.original_list.as_ref()
    }

    pub fn resource_write_stamp(&self) -> Option<RuleStamp> {
        self.resource_write_stamp
    }

    pub fn audit(&self) -> &AuditEvent {
        &self.audit
    }

    pub fn outbox(&self) -> &OutboxEvent {
        &self.outbox
    }
}

pub(in crate::engine) fn load_integration_record(
    storage: &LocalStorage,
    state: &State,
    sequence: u64,
    deadline: Deadline,
) -> Result<IntegrationRecord> {
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    let head = state.commit_seq;
    if sequence == 0 || sequence > head {
        return Err(corrupt_message(
            "encrypted commit receipt sequence is outside the authenticated head",
        ));
    }
    let snapshot = AuthorityRepository::capture_authority(storage, head, head)?;
    let mut record = None;
    snapshot.visit_durable_record_bytes(
        CommitSeq(sequence),
        MAXIMUM_RECEIPT_RECORD_BYTES,
        deadline,
        &mut |bytes| {
            if record.is_some() {
                return Err(corrupt_message("duplicate encrypted commit receipt record"));
            }
            let durable: DurableRecord = serde_json::from_slice(bytes)?;
            let DurableRecord::Integration(value) = durable else {
                return Err(corrupt_message(
                    "encrypted commit receipt is not an integration record",
                ));
            };
            record = Some(*value);
            Ok(())
        },
    )?;
    deadline.check().map_err(|_| Error::DeadlineExceeded)?;
    record.ok_or_else(|| corrupt_message("encrypted commit receipt record is missing"))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::engine) fn hook_rule_receipt(
    record: IntegrationRecord,
    response: ManagedWriteResponse,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
    stage: Stage,
    generation: u64,
    current_stamp: Option<RuleStamp>,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedHookRuleCommitReceipt> {
    require_common_binding(&record, &response, tenant, idempotency_key, request_digest)?;
    let IntegrationOperation::PublishHookRule { change } = &record.operation else {
        return Err(corrupt_message(
            "encrypted Hook Rule receipt references another operation",
        ));
    };
    let rule: Rule = serde_json::from_str(&change.document)
        .map_err(|_| corrupt_message("encrypted Hook Rule receipt document is invalid"))?;
    let stamp = current_stamp.ok_or_else(|| {
        Error::Conflict("Hook Rule generation changed before receipt observation".into())
    })?;
    if stamp.generation != generation {
        return Err(Error::Conflict(
            "Hook Rule generation changed before receipt observation".into(),
        ));
    }
    if record.format_version != 3
        || change.stage != stage
        || rule.stage != stage
        || rule.tenant != tenant
        || rule.generation != generation
        || response.version != generation
        || record.audit.action != "security.hook.publish"
    {
        return Err(corrupt_message(
            "encrypted Hook Rule receipt binding is inconsistent",
        ));
    }
    let outbox = record
        .outbox
        .as_ref()
        .ok_or_else(|| corrupt_message("encrypted Hook Rule receipt lacks its durable Outbox"))?;
    if outbox.event_type != "security.hook.changed" {
        return Err(corrupt_message(
            "encrypted Hook Rule receipt has the wrong Outbox event",
        ));
    }
    let memory = reserve_receipt(memory, &(&response, &stamp, &record.audit, outbox))?;
    Ok(EncryptedHookRuleCommitReceipt {
        response,
        stamp,
        audit: record.audit,
        outbox: outbox.clone(),
        _memory: memory,
    })
}

pub(in crate::engine) fn resource_receipt(
    record: IntegrationRecord,
    response: ManagedWriteResponse,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
    memory: &SharedMemoryBudget,
) -> Result<EncryptedResourceCommitReceipt> {
    require_common_binding(&record, &response, tenant, idempotency_key, request_digest)?;
    let (resource, original_list, action, event_type) = match &record.operation {
        IntegrationOperation::CreateLabeledResource {
            object,
            application,
            ..
        } => (
            object,
            application.resource_list_transformation.as_ref(),
            "resource.create_labeled",
            "resource.changed",
        ),
        IntegrationOperation::WriteAuthorizedResource {
            object,
            authorization,
        } => (
            object,
            authorization.resource_list_transformation.as_ref(),
            if object.deleted {
                "resource.delete"
            } else {
                "resource.upsert"
            },
            if object.deleted {
                "resource.deleted"
            } else {
                "resource.changed"
            },
        ),
        _ => {
            return Err(corrupt_message(
                "encrypted Resource receipt references another operation",
            ));
        }
    };
    let outbox = record.outbox.as_ref().ok_or_else(|| {
        corrupt_message("encrypted Resource receipt lacks its durable business Outbox")
    })?;
    if !record.supported_format_pair()
        || resource.tenant_id != tenant
        || resource.id != response.id
        || resource.version != response.version
        || record.audit.action != action
        || outbox.event_type != event_type
        || outbox.aggregate_id != resource.id
    {
        return Err(corrupt_message(
            "encrypted Resource receipt binding is inconsistent",
        ));
    }
    let memory = reserve_receipt(
        memory,
        &(
            &response,
            record.format_version,
            resource,
            original_list,
            &record.hook_stamp,
            &record.audit,
            outbox,
        ),
    )?;
    Ok(EncryptedResourceCommitReceipt {
        response,
        format_version: record.format_version,
        resource: resource.clone(),
        original_list: original_list.cloned(),
        resource_write_stamp: record.hook_stamp,
        audit: record.audit,
        outbox: outbox.clone(),
        _memory: memory,
    })
}

fn require_common_binding(
    record: &IntegrationRecord,
    response: &ManagedWriteResponse,
    tenant: &str,
    idempotency_key: &str,
    request_digest: &str,
) -> Result<()> {
    if record.tenant_id != tenant
        || record.idempotency_key != idempotency_key
        || record.request_digest.as_deref() != Some(request_digest)
        || record.commit_seq != response.commit_seq
        || record.audit.commit_seq != response.commit_seq
        || record.audit.tenant_id != tenant
        || record.audit.id != response.trace_id
        || record.outbox.as_ref().is_none_or(|outbox| {
            outbox.commit_seq != response.commit_seq || outbox.tenant_id != tenant
        })
    {
        return Err(corrupt_message(
            "encrypted commit receipt differs from its authenticated request",
        ));
    }
    Ok(())
}

fn reserve_receipt(
    memory: &SharedMemoryBudget,
    value: &impl serde::Serialize,
) -> Result<MemoryReservation> {
    let mut writer = cognivium_common::stream_io::DigestWriter::default();
    serde_json::to_writer(&mut writer, value)?;
    let (_, bytes) = writer.finish();
    let bytes = usize::try_from(bytes)
        .ok()
        .and_then(|bytes| bytes.checked_add(RECEIPT_FIXED_BYTES))
        .filter(|bytes| *bytes <= MAXIMUM_RECEIPT_RECORD_BYTES)
        .ok_or_else(|| Error::InvalidInput("encrypted commit receipt is excessive".into()))?;
    memory.reserve(bytes).map_err(|_| Error::Backpressure {
        code: "ENCRYPTED_COMMIT_RECEIPT_MEMORY".into(),
        message: "encrypted commit receipt memory unavailable".into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{HookRuleChange, IntegrationOperation};
    use cognivium_hook_ir::{Action, FailurePolicy};

    #[test]
    fn commit_receipt_memory_is_exact_and_drop_owned() {
        let calibration = SharedMemoryBudget::new(1024 * 1024);
        let receipt = build_rule_receipt(&calibration).unwrap();
        let required = calibration.usage().used;
        assert!(required > RECEIPT_FIXED_BYTES);
        drop(receipt);
        assert_eq!(calibration.usage().used, 0);

        let short = SharedMemoryBudget::new(required - 1);
        assert!(matches!(
            build_rule_receipt(&short),
            Err(Error::Backpressure { code, .. }) if code == "ENCRYPTED_COMMIT_RECEIPT_MEMORY"
        ));
        assert_eq!(short.usage().used, 0);

        let exact = SharedMemoryBudget::new(required);
        let receipt = build_rule_receipt(&exact).unwrap();
        assert_eq!(exact.usage().used, required);
        drop(receipt);
        assert_eq!(exact.usage().used, 0);
    }

    fn build_rule_receipt(memory: &SharedMemoryBudget) -> Result<EncryptedHookRuleCommitReceipt> {
        let document = serde_json::to_string(&Rule {
            format: "cognivium-hook-ir.v1".into(),
            tenant: "tenant-a".into(),
            key_id: "key-a".into(),
            generation: 1,
            expected_previous_generation: None,
            expected_previous_digest: None,
            stage: Stage::ResourceWrite,
            expires_at_unix_ms: u64::MAX - 1,
            failure: FailurePolicy::Reject,
            clauses: Vec::new(),
            action: Action::Reject,
        })?;
        let response = ManagedWriteResponse {
            id: "hook:tenant-a:ResourceWrite".into(),
            version: 1,
            commit_seq: 1,
            trace_id: "audit-1".into(),
            idempotent_replay: false,
        };
        let record = IntegrationRecord {
            decoded_memory: None,
            format_version: 3,
            commit_seq: 1,
            committed_at: 1,
            tenant_id: "tenant-a".into(),
            idempotency_key: "receipt-key".into(),
            request_digest: Some("11".repeat(32)),
            hook_stamp: None,
            operation: IntegrationOperation::PublishHookRule {
                change: Box::new(HookRuleChange {
                    document,
                    signature_base64: "signature".into(),
                    key_id: "key-a".into(),
                    stage: Stage::ResourceWrite,
                }),
            },
            audit: AuditEvent {
                id: "audit-1".into(),
                tenant_id: "tenant-a".into(),
                action: "security.hook.publish".into(),
                subject: "admin-a".into(),
                object_ids: vec!["hook:tenant-a:ResourceWrite".into()],
                outcome: "committed".into(),
                timestamp: 1,
                commit_seq: 1,
                hook: None,
            },
            outbox: Some(OutboxEvent {
                id: "outbox-1".into(),
                tenant_id: "tenant-a".into(),
                event_type: "security.hook.changed".into(),
                aggregate_id: "hook:tenant-a:ResourceWrite".into(),
                commit_seq: 1,
                created_at: 1,
                hook: None,
            }),
        };
        hook_rule_receipt(
            record,
            response,
            "tenant-a",
            "receipt-key",
            &"11".repeat(32),
            Stage::ResourceWrite,
            1,
            Some(RuleStamp {
                generation: 1,
                digest: [7; 32],
            }),
            memory,
        )
    }
}
