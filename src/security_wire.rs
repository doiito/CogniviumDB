//! Concrete bounded security envelopes avoid Serde Content allocation trees.
use crate::{Error, Result, model::*};
use cognivium_common::MemoryReservation;
use cognivium_policy::ObjectKind;
use serde::{
    Deserialize,
    de::{self, Visitor},
};
use std::{fmt, sync::Arc};
mod header_guard;
mod history;
mod retention;
pub(crate) use history::visit_security_history;
pub(crate) use history::visit_security_history_if_present;
pub(crate) const HEADER_OWNER_BYTES: usize = 8 * 1024;

pub(crate) const MAXIMUM_BYTES: usize = 256 * 1024;
const MAXIMUM_LINKED_BYTES: usize = 4 * 1024 * 1024;
const MAXIMUM_BINDING_BYTES: usize = 16 * 1024;
const MAXIMUM_ATOMIC_CREATE_BYTES: usize = 4 * 1024 * 1024;
const MAXIMUM_HOOK_RULE_BYTES: usize = 128 * 1024;
pub(crate) const MAXIMUM_HOOK_TRUST_BYTES: usize = 64 * 1024;
pub(crate) const MAXIMUM_QUERY_AUDIT_BYTES: usize = 16 * 1024;
struct Kind(String);
impl<'de> Deserialize<'de> for Kind {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Bounded;
        impl Visitor<'_> for Bounded {
            type Value = Kind;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("bounded operation tag")
            }
            fn visit_str<E: de::Error>(self, value: &str) -> std::result::Result<Kind, E> {
                if value.len() > 128 {
                    return Err(E::custom("operation tag exceeds its bound"));
                }
                Ok(Kind(value.into()))
            }
        }
        d.deserialize_str(Bounded)
    }
}
#[derive(Deserialize)]
struct Header {
    format_version: u16,
    operation: Option<Tag>,
    knowledge_promotion_hook: Option<Presence>,
}
// Header selection needs presence only. Leave complete Hook validation to the
// authoritative decoder without allocating untrusted business strings here.
struct Presence;
impl<'de> Deserialize<'de> for Presence {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        de::IgnoredAny::deserialize(d).map(|_| Self)
    }
}
#[derive(Deserialize)]
struct Tag {
    #[serde(rename = "type")]
    kind: Kind,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LabelOperation {
    #[serde(rename = "type")]
    kind: Kind,
    application: Box<ObjectLabelApplication>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyOperation {
    #[serde(rename = "type")]
    kind: Kind,
    publication: Box<ObjectPolicyPublication>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LinkedOperation {
    #[serde(rename = "type")]
    kind: Kind,
    publication: Box<LinkedObjectPolicyPublication>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindingOperation {
    #[serde(rename = "type")]
    kind: Kind,
    binding: Box<ObjectSecurityAnchorBinding>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AtomicCreateOperation {
    #[serde(rename = "type")]
    kind: Kind,
    object: ResourceObject,
    application: Box<AtomicCreateApplication>,
    security_outbox: OutboxEvent,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthorizedResourceOperation {
    #[serde(rename = "type")]
    kind: Kind,
    object: ResourceObject,
    authorization: Box<ResourceWriteAuthorization>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HookRuleOperation {
    #[serde(rename = "type")]
    kind: Kind,
    change: Box<HookRuleChange>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HookTrustOperation {
    #[serde(rename = "type")]
    kind: Kind,
    change: Box<HookTrustTransitionChange>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryAuditOperation {
    #[serde(rename = "type")]
    kind: Kind,
    page: Box<QueryAuditPage>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope<O> {
    format_version: u16,
    commit_seq: u64,
    committed_at: TimestampMillis,
    tenant_id: String,
    idempotency_key: String,
    request_digest: Option<String>,
    hook_stamp: Option<cognivium_hook_ir::RuleStamp>,
    operation: O,
    audit: AuditEvent,
    outbox: Option<OutboxEvent>,
}
impl<O> Envelope<O> {
    fn record(self, convert: impl FnOnce(O) -> IntegrationOperation) -> DurableRecord {
        let operation = convert(self.operation);
        DurableRecord::Integration(Box::new(IntegrationRecord {
            decoded_memory: None,
            format_version: self.format_version,
            commit_seq: self.commit_seq,
            committed_at: self.committed_at,
            tenant_id: self.tenant_id,
            idempotency_key: self.idempotency_key,
            request_digest: self.request_digest,
            hook_stamp: self.hook_stamp,
            operation,
            audit: self.audit,
            outbox: self.outbox,
        }))
    }
}
#[derive(Clone, Copy)]
enum Format {
    Legacy,
    Policy,
    Labels,
    Linked,
    Binding,
    AtomicCreate,
    AuthorizedResource,
    HookRule,
    HookTrust,
    QueryAudit,
    EncryptedRetentionRegister,
    EncryptedRetentionPublish,
}
impl Format {
    fn maximum(self) -> usize {
        match self {
            Self::Legacy => 0,
            // The existing physical record and original parent limits remain
            // authoritative. Checked shape admission precedes every parse.
            Self::EncryptedRetentionRegister | Self::EncryptedRetentionPublish => usize::MAX,
            Self::Policy => MAXIMUM_LINKED_BYTES,
            Self::Labels => MAXIMUM_BYTES,
            Self::Linked => MAXIMUM_LINKED_BYTES,
            Self::Binding => MAXIMUM_BINDING_BYTES,
            Self::AtomicCreate => MAXIMUM_ATOMIC_CREATE_BYTES,
            Self::AuthorizedResource => MAXIMUM_ATOMIC_CREATE_BYTES,
            Self::HookRule => MAXIMUM_HOOK_RULE_BYTES,
            Self::HookTrust => MAXIMUM_HOOK_TRUST_BYTES,
            Self::QueryAudit => MAXIMUM_QUERY_AUDIT_BYTES,
        }
    }
    fn of_tag(tag: &str) -> Self {
        match tag {
            "publish_object_policy" => Self::Policy,
            "update_object_labels" => Self::Labels,
            "publish_linked_object_policy" => Self::Linked,
            "bind_object_security_anchor" => Self::Binding,
            "create_labeled_resource" => Self::AtomicCreate,
            "write_authorized_resource" => Self::AuthorizedResource,
            "publish_hook_rule" => Self::HookRule,
            "rotate_hook_trust" => Self::HookTrust,
            "record_query_audit" => Self::QueryAudit,
            _ => Self::Legacy,
        }
    }
    fn of_operation(op: &IntegrationOperation) -> Self {
        if op.requires_encrypted_retention_record_format() {
            return match op {
                IntegrationOperation::RegisterRetentionGeneration { .. } => {
                    Self::EncryptedRetentionRegister
                }
                IntegrationOperation::PublishRetentionGeneration { .. } => {
                    Self::EncryptedRetentionPublish
                }
                _ => unreachable!("encrypted selector belongs to a Retention operation"),
            };
        }
        match op {
            IntegrationOperation::PublishObjectPolicy { .. } => Self::Policy,
            IntegrationOperation::UpdateObjectLabels { .. } => Self::Labels,
            IntegrationOperation::PublishLinkedObjectPolicy { .. } => Self::Linked,
            IntegrationOperation::BindObjectSecurityAnchor { .. } => Self::Binding,
            IntegrationOperation::CreateLabeledResource { .. } => Self::AtomicCreate,
            IntegrationOperation::WriteAuthorizedResource { .. } => Self::AuthorizedResource,
            IntegrationOperation::PublishHookRule { .. } => Self::HookRule,
            IntegrationOperation::RotateHookTrust { .. } => Self::HookTrust,
            IntegrationOperation::RecordQueryAudit { .. } => Self::QueryAudit,
            _ => Self::Legacy,
        }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct DecodePlan {
    format: Format,
    pub owned_bytes: Option<usize>,
}
fn invalid() -> Error {
    Error::Corruption {
        offset: 0,
        reason: "durable security JSON or decoder bounds are invalid".into(),
    }
}
fn shape(format: Format, bytes: usize) -> Result<Option<usize>> {
    if matches!(format, Format::Legacy) {
        return Ok(None);
    }
    if bytes > format.maximum() {
        return Err(invalid());
    }
    bytes
        .checked_mul(16)
        .and_then(|v| v.checked_add(64 * 1024))
        .map(Some)
        .ok_or_else(invalid)
}
#[cfg(test)]
pub(crate) fn decoder_shape(bytes: usize) -> Result<usize> {
    shape(Format::Labels, bytes)?.ok_or_else(invalid)
}
pub(crate) fn record_decoder_shape(record: &DurableRecord, bytes: usize) -> Result<Option<usize>> {
    match record {
        DurableRecord::Integration(r) => shape(Format::of_operation(&r.operation), bytes),
        _ => Ok(None),
    }
}
#[cfg(test)]
pub(crate) fn preflight(payload: &[u8]) -> Result<DecodePlan> {
    header_guard::check(payload)?;
    header_plan(payload)
}
/// Admit fixed header scratch before parsing escaped keys/type. The guard is
/// lexical only; Serde still validates JSON and selects the authoritative tag.
pub(crate) fn prepare_decode(
    payload: &[u8],
    mut owner: MemoryReservation,
) -> Result<(DecodePlan, MemoryReservation)> {
    if owner.bytes() < HEADER_OWNER_BYTES {
        return Err(invalid());
    }
    header_guard::check(payload)?;
    let plan = header_plan(payload)?;
    if let Some(required) = plan.owned_bytes
        && required > owner.bytes()
    {
        owner
            .grow(required - owner.bytes())
            .map_err(crate::wal::map_error)?;
    }
    Ok((plan, owner))
}
fn header_plan(payload: &[u8]) -> Result<DecodePlan> {
    let header: Header = serde_json::from_slice(payload).map_err(|_| invalid())?;
    let knowledge_promotion_hook = header.knowledge_promotion_hook.is_some();
    let management_claim_transition = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "claim_transition");
    let management_contradiction = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "apply_contradiction");
    let management_observation_expiry = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "expire_observation_batch");
    let management_context_registration = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "register_context");
    let management_shape_set_lifecycle = header.operation.as_ref().is_some_and(|operation| {
        matches!(
            operation.kind.0.as_str(),
            "register_shape_set" | "activate_shape_set"
        )
    });
    let management_ontology_lifecycle = header.operation.as_ref().is_some_and(|operation| {
        matches!(
            operation.kind.0.as_str(),
            "register_ontology" | "activate_ontology"
        )
    });
    let management_projection_set_lifecycle = header.operation.as_ref().is_some_and(|operation| {
        matches!(
            operation.kind.0.as_str(),
            "register_projection_set" | "build_projection_set" | "activate_projection_set"
        )
    });
    let integration_index_rebinding = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "rebind_index_generation_artifact");
    let integration_memory_expiry = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "expire_memory_batch");
    let integration_memory_mutation = header.operation.as_ref().is_some_and(|operation| {
        matches!(operation.kind.0.as_str(), "upsert_memory" | "delete_memory")
    });
    let integration_memory_consolidation = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "consolidate_memory");
    let integration_memory_feedback = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "record_memory_feedback");
    let integration_memory_feedback_adjudication = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "adjudicate_memory_feedback");
    let integration_provenance_execution = header.operation.as_ref().is_some_and(|operation| {
        matches!(
            operation.kind.0.as_str(),
            "register_provenance" | "record_execution"
        )
    });
    let integration_semantic_document = header
        .operation
        .as_ref()
        .is_some_and(|operation| operation.kind.0 == "upsert_semantic_document");
    let format = header.operation.map_or(Format::Legacy, |o| {
        match (header.format_version, o.kind.0.as_str()) {
            (ENCRYPTED_RETENTION_RECORD_FORMAT, "register_retention_generation") => {
                Format::EncryptedRetentionRegister
            }
            (ENCRYPTED_RETENTION_RECORD_FORMAT, "publish_retention_generation") => {
                Format::EncryptedRetentionPublish
            }
            _ => Format::of_tag(&o.kind.0),
        }
    });
    match (header.format_version, format) {
        (
            ENCRYPTED_RETENTION_RECORD_FORMAT,
            Format::EncryptedRetentionRegister | Format::EncryptedRetentionPublish,
        ) => {}
        (_, Format::EncryptedRetentionRegister | Format::EncryptedRetentionPublish)
        | (ENCRYPTED_RETENTION_RECORD_FORMAT, _) => return Err(invalid()),
        (14, Format::HookTrust) => {}
        (_, Format::HookTrust) | (14, _) => return Err(invalid()),
        (2, Format::Legacy) if knowledge_promotion_hook || management_claim_transition => {}
        (3, Format::Legacy) => {}
        (4, Format::Legacy) if management_contradiction => {}
        (5, Format::Legacy) if management_observation_expiry || integration_index_rebinding => {}
        (6, Format::Legacy) if management_context_registration => {}
        (7, Format::Legacy) if management_shape_set_lifecycle || integration_memory_expiry => {}
        (8, Format::Legacy) if management_ontology_lifecycle || integration_memory_mutation => {}
        (9, Format::Legacy)
            if management_projection_set_lifecycle || integration_memory_consolidation => {}
        (10, Format::Legacy) if integration_memory_feedback => {}
        (11, Format::Legacy) if integration_memory_feedback_adjudication => {}
        (12, Format::Legacy) if integration_provenance_execution => {}
        (13, Format::Legacy) if integration_semantic_document => {}
        (
            1,
            Format::AtomicCreate
            | Format::AuthorizedResource
            | Format::HookRule
            | Format::QueryAudit,
        )
        | (
            2,
            Format::Legacy | Format::Labels | Format::Linked | Format::Binding | Format::HookRule,
        )
        | (
            3,
            Format::Labels
            | Format::Linked
            | Format::Binding
            | Format::AtomicCreate
            | Format::AuthorizedResource,
        ) => {
            return Err(invalid());
        }
        (1, _)
        | (2, Format::AtomicCreate | Format::AuthorizedResource)
        | (3, Format::HookRule)
        | (4, Format::QueryAudit)
        | (6, Format::AtomicCreate | Format::AuthorizedResource) => {}
        _ => return Err(invalid()),
    }
    Ok(DecodePlan {
        format,
        owned_bytes: shape(format, payload.len())?,
    })
}
fn bounded(value: &str, maximum: usize) -> bool {
    value.len() <= maximum
}
fn canonical_ed25519_signature_base64(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 86
        && bytes[..85]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(*byte, b'+' | b'/'))
        && matches!(bytes[85], b'A' | b'Q' | b'g' | b'w')
}
fn label_limits(record: &Envelope<LabelOperation>) -> bool {
    let app = &record.operation.application;
    let value = &app.value;
    let meta = &value.metadata;
    bounded(&record.tenant_id, 256)
        && bounded(&record.idempotency_key, 512)
        && record
            .request_digest
            .as_ref()
            .is_none_or(|v| bounded(v, 64))
        && bounded(&value.tenant, 256)
        && bounded(&value.target.id, 256)
        && [
            &meta.workspace,
            &meta.owner,
            &meta.classification,
            &meta.source,
            &app.request_agent,
            &app.request_purpose,
            &app.request_workspace,
        ]
        .into_iter()
        .flatten()
        .all(|v| bounded(v, 256))
        && meta.labels.len() <= 32
        && meta
            .labels
            .iter()
            .all(|(k, v)| bounded(k, 128) && bounded(v, 256))
        && app.proof.len() <= 257
        && app.proof.iter().all(|v| bounded(v, 22_000))
        && app.proof.iter().map(String::len).sum::<usize>() <= 64 * 1024
        && app
            .constraints
            .targets
            .as_ref()
            .is_none_or(|v| v.len() <= 256 && v.iter().all(|x| bounded(&x.id, 256)))
        && [&app.constraints.sources, &app.constraints.classifications]
            .into_iter()
            .flatten()
            .all(|v| v.len() <= 32 && v.iter().all(|x| bounded(x, 256)))
        && record.audit.object_ids.len() == 1
        && record.audit.object_ids.iter().all(|v| bounded(v, 128))
        && bounded(&record.audit.subject, 256)
        && bounded(&record.audit.id, 512)
        && bounded(&record.audit.tenant_id, 256)
        && bounded(&record.audit.action, 64)
        && bounded(&record.audit.outcome, 32)
        && record.outbox.as_ref().is_none_or(|o| {
            bounded(&o.id, 512)
                && bounded(&o.tenant_id, 256)
                && bounded(&o.aggregate_id, 128)
                && bounded(&o.event_type, 64)
        })
}

fn envelope_limits<O>(wire: &Envelope<O>) -> bool {
    wire.tenant_id.len() <= 256
        && wire.idempotency_key.len() <= 512
        && wire.request_digest.as_ref().is_none_or(|d| d.len() <= 64)
        && wire.audit.id.len() <= 512
        && wire.audit.tenant_id.len() <= 256
        && wire.audit.subject.len() <= 256
        && wire.audit.object_ids.len() == 1
        && wire.audit.object_ids.iter().all(|s| s.len() <= 128)
        && wire.audit.action.len() <= 64
        && wire.audit.outcome.len() <= 32
        && wire.outbox.as_ref().is_none_or(|o| {
            o.id.len() <= 512
                && o.tenant_id.len() <= 256
                && o.aggregate_id.len() <= 128
                && o.event_type.len() <= 64
        })
}
fn resource_list_transformation_limits(value: &ResourceListTransformation) -> bool {
    value.original_values.len() <= MAX_HOOK_RESOURCE_LIST_VALUES
        && value
            .original_values
            .iter()
            .try_fold(0usize, |total, item| {
                if item.trim().is_empty() || item.len() > MAX_IDENTIFIER_BYTES {
                    return None;
                }
                total.checked_add(item.len())
            })
            .is_some_and(|total| total <= MAX_HOOK_RESOURCE_LIST_BYTES)
}
fn atomic_create_limits(wire: &Envelope<AtomicCreateOperation>) -> bool {
    let op = &wire.operation;
    let app = &op.application;
    let value = &app.value;
    let meta = &value.metadata;
    let event = &op.security_outbox;
    let kind_matches = matches!(
        (&op.object.payload, value.target.kind),
        (ResourcePayload::Resource { .. }, ObjectKind::Resource)
            | (ResourcePayload::Entity { .. }, ObjectKind::Entity)
            | (ResourcePayload::Artifact { .. }, ObjectKind::Artifact)
            | (ResourcePayload::Chunk { .. }, ObjectKind::Chunk)
    );
    wire.format_version
        == if app.resource_list_transformation.is_some() {
            6
        } else {
            2
        }
        && wire.commit_seq > 0
        && kind_matches
        && !op.object.deleted
        && op.object.version == 1
        && op.object.system_from == wire.commit_seq
        && op.object.system_to.is_none()
        && op.object.tenant_id == wire.tenant_id
        && value.format_version == 1
        && value.tenant == wire.tenant_id
        && value.target.id == op.object.id
        && value.object_version == 1
        && value.object_commit == wire.commit_seq
        && value.commit_seq == wire.commit_seq
        && value.revision == 1
        && !meta.denied
        && meta.owner.as_deref() == Some(app.request_subject.as_str())
        && meta.workspace == app.request_workspace
        && wire.audit.tenant_id == wire.tenant_id
        && wire.audit.subject == app.request_subject
        && wire.audit.commit_seq == wire.commit_seq
        && wire.audit.timestamp == wire.committed_at
        && wire.outbox.as_ref().is_some_and(|business| {
            business.tenant_id == wire.tenant_id
                && business.commit_seq == wire.commit_seq
                && business.created_at == wire.committed_at
                && business.id != event.id
        })
        && event.tenant_id == wire.tenant_id
        && event.commit_seq == wire.commit_seq
        && event.created_at == wire.committed_at
        && wire.tenant_id.len() <= 256
        && wire.idempotency_key.len() <= 512
        && wire.request_digest.as_ref().is_some_and(|d| {
            d.len() == 64
                && d.bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        })
        && wire.outbox.is_some()
        && wire.audit.object_ids.len() == 2
        && wire.audit.object_ids.iter().all(|s| s.len() <= 128)
        && wire.audit.id.len() <= 512
        && wire.audit.tenant_id.len() <= 256
        && wire.audit.subject.len() <= 256
        && wire.audit.action.len() <= 64
        && wire.audit.outcome.len() <= 32
        && [wire.outbox.as_ref(), Some(event)]
            .into_iter()
            .flatten()
            .all(|o| {
                o.id.len() <= 512
                    && o.tenant_id.len() <= 256
                    && o.aggregate_id.len() <= 128
                    && o.event_type.len() <= 64
            })
        && op.object.id.len() <= 256
        && op.object.tenant_id.len() <= 256
        && value.tenant.len() <= 256
        && value.target.id.len() <= 256
        && app.request_subject.len() <= 256
        && [
            &meta.workspace,
            &meta.owner,
            &meta.classification,
            &meta.source,
            &app.request_purpose,
            &app.request_workspace,
        ]
        .into_iter()
        .flatten()
        .all(|v| v.len() <= 256)
        && meta.labels.len() <= 32
        && meta
            .labels
            .iter()
            .all(|(k, v)| k.len() <= 128 && v.len() <= 256)
        && app.proof.len() <= 257
        && app.proof.iter().all(|v| v.len() <= 22_000)
        && app.proof.iter().map(String::len).sum::<usize>() <= 64 * 1024
        && app
            .resource_list_transformation
            .as_ref()
            .is_none_or(resource_list_transformation_limits)
}
fn authorized_resource_limits(wire: &Envelope<AuthorizedResourceOperation>) -> bool {
    let op = &wire.operation;
    let app = &op.authorization;
    let kind_matches = matches!(
        (&op.object.payload, app.target.kind),
        (ResourcePayload::Resource { .. }, ObjectKind::Resource)
            | (ResourcePayload::Entity { .. }, ObjectKind::Entity)
            | (ResourcePayload::Artifact { .. }, ObjectKind::Artifact)
            | (ResourcePayload::Chunk { .. }, ObjectKind::Chunk)
    );
    wire.format_version
        == if app.resource_list_transformation.is_some() {
            6
        } else {
            2
        }
        && (!op.object.deleted || app.resource_list_transformation.is_none())
        && wire.commit_seq > 0
        && kind_matches
        && op.object.tenant_id == wire.tenant_id
        && op.object.id == app.target.id
        && op.object.version == app.expected_object_version.saturating_add(1)
        && op.object.system_from == wire.commit_seq
        && op.object.system_to.is_none()
        && app.expected_object_version > 0
        && app.expected_object_commit > 0
        && app.expected_label_revision > 0
        && app.expected_label_commit > 0
        && app.predecessor.generation > 0
        && app.predecessor.commit_seq > 0
        && app.policy_generation > 0
        && app.identity_generation > 0
        && app.policy_digest != [0; 32]
        && app.context_digest != [0; 32]
        && wire.audit.tenant_id == wire.tenant_id
        && wire.audit.subject == app.request_subject
        && wire.audit.commit_seq == wire.commit_seq
        && wire.audit.timestamp == wire.committed_at
        && wire.audit.object_ids == [op.object.id.clone()]
        && wire.outbox.as_ref().is_some_and(|event| {
            event.tenant_id == wire.tenant_id
                && event.commit_seq == wire.commit_seq
                && event.created_at == wire.committed_at
                && event.aggregate_id == op.object.id
        })
        && envelope_limits(wire)
        && op.object.id.len() <= 256
        && op.object.tenant_id.len() <= 256
        && app.target.id.len() <= 256
        && app.request_subject.len() <= 256
        && [&app.request_purpose, &app.request_workspace]
            .into_iter()
            .flatten()
            .all(|value| value.len() <= 256)
        && app
            .request_reason
            .as_ref()
            .is_none_or(|value| value.len() <= 64 * 1024)
        && app.proof.len() <= 257
        && app.proof.iter().all(|value| value.len() <= 22_000)
        && app.proof.iter().map(String::len).sum::<usize>() <= 64 * 1024
        && app
            .resource_list_transformation
            .as_ref()
            .is_none_or(resource_list_transformation_limits)
}
fn policy_limits(p: &ObjectPolicyPublication) -> bool {
    p.document.len() <= cognivium_policy::MAXIMUM_POLICY_BYTES
        && p.digest.algorithm.len() <= 16
        && p.digest.value.len() <= 64
        && p.context_digest.algorithm.len() <= 16
        && p.context_digest.value.len() <= 64
        && [&p.request_agent, &p.request_purpose, &p.request_workspace]
            .into_iter()
            .flatten()
            .all(|s| s.len() <= 256)
}
impl DecodePlan {
    pub fn decode(self, payload: &[u8], owner: Option<MemoryReservation>) -> Result<DurableRecord> {
        let Some(required) = self.owned_bytes else {
            let record: DurableRecord = serde_json::from_slice(payload).map_err(|_| invalid())?;
            return record
                .supported_format_pair()
                .then_some(record)
                .ok_or_else(invalid);
        };
        let owner = owner
            .filter(|o| o.bytes() >= required)
            .ok_or_else(invalid)?;
        match self.format {
            Format::EncryptedRetentionRegister | Format::EncryptedRetentionPublish => {
                retention::decode(payload, self.format, owner)
            }
            Format::Policy => {
                let mut wire: Envelope<PolicyOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "publish_object_policy"
                    || wire.format_version != 1
                    || !envelope_limits(&wire)
                    || !policy_limits(&wire.operation.publication)
                {
                    return Err(invalid());
                }
                wire.operation.publication.decode_owner = Some(Arc::new(owner));
                Ok(
                    wire.record(|operation| IntegrationOperation::PublishObjectPolicy {
                        publication: operation.publication,
                    }),
                )
            }
            Format::Labels => {
                let mut wire: Envelope<LabelOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "update_object_labels" || !label_limits(&wire) {
                    return Err(invalid());
                }
                wire.operation.application.decode_owner = Some(Arc::new(owner));
                Ok(wire.record(|op| IntegrationOperation::UpdateObjectLabels {
                    application: op.application,
                }))
            }
            Format::Linked => {
                let mut wire: Envelope<LinkedOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "publish_linked_object_policy"
                    || !envelope_limits(&wire)
                    || !policy_limits(&wire.operation.publication.policy)
                {
                    return Err(invalid());
                }
                wire.operation.publication.decode_owner = Some(Arc::new(owner));
                Ok(
                    wire.record(|op| IntegrationOperation::PublishLinkedObjectPolicy {
                        publication: op.publication,
                    }),
                )
            }
            Format::Binding => {
                let mut wire: Envelope<BindingOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                let b = &wire.operation.binding;
                if wire.operation.kind.0 != "bind_object_security_anchor"
                    || !envelope_limits(&wire)
                    || b.authority.len() > 256
                    || b.context_digest.algorithm.len() > 16
                    || b.context_digest.value.len() > 64
                    || [&b.request_agent, &b.request_purpose, &b.request_workspace]
                        .into_iter()
                        .flatten()
                        .any(|s| s.len() > 256)
                {
                    return Err(invalid());
                }
                wire.operation.binding.decode_owner = Some(Arc::new(owner));
                Ok(
                    wire.record(|op| IntegrationOperation::BindObjectSecurityAnchor {
                        binding: op.binding,
                    }),
                )
            }
            Format::AtomicCreate => {
                let mut wire: Envelope<AtomicCreateOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "create_labeled_resource"
                    || !atomic_create_limits(&wire)
                {
                    return Err(invalid());
                }
                wire.operation.application.decode_owner = Some(Arc::new(owner));
                Ok(
                    wire.record(|op| IntegrationOperation::CreateLabeledResource {
                        object: op.object,
                        application: op.application,
                        security_outbox: op.security_outbox,
                    }),
                )
            }
            Format::AuthorizedResource => {
                let mut wire: Envelope<AuthorizedResourceOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "write_authorized_resource"
                    || !authorized_resource_limits(&wire)
                {
                    return Err(invalid());
                }
                wire.operation.authorization.decode_owner = Some(Arc::new(owner));
                Ok(
                    wire.record(|op| IntegrationOperation::WriteAuthorizedResource {
                        object: op.object,
                        authorization: op.authorization,
                    }),
                )
            }
            Format::HookRule => {
                let wire: Envelope<HookRuleOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                let change = &wire.operation.change;
                if wire.operation.kind.0 != "publish_hook_rule"
                    || wire.format_version != 3
                    || wire.hook_stamp.is_some()
                    || !envelope_limits(&wire)
                    || change.document.len() > cognivium_hook_ir::MAX_RULE_BYTES
                    || change.signature_base64.len() != 86
                    || change.key_id.len() > cognivium_hook_ir::MAX_KEY_ID_BYTES
                {
                    return Err(invalid());
                }
                Ok(wire.record(|op| IntegrationOperation::PublishHookRule { change: op.change }))
            }
            Format::HookTrust => {
                let wire: Envelope<HookTrustOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                let change = &wire.operation.change;
                let digest_is_canonical = wire.request_digest.as_ref().is_some_and(|digest| {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                });
                if wire.operation.kind.0 != "rotate_hook_trust"
                    || wire.format_version != 14
                    || wire.hook_stamp.is_some()
                    || wire.audit.hook.is_some()
                    || !digest_is_canonical
                    || !envelope_limits(&wire)
                    || wire
                        .outbox
                        .as_ref()
                        .is_none_or(|outbox| outbox.hook.is_some())
                    || change.document.is_empty()
                    || change.document.len() > cognivium_hook_ir::MAX_TRUST_TRANSITION_BYTES
                    || !canonical_ed25519_signature_base64(&change.previous_signature_base64)
                    || !canonical_ed25519_signature_base64(&change.next_signature_base64)
                {
                    return Err(invalid());
                }
                Ok(wire.record(|op| IntegrationOperation::RotateHookTrust { change: op.change }))
            }
            Format::QueryAudit => {
                let wire: Envelope<QueryAuditOperation> =
                    serde_json::from_slice(payload).map_err(|_| invalid())?;
                if wire.operation.kind.0 != "record_query_audit"
                    || wire.format_version != 4
                    || wire.tenant_id.len() > 256
                    || wire.idempotency_key.len() > 96
                    || wire.audit.tenant_id.len() > 256
                    || wire.audit.subject.len() > 512
                    || wire.audit.id.len() > 256
                    || !wire.audit.object_ids.is_empty()
                    || wire.outbox.is_some()
                {
                    return Err(invalid());
                }
                Ok(wire.record(|op| IntegrationOperation::RecordQueryAudit { page: op.page }))
            }
            Format::Legacy => Err(invalid()),
        }
    }
}
pub(crate) fn decode_with(
    payload: &[u8],
    reserve: impl FnOnce(usize) -> cognivium_common::Result<MemoryReservation>,
) -> Result<DurableRecord> {
    let header_owner = reserve(HEADER_OWNER_BYTES).map_err(crate::wal::map_error)?;
    let (plan, owner) = prepare_decode(payload, header_owner)?;
    plan.decode(payload, Some(owner))
}
