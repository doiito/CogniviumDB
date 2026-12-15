//! One actual publication plan funds its record and compensating artifact owner.
use std::sync::Arc;

use cognivium_common::{Deadline, MemoryReservation, SharedMemoryBudget};
use cognivium_index_artifact_local::{
    EncryptedArtifactPublicationReceipt, EncryptedLocalArtifactStore,
    PreparedEncryptedArtifactPublication,
};
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use cognivium_types::CommitSeq;

use crate::engine::{Error, Result, State};
use crate::model::{
    AuditEvent, DurableRecord, IntegrationOperation, IntegrationRecord, OutboxEvent,
};

mod metadata;

pub(in crate::engine) struct PublicationIdentity<'a> {
    pub tenant: &'a str,
    pub subject: &'a str,
    pub key: &'a str,
    pub digest: &'a str,
    pub source_head: u64,
    pub deadline: Deadline,
}

struct Charge {
    account: SharedMemoryBudget,
    _memory: MemoryReservation,
}

#[derive(Clone)]
pub(in crate::engine) struct RetentionPublicationPlanning(Arc<Charge>);

pub(in crate::engine) struct OwnedRetentionPublicationRecord {
    pub record: DurableRecord,
    pub planning: RetentionPublicationPlanning,
}

pub(in crate::engine) struct PlannedRetentionPublication<'a> {
    artifact: Option<PreparedEncryptedArtifactPublication<'a>>,
    // Cleanup must finish before the last original plan charge is released.
    planning: RetentionPublicationPlanning,
}

impl RetentionPublicationPlanning {
    pub(in crate::engine) fn account(&self) -> &SharedMemoryBudget {
        &self.0.account
    }
}

impl OwnedRetentionPublicationRecord {
    pub(in crate::engine) fn validate_fee(&self) -> Result<()> {
        let DurableRecord::Integration(record) = &self.record else {
            return Err(invalid("Retention record domain changed"));
        };
        let identity = PublicationIdentity {
            subject: &record.audit.subject,
            tenant: &record.tenant_id,
            key: &record.idempotency_key,
            digest: record
                .request_digest
                .as_deref()
                .ok_or_else(|| invalid("Retention request digest missing"))?,
            source_head: record
                .commit_seq
                .checked_sub(1)
                .ok_or_else(|| invalid("Retention commit sequence is zero"))?,
            deadline: Deadline::unbounded(),
        };
        if metadata::bytes(generation(&self.record)?, &identity)? > self.planning.0._memory.bytes()
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_RETENTION_METADATA_MEMORY".into(),
                message: "Retention record exceeds its original metadata fee".into(),
            });
        }
        Ok(())
    }
}

/// Invoke outside Engine. Every clone below is prepaid from the actual account.
pub(in crate::engine) fn admit<'a>(
    source: &EncryptedLocalArtifactStore,
    artifact: &mut Option<PreparedEncryptedArtifactPublication<'a>>,
    generation: &RetentionGenerationRecord,
    memory: &SharedMemoryBudget,
    identity: PublicationIdentity<'_>,
) -> Result<(
    OwnedRetentionPublicationRecord,
    PlannedRetentionPublication<'a>,
)> {
    identity
        .deadline
        .check()
        .map_err(|_| Error::DeadlineExceeded)?;
    crate::engine::resources::validate_integration_identity(identity.tenant, identity.key)?;
    if identity.tenant != "system"
        || identity.subject.is_empty()
        || identity.subject.len() > 128
        || identity.subject.trim() != identity.subject
        || identity.subject.bytes().any(|b| b.is_ascii_control())
        || identity.digest.len() != 64
        || !identity
            .digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error::InvalidInput(
            "Retention publication requires system and a canonical request digest".into(),
        ));
    }
    let original = artifact
        .as_ref()
        .ok_or_else(|| invalid("missing real publication"))?;
    original
        .require_original_store(source)
        .map_err(super::runtime_error)?;
    let charge = memory
        .reserve(metadata::bytes(generation, &identity)?)
        .map_err(super::runtime_error)?;
    generation
        .validate_for_open(RetentionOpenState::Ready, CommitSeq(identity.source_head))
        .map_err(super::runtime_error)?;
    validate_receipt(generation, original.receipt())?;
    let seq = identity
        .source_head
        .checked_add(1)
        .ok_or_else(|| invalid("commit sequence exhausted"))?;
    let planning = RetentionPublicationPlanning(Arc::new(Charge {
        account: memory.clone(),
        _memory: charge,
    }));
    let operation = IntegrationOperation::PublishRetentionGeneration {
        generation: generation.clone(),
    };
    let timestamp = crate::engine::now_millis();
    let object = format!(
        "retention-generation:{}",
        generation.descriptor.generation.0
    );
    let record = DurableRecord::Integration(Box::new(IntegrationRecord {
        decoded_memory: None,
        format_version: if operation.requires_encrypted_retention_record_format() {
            crate::model::ENCRYPTED_RETENTION_RECORD_FORMAT
        } else {
            return Err(invalid("publication requires a Some binding"));
        },
        commit_seq: seq,
        committed_at: timestamp,
        tenant_id: identity.tenant.to_owned(),
        idempotency_key: identity.key.to_owned(),
        request_digest: Some(identity.digest.to_owned()),
        hook_stamp: None,
        operation,
        audit: AuditEvent {
            id: crate::engine::resource_id(identity.tenant, "audit"),
            tenant_id: identity.tenant.to_owned(),
            action: "retention.generation.build".into(),
            subject: identity.subject.to_owned(),
            object_ids: vec![object.clone()],
            outcome: "committed".into(),
            timestamp,
            commit_seq: seq,
            hook: None,
        },
        outbox: Some(OutboxEvent {
            id: crate::engine::resource_id(identity.tenant, "outbox"),
            tenant_id: identity.tenant.to_owned(),
            event_type: "retention.generation.ready".into(),
            aggregate_id: object,
            commit_seq: seq,
            created_at: timestamp,
            hook: None,
        }),
    }));
    identity
        .deadline
        .check()
        .map_err(|_| Error::DeadlineExceeded)?;
    Ok((
        OwnedRetentionPublicationRecord {
            record,
            planning: planning.clone(),
        },
        PlannedRetentionPublication {
            artifact: artifact.take(),
            planning,
        },
    ))
}

impl PlannedRetentionPublication<'_> {
    pub(in crate::engine) fn validate_original(
        &self,
        original: &RetentionPublicationPlanning,
        source: &EncryptedLocalArtifactStore,
    ) -> Result<()> {
        if !Arc::ptr_eq(&self.planning.0, &original.0) {
            return Err(invalid("publication lost its original Retention plan"));
        }
        self.artifact
            .as_ref()
            .ok_or_else(|| invalid("publication already handed off"))?
            .require_original_store(source)
            .map_err(super::runtime_error)
    }

    pub(in crate::engine) fn receipt(&self) -> &EncryptedArtifactPublicationReceipt {
        self.artifact
            .as_ref()
            .expect("original uncommitted publication")
            .receipt()
    }

    pub(in crate::engine) fn begin_catalog_commit(&mut self) {
        if let Some(artifact) = self.artifact.take() {
            artifact.begin_catalog_commit();
        }
    }

    pub(in crate::engine) fn quarantine(&mut self) -> Result<()> {
        if let Some(artifact) = self.artifact.take() {
            artifact
                .quarantine("Retention publication refused before original WAL")
                .map_err(super::runtime_error)?;
        }
        Ok(())
    }
}

pub(in crate::engine) fn generation(record: &DurableRecord) -> Result<&RetentionGenerationRecord> {
    match record {
        DurableRecord::Integration(record) if record.supported_format_pair() => {
            match &record.operation {
                IntegrationOperation::PublishRetentionGeneration { generation }
                    if record
                        .operation
                        .requires_encrypted_retention_record_format() =>
                {
                    Ok(generation)
                }
                _ => Err(invalid(
                    "Retention ticket requires a native Ready Some operation",
                )),
            }
        }
        _ => Err(invalid(
            "Retention ticket requires an actual Some15 Integration record",
        )),
    }
}

pub(in crate::engine) fn validate_receipt(
    generation: &RetentionGenerationRecord,
    receipt: &EncryptedArtifactPublicationReceipt,
) -> Result<()> {
    let binding = generation
        .artifact
        .as_ref()
        .ok_or_else(|| invalid("missing artifact binding"))?;
    let encryption = binding
        .encryption
        .as_ref()
        .ok_or_else(|| invalid("plaintext publication refused"))?;
    let body = receipt.logical_body();
    let seed = &body.seed;
    if encryption.format_version != 1
        || &encryption.encrypted_manifest_digest != receipt.encrypted_manifest_digest()
        || &binding.manifest_digest != receipt.logical_manifest_digest()
        || binding.total_bytes != body.total_bytes
        || seed.key.index_id.as_str() != super::RETENTION_ARTIFACT_INDEX_ID
        || seed.key.generation != generation.descriptor.generation
        || seed.provider != generation.descriptor.provider
        || seed.format.major != generation.descriptor.format.major
        || seed.format.minor != generation.descriptor.format.minor
        || seed.descriptor_digest != generation.descriptor.canonical_digest()
        || seed.config_digest != generation.descriptor.config_digest
        || seed.watermark.base_seq != generation.target_seq
        || seed.watermark.delta_seq != generation.target_seq
    {
        return Err(invalid(
            "Retention record differs from its actual encrypted publication receipt",
        ));
    }
    Ok(())
}

pub(in crate::engine) fn catalog_owns(
    state: &State,
    receipt: &EncryptedArtifactPublicationReceipt,
) -> Result<bool> {
    let key = &receipt.logical_body().seed.key;
    if key.index_id.as_str() != super::RETENTION_ARTIFACT_INDEX_ID {
        return Ok(false);
    }
    state
        .catalog
        .retention_catalog
        .owns_encrypted_artifact(
            key.generation,
            receipt.logical_manifest_digest(),
            receipt.encrypted_manifest_digest(),
        )
        .map_err(super::runtime_error)
}

fn invalid(message: &str) -> Error {
    Error::Conflict(message.into())
}
