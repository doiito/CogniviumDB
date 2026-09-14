//! Durable legal-hold establishment and release against exact ledger revisions.

use std::fmt;

use cognivium_common::Digest;
use cognivium_deletion_api::{establish_hold, release_hold, validate_deletion_id};
use cognivium_storage_api::StorageEngine;
use cognivium_types::{CommitSeq, TenantId};
use serde::{Deserialize, Serialize};

use super::reconcile::read_previous;
use crate::engine::persistence::{resource_error, storage_error};
use crate::engine::{Database, Error, Result, lock_error};
use crate::model::{IntegrationOperation, ManagedWriteResponse};

const MAX_REASON_BYTES: usize = 16 * 1_024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletionHoldRequest {
    pub source: String,
    pub reason: String,
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
}

impl fmt::Debug for DeletionHoldRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DeletionHoldRequest")
            .field("source", &self.source)
            .field("reason", &"[REDACTED]")
            .field("expected_revision", &self.expected_revision)
            .field(
                "expected_revision_commit_seq",
                &self.expected_revision_commit_seq,
            )
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeletionHoldReleaseRequest {
    pub expected_revision: u64,
    pub expected_revision_commit_seq: u64,
}

#[derive(Debug, Clone)]
pub struct DeletionGovernanceApproval {
    pub initiator: String,
    pub approver: String,
    pub policy_generation: u64,
    pub context_digest: Digest,
}

impl Database {
    pub fn establish_deletion_hold(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldRequest,
    ) -> Result<ManagedWriteResponse> {
        self.establish_deletion_hold_inner(tenant, deletion_id, request, None)
    }

    pub fn establish_deletion_hold_approved(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldRequest,
        approval: &DeletionGovernanceApproval,
    ) -> Result<ManagedWriteResponse> {
        validate_approval(approval)?;
        self.establish_deletion_hold_inner(tenant, deletion_id, request, Some(approval))
    }

    fn establish_deletion_hold_inner(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldRequest,
        approval: Option<&DeletionGovernanceApproval>,
    ) -> Result<ManagedWriteResponse> {
        validate_identity(tenant, deletion_id)?;
        if request.source.is_empty()
            || request.source.trim() != request.source
            || request.source.len() > 256
            || request.reason.trim().is_empty()
            || request.reason.len() > MAX_REASON_BYTES
            || request.expected_revision == 0
            || request.expected_revision_commit_seq == 0
        {
            return Err(Error::InvalidInput(
                "deletion hold source, reason, and expected revision must be valid and bounded"
                    .into(),
            ));
        }
        let reason_digest = Digest::blake3(request.reason.as_bytes());
        let request_digest = hold_request_digest(
            deletion_id,
            request.expected_revision,
            request.expected_revision_commit_seq,
            Some(&request.source),
            Some(&reason_digest),
            approval.map(|value| &value.context_digest),
        );
        let idempotency_key = format!("system:deletion-hold-establish:{request_digest}");
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, &idempotency_key)? {
            return Ok(response);
        }
        let (head, previous) = self.fixed_record(tenant, deletion_id)?;
        require_predecessor(
            &previous,
            request.expected_revision,
            request.expected_revision_commit_seq,
        )?;
        let next_commit = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let next = establish_hold(
            &previous,
            next_commit,
            request.source.clone(),
            reason_digest,
        )
        .map_err(resource_error)?;
        let revision = next.revision;
        self.commit_hold_revision(
            tenant,
            idempotency_key,
            previous,
            next,
            "deletion.hold.establish",
            "deletion.hold_established",
            revision,
            next_commit,
            audit_subject(tenant, approval).as_str(),
        )
    }

    pub fn release_deletion_hold(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldReleaseRequest,
    ) -> Result<ManagedWriteResponse> {
        self.release_deletion_hold_inner(tenant, deletion_id, request, None)
    }

    pub fn release_deletion_hold_approved(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldReleaseRequest,
        approval: &DeletionGovernanceApproval,
    ) -> Result<ManagedWriteResponse> {
        validate_approval(approval)?;
        self.release_deletion_hold_inner(tenant, deletion_id, request, Some(approval))
    }

    fn release_deletion_hold_inner(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionHoldReleaseRequest,
        approval: Option<&DeletionGovernanceApproval>,
    ) -> Result<ManagedWriteResponse> {
        validate_identity(tenant, deletion_id)?;
        if request.expected_revision == 0 || request.expected_revision_commit_seq == 0 {
            return Err(Error::InvalidInput(
                "deletion hold expected revision must be nonzero".into(),
            ));
        }
        let request_digest = hold_request_digest(
            deletion_id,
            request.expected_revision,
            request.expected_revision_commit_seq,
            None,
            None,
            approval.map(|value| &value.context_digest),
        );
        let idempotency_key = format!("system:deletion-hold-release:{request_digest}");
        let _commit_guard = self.lock_commit()?;
        if let Some(response) = self.integration_replay(tenant, &idempotency_key)? {
            return Ok(response);
        }
        let (head, previous) = self.fixed_record(tenant, deletion_id)?;
        require_predecessor(
            &previous,
            request.expected_revision,
            request.expected_revision_commit_seq,
        )?;
        let next_commit = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let next = release_hold(&previous, next_commit).map_err(resource_error)?;
        let revision = next.revision;
        self.commit_hold_revision(
            tenant,
            idempotency_key,
            previous,
            next,
            "deletion.hold.release",
            "deletion.hold_released",
            revision,
            next_commit,
            audit_subject(tenant, approval).as_str(),
        )
    }

    fn fixed_record(
        &self,
        tenant: &str,
        deletion_id: &str,
    ) -> Result<(u64, cognivium_deletion_api::DeletionRecord)> {
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        if self.storage.head().map_err(storage_error)?.0 != head {
            return Err(Error::Conflict(
                "deletion hold authority requires recovery".into(),
            ));
        }
        let snapshot = self
            .storage
            .snapshot(CommitSeq(head))
            .map_err(storage_error)?;
        Ok((head, read_previous(snapshot.as_ref(), tenant, deletion_id)?))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_hold_revision(
        &self,
        tenant: &str,
        idempotency_key: String,
        previous: cognivium_deletion_api::DeletionRecord,
        next: cognivium_deletion_api::DeletionRecord,
        action: &str,
        event_type: &str,
        revision: u64,
        expected_commit: u64,
        audit_subject: &str,
    ) -> Result<ManagedWriteResponse> {
        let deletion_id = next.deletion_id.clone();
        let response = self.commit_integration_as(
            tenant,
            &idempotency_key,
            IntegrationOperation::ApplyDeletionRevision {
                application: Box::new(crate::model::DeletionRevisionApplication {
                    expected_revision: previous.revision,
                    expected_revision_commit_seq: previous.revision_commit_seq,
                    record: next,
                }),
            },
            action,
            event_type,
            &deletion_id,
            revision,
            audit_subject,
        )?;
        if response.commit_seq != expected_commit {
            return Err(Error::Corruption {
                offset: 0,
                reason: "deletion hold revision committed at an unexpected sequence".into(),
            });
        }
        Ok(response)
    }
}

fn validate_identity(tenant: &str, deletion_id: &str) -> Result<()> {
    TenantId::parse(tenant).map_err(resource_error)?;
    validate_deletion_id(deletion_id).map_err(resource_error)
}

fn require_predecessor(
    previous: &cognivium_deletion_api::DeletionRecord,
    expected_revision: u64,
    expected_commit: u64,
) -> Result<()> {
    if previous.revision != expected_revision || previous.revision_commit_seq != expected_commit {
        return Err(Error::Conflict(
            "deletion hold optimistic predecessor changed".into(),
        ));
    }
    Ok(())
}

fn hold_request_digest(
    deletion_id: &str,
    revision: u64,
    revision_commit: u64,
    source: Option<&str>,
    reason: Option<&Digest>,
    approval: Option<&Digest>,
) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"cognivium.deletion.hold.request.v1\0");
    hash_field(&mut hasher, deletion_id.as_bytes());
    hasher.update(&revision.to_le_bytes());
    hasher.update(&revision_commit.to_le_bytes());
    hash_field(&mut hasher, source.unwrap_or_default().as_bytes());
    hash_field(
        &mut hasher,
        reason.map_or(&[][..], |digest| digest.value.as_bytes()),
    );
    hash_field(
        &mut hasher,
        approval.map_or(&[][..], |digest| digest.value.as_bytes()),
    );
    hasher.finalize().to_hex().to_string()
}

fn validate_approval(approval: &DeletionGovernanceApproval) -> Result<()> {
    if approval.initiator.trim() != approval.initiator
        || approval.approver.trim() != approval.approver
        || approval.initiator.is_empty()
        || approval.approver.is_empty()
        || approval.initiator == approval.approver
        || approval.initiator.len() > 128
        || approval.approver.len() > 128
        || approval.policy_generation == 0
        || approval.context_digest.algorithm != "blake3"
        || approval.context_digest.value.len() != 64
        || !approval
            .context_digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(Error::Forbidden);
    }
    Ok(())
}

fn audit_subject(tenant: &str, approval: Option<&DeletionGovernanceApproval>) -> String {
    approval.map_or_else(
        || tenant.to_owned(),
        |approval| format!("{}+{}", approval.initiator, approval.approver),
    )
}

fn hash_field(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(&(value.len() as u64).to_le_bytes());
    hasher.update(value);
}
