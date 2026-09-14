//! Commits a registry-verified physical proof against an unchanged authority head.

use cognivium_common::Deadline;
use cognivium_deletion_api::{
    DeletionDomain, DeletionProofReceipt, DeletionProofRequest, DeletionRecord,
    VerifiedDeletionProof, acknowledge_domain, validate_deletion_id,
};
use cognivium_storage_api::{SnapshotReader, StorageEngine};
use cognivium_types::{CommitSeq, ProviderId, TenantId};

use super::format;
use super::selector::DeletionScheduleCandidate;
use crate::engine::persistence::{resource_error, storage_error};
use crate::engine::{Database, Error, Result, lock_error};
use crate::model::{DeletionRevisionApplication, IntegrationOperation, ManagedWriteResponse};

#[derive(Debug, Clone)]
pub struct DeletionReconcileRequest {
    pub domain: DeletionDomain,
    pub provider_id: ProviderId,
    pub deadline_ms: u64,
    pub max_candidates: u64,
    pub max_logical_read_bytes: u64,
    pub max_backend_read_calls: u64,
}

#[derive(Debug, Clone)]
pub struct DeletionReconcileReceipt {
    pub response: ManagedWriteResponse,
    pub provider: DeletionProofReceipt,
}

impl Database {
    /// Runs one registered physical proof provider against a fixed durable
    /// authority snapshot, then commits only if that head is still current.
    pub fn reconcile_deletion_domain(
        &self,
        tenant: &str,
        deletion_id: &str,
        request: &DeletionReconcileRequest,
    ) -> Result<DeletionReconcileReceipt> {
        TenantId::parse(tenant).map_err(resource_error)?;
        validate_deletion_id(deletion_id).map_err(resource_error)?;
        validate_request(request)?;
        let deadline = Deadline::after(std::time::Duration::from_millis(request.deadline_ms));
        let (head, previous) = {
            let _commit_guard = self.lock_commit()?;
            let head = self.state.read().map_err(lock_error)?.commit_seq;
            if self.storage.head().map_err(storage_error)?.0 != head {
                return Err(Error::Conflict(
                    "deletion proof authority requires recovery".into(),
                ));
            }
            let snapshot = self
                .storage
                .snapshot(CommitSeq(head))
                .map_err(storage_error)?;
            let previous = read_previous(snapshot.as_ref(), tenant, deletion_id)?;
            (head, previous)
        };
        let verified = self
            .deletion_proofs
            .verify(
                request.domain,
                &request.provider_id,
                &DeletionProofRequest {
                    record: &previous,
                    authority_head: head,
                    deadline,
                    max_candidates: request.max_candidates,
                    max_logical_read_bytes: request.max_logical_read_bytes,
                    max_backend_read_calls: request.max_backend_read_calls,
                },
            )
            .map_err(provider_error)?;
        self.commit_verified_deletion_proof(tenant, verified)
    }

    /// Worker-only reconcile boundary that treats one fixed-head selector
    /// candidate as an expiring capability.
    pub(super) fn reconcile_deletion_candidate(
        &self,
        candidate: &DeletionScheduleCandidate,
        authority_head: u64,
        request: &DeletionReconcileRequest,
    ) -> Result<DeletionReconcileReceipt> {
        if request.domain != candidate.domain {
            return Err(Error::InvalidInput(
                "deletion worker provider domain differs from its candidate".into(),
            ));
        }
        validate_request(request)?;
        let deadline = Deadline::after(std::time::Duration::from_millis(request.deadline_ms));
        let previous = {
            let _commit_guard = self.lock_commit()?;
            let head = self.state.read().map_err(lock_error)?.commit_seq;
            if head != authority_head || self.storage.head().map_err(storage_error)?.0 != head {
                return Err(Error::Conflict(
                    "deletion worker candidate authority head changed".into(),
                ));
            }
            let snapshot = self
                .storage
                .snapshot(CommitSeq(head))
                .map_err(storage_error)?;
            let previous = read_previous(
                snapshot.as_ref(),
                &candidate.tenant_id,
                &candidate.deletion_id,
            )?;
            if previous.intent.source_commit_seq != candidate.source_commit_seq
                || previous.revision != candidate.expected_revision
                || previous.revision_commit_seq != candidate.expected_revision_commit_seq
            {
                return Err(Error::Conflict(
                    "deletion worker candidate ledger predecessor changed".into(),
                ));
            }
            previous
        };
        let verified = self
            .deletion_proofs
            .verify(
                request.domain,
                &request.provider_id,
                &DeletionProofRequest {
                    record: &previous,
                    authority_head,
                    deadline,
                    max_candidates: request.max_candidates,
                    max_logical_read_bytes: request.max_logical_read_bytes,
                    max_backend_read_calls: request.max_backend_read_calls,
                },
            )
            .map_err(provider_error)?;
        self.commit_verified_deletion_proof(&candidate.tenant_id, verified)
    }

    /// Internal-only commit boundary. A provider performs bounded I/O before
    /// this call; the token's fixed head then acts as an optimistic fence.
    fn commit_verified_deletion_proof(
        &self,
        tenant: &str,
        verified: VerifiedDeletionProof,
    ) -> Result<DeletionReconcileReceipt> {
        TenantId::parse(tenant).map_err(resource_error)?;
        let _commit_guard = self.lock_commit()?;
        let head = self.state.read().map_err(lock_error)?.commit_seq;
        if verified.authority_head() != head
            || self.storage.head().map_err(storage_error)?.0 != head
        {
            return Err(Error::Conflict(
                "deletion proof authority head changed before commit".into(),
            ));
        }
        let snapshot = self
            .storage
            .snapshot(CommitSeq(head))
            .map_err(storage_error)?;
        let previous = read_previous(snapshot.as_ref(), tenant, verified.deletion_id())?;
        let next_commit = head
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let (application, provider) = plan_revision(&previous, next_commit, verified)?;
        let deletion_id = application.record.deletion_id.clone();
        let revision = application.record.revision;
        let idempotency_key = format!(
            "system:deletion-reconcile:{}:{}:{}",
            application.record.intent.source_commit_seq,
            application.expected_revision,
            application.record.intent.targets.digest.value
        );
        let response = self.commit_integration(
            tenant,
            &idempotency_key,
            IntegrationOperation::ApplyDeletionRevision {
                application: Box::new(application),
            },
            "deletion.reconcile",
            "deletion.domain_acknowledged",
            &deletion_id,
            revision,
        )?;
        if response.commit_seq != next_commit {
            return Err(Error::Corruption {
                offset: 0,
                reason: "deletion revision committed at an unexpected sequence".into(),
            });
        }
        Ok(DeletionReconcileReceipt { response, provider })
    }
}

fn validate_request(request: &DeletionReconcileRequest) -> Result<()> {
    if request.deadline_ms == 0
        || request.deadline_ms > 300_000
        || !request.domain.is_physical()
        || request.max_candidates == 0
        || request.max_logical_read_bytes == 0
        || request.max_backend_read_calls == 0
    {
        return Err(Error::InvalidInput(
            "deletion reconcile domain, deadline, and work limits must be valid and bounded".into(),
        ));
    }
    Ok(())
}

fn provider_error(error: cognivium_common::StableError) -> Error {
    match error.code.as_str() {
        "DEADLINE_EXCEEDED" => Error::DeadlineExceeded,
        "DELETION_PROVIDER_UNAVAILABLE" => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        "INVALID_DELETION_PROVIDER_EVIDENCE" | "INVALID_DELETION_PROVIDER" => Error::Corruption {
            offset: 0,
            reason: format!("deletion proof provider {}: {}", error.code, error.message),
        },
        _ if error.retryable => Error::Backpressure {
            code: error.code,
            message: error.message,
        },
        _ => resource_error(error),
    }
}

pub(super) fn read_previous(
    snapshot: &dyn SnapshotReader,
    tenant: &str,
    deletion_id: &str,
) -> Result<DeletionRecord> {
    let row = snapshot
        .get_row(&format::key(tenant, deletion_id))
        .map_err(storage_error)?
        .ok_or(Error::NotFound)?;
    format::decode(&row, tenant, deletion_id)
}

fn plan_revision(
    previous: &DeletionRecord,
    revision_commit_seq: u64,
    verified: VerifiedDeletionProof,
) -> Result<(DeletionRevisionApplication, DeletionProofReceipt)> {
    if verified.deletion_id() != previous.deletion_id
        || verified.target_digest() != &previous.intent.targets.digest
        || verified.authority_head().checked_add(1) != Some(revision_commit_seq)
    {
        return Err(Error::Conflict(
            "verified deletion proof does not match the current ledger head".into(),
        ));
    }
    let expected_revision = previous.revision;
    let expected_revision_commit_seq = previous.revision_commit_seq;
    let domain = verified.domain();
    let provider = verified.receipt();
    let next = acknowledge_domain(previous, revision_commit_seq, domain, verified.into_proof())
        .map_err(resource_error)?;
    Ok((
        DeletionRevisionApplication {
            expected_revision,
            expected_revision_commit_seq,
            record: next,
        },
        provider,
    ))
}
