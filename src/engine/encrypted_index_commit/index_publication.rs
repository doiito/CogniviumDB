//! An owned publication ticket and the complete irreversible handoff fence.
use super::index_plan::OwnedIndexRecord;
use super::*;
use crate::engine::indexes::encrypted_build::{PlannedPublication, PublicationPlanning};
use std::marker::PhantomData;
#[cfg(test)]
mod replay_probe;

pub(in crate::engine) struct IndexPublicationContract;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum PublicationFault {
    None,
    #[cfg(test)]
    WrongOperation,
    #[cfg(test)]
    WrongReceipt,
    #[cfg(test)]
    AfterArtifactHandoff,
    #[cfg(test)]
    AfterWalAppend,
    #[cfg(test)]
    AfterStateApply,
    #[cfg(test)]
    MissingRotationAuthority,
    #[cfg(test)]
    UnwindAfterArtifactHandoff,
    #[cfg(test)]
    UnwindAfterStateApply,
    #[cfg(test)]
    ReplayOriginalTicket,
}

impl PublicationFault {
    fn durable_fault(self) -> CommitFault {
        #[cfg(test)]
        match self {
            Self::AfterWalAppend => CommitFault::AfterWalAppend,
            Self::AfterStateApply => CommitFault::AfterStateApply,
            _ => CommitFault::None,
        }
        #[cfg(not(test))]
        {
            let _ = self;
            CommitFault::None
        }
    }
}
pub(in crate::engine) type PreparedIndexPublicationCommit = PreparedCommit<
    IndexPublicationContract,
    Option<Deadline>,
    IndexCommitOwner<PublicationPlanning>,
>;

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_index_publication_commit(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        publication: &PlannedPublication<'_>,
        record: DurableRecord,
        envelope: IndexCommitEnvelope,
    ) -> Result<PreparedIndexPublicationCommit> {
        let owned = envelope.bind(record, publication.planning());
        owned.validate_envelope()?;
        publication.validate_original(&owned.owner.native)?;
        if !owned.account().shares_account(owned.owner.native.account()) {
            return Err(Error::Conflict(
                "publication envelope changed the original account".into(),
            ));
        }
        let integration = integration_record(&owned.record)?;
        let mut admission = self.prepare_record(
            wal,
            storage,
            state,
            owned.account(),
            &owned.record,
            |integration| validate_publication(state, integration, publication),
        )?;
        // Runtime must capture and prepare any real rotation before final entry.
        admission.wal_append = WalAppend::Local {
            ready: None,
            deadline: None,
        };
        let tenant = integration.tenant_id.clone();
        let idempotency_key = integration.idempotency_key.clone();
        let OwnedIndexRecord { record, owner } = owned;
        Ok(PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            deadline: None,
            _contract: PhantomData,
            _planning: owner,
        })
    }

    /// Called only under the same Catalog/Engine guard that established replay.
    /// An unreadable Catalog leaves the candidate to authenticated recovery;
    /// attempting a blind quarantine could destroy a committed physical binding.
    pub(in crate::engine) fn resolve_index_publication_replay(
        &mut self,
        state: &State,
        publication: &mut PlannedPublication<'_>,
    ) -> Result<()> {
        match publication.catalog_owns_publication(state) {
            Ok(true) => publication.begin_catalog_commit(),
            Ok(false) => {}
            Err(error) => {
                publication.begin_catalog_commit();
                return Err(self.fence(
                    "ENCRYPTED_INDEX_REPLAY_OWNERSHIP",
                    format!("cached publication ownership requires authenticated reopen: {error}"),
                ));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_index_publication_ticket(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        publication: &mut PlannedPublication<'_>,
        prepared: PreparedIndexPublicationCommit,
        fault: PublicationFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let (tenant, key, digest) = prepared.index_request_identity()?;
        if let Some(response) = self.replay_for_request(state, tenant, key, digest)? {
            self.resolve_index_publication_replay(state, publication)?;
            return Ok(response);
        }
        publication.validate_original(&prepared._planning.native)?;
        let expected = prepared.original_head();
        if !prepared.original_index_account().shares_account(memory)
            || !prepared._planning.native.account().shares_account(memory)
            || state.commit_seq != expected
            || wal.head() != expected
            || storage.head().map_err(storage_error)?.0 != expected
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_INDEX_COMMIT_STALE".into(),
                message: "Index publication original account or commit parent changed".into(),
            });
        }
        validate_publication(state, integration_record(&prepared.record)?, publication)?;
        if !matches!(prepared.admission.storage, PreparedStorage::Admitted(_)) {
            return Err(Error::Conflict(
                "publication storage remains detached before handoff".into(),
            ));
        }
        if !matches!(prepared.admission.wal_append, WalAppend::Local { .. }) {
            return Err(Error::Conflict(
                "publication requires its original prepared WAL path".into(),
            ));
        }
        // Original data and fees remain alive through every durable consumer,
        // active synchronization, response construction and unwinding boundary.
        let _planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        #[cfg(test)]
        let admission = if fault == PublicationFault::MissingRotationAuthority {
            let mut admission = admission;
            admission.wal_append = WalAppend::Local {
                ready: None,
                deadline: None,
            };
            admission
        } else {
            admission
        };
        let commit_seq = admission.commit_seq;
        let mut boundary = PublicationBoundary {
            owner: self,
            armed: true,
        };
        publication.begin_catalog_commit();
        let result = (|| {
            #[cfg(test)]
            if fault == PublicationFault::AfterArtifactHandoff {
                return Err(boundary.owner.fence(
                    "ENCRYPTED_INDEX_WAL_BOUNDARY",
                    "injected failure after publication artifact handoff",
                ));
            }
            #[cfg(test)]
            if fault == PublicationFault::UnwindAfterArtifactHandoff {
                panic!("injected publication unwind after actual artifact handoff");
            }
            boundary.owner.commit_admission(
                wal,
                storage,
                state,
                admission,
                record,
                fault.durable_fault(),
            )?;
            #[cfg(test)]
            if fault == PublicationFault::UnwindAfterStateApply {
                panic!("injected publication unwind after actual durable State apply");
            }
            boundary
                .owner
                .synchronize_active(state, active, commit_seq)?;
            boundary
                .owner
                .integration_response(state, tenant, idempotency_key)
        })();
        match result {
            Ok(response) => { boundary.armed = false; Ok(response) }
            Err(error @ Error::RecoveryRequired { .. }) => Err(error),
            Err(error) => Err(boundary.owner.fence("ENCRYPTED_INDEX_PUBLICATION_PENDING", format!(
                "publication failed after artifact handoff and requires authenticated reopen: {error}"))),
        }
    }
}

struct PublicationBoundary<'a> {
    owner: &'a mut EncryptedCommitCoordinator,
    armed: bool,
}
impl Drop for PublicationBoundary<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.owner.fenced = true;
        }
    }
}

fn validate_publication(
    state: &State,
    record: &IntegrationRecord,
    publication: &PlannedPublication<'_>,
) -> Result<()> {
    let generation = match &record.operation {
        IntegrationOperation::PublishIndexGeneration { generation } => generation,
        _ => {
            return Err(Error::InvalidInput(
                "Index publication requires a publication record".into(),
            ));
        }
    };
    validate_index_generation(generation)?;
    state
        .catalog
        .index_catalog
        .validate_publish_ready(generation)
        .map_err(index_error)?;
    let artifact = generation.artifact.as_ref().ok_or_else(|| {
        Error::InvalidInput("encrypted publication has no artifact binding".into())
    })?;
    let receipt = publication.receipt();
    if artifact.encrypted_manifest_digest() != Some(receipt.encrypted_manifest_digest()) {
        return Err(corrupt(
            "encrypted publication outer digest differs from its original receipt",
        ));
    }
    validate_encrypted_index_artifact_binding(
        receipt.logical_body(),
        receipt.logical_manifest_digest(),
        generation,
        artifact,
    )
}
