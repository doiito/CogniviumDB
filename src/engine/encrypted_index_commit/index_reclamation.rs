//! The original selection and borrowed physical claims cross the WAL window.
use super::index_plan::OwnedIndexRecord;
use super::*;
use cognivium_index_artifact_local::PreparedEncryptedArtifactReclamation;
use std::marker::PhantomData;
#[cfg(test)]
mod replay_probe;

pub(in crate::engine) struct IndexReclamationContract;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum ReclamationFault {
    None,
    #[cfg(test)]
    MissingRotationAuthority,
    #[cfg(test)]
    AfterWalAppend,
    #[cfg(test)]
    AfterStateApply,
    #[cfg(test)]
    UnwindAfterStateApply,
    #[cfg(test)]
    WrongOperation,
    #[cfg(test)]
    WrongSelection,
    #[cfg(test)]
    ForeignFinalAccount,
    #[cfg(test)]
    ReplayOriginalTicket,
    #[cfg(test)]
    ReplayOriginalTicketEmptyWinner,
    #[cfg(test)]
    ReplayOriginalTicketExpired,
    #[cfg(test)]
    ReplayOriginalWalWindow,
}
impl ReclamationFault {
    fn durable(self) -> CommitFault {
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
pub(in crate::engine) struct ReclamationPrepared<'claims, 'store, O> {
    // Borrowing prevents replacement or release of the original claims while
    // this move-only ticket is detached from Storage and Engine.
    claims: &'claims [PreparedEncryptedArtifactReclamation<'store>],
    original: O,
}
pub(in crate::engine) type PreparedIndexReclamationCommit<'claims, 'store, O> = PreparedCommit<
    IndexReclamationContract,
    Option<Deadline>,
    IndexCommitOwner<ReclamationPrepared<'claims, 'store, O>>,
>;

impl<'claims, 'store, O> PreparedIndexReclamationCommit<'claims, 'store, O> {
    pub(in crate::engine) fn original_reclamation_plan(&self) -> &O {
        &self._planning.native.original
    }
    #[cfg(test)]
    pub(in crate::engine) fn original_reclamation_claims(
        &self,
    ) -> &'claims [PreparedEncryptedArtifactReclamation<'store>] {
        self._planning.native.claims
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_index_reclamation_commit<'claims, 'store, O>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        claims: &'claims [PreparedEncryptedArtifactReclamation<'store>],
        record: DurableRecord,
        original: O,
        envelope: IndexCommitEnvelope,
    ) -> Result<PreparedIndexReclamationCommit<'claims, 'store, O>> {
        let owned = envelope.bind(record, ReclamationPrepared { claims, original });
        owned.validate_envelope()?;
        let integration = integration_record(&owned.record)?;
        validate_claims(state, integration, claims)?;
        let mut admission = self.prepare_record(
            wal,
            storage,
            state,
            owned.account(),
            &owned.record,
            |integration| validate_claims(state, integration, claims),
        )?;
        // Runtime pairs this with actual capture/prepare/authenticate before
        // final entry. Reclamation retains its original None final deadline.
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

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_index_reclamation_ticket<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        prepared: PreparedIndexReclamationCommit<'_, '_, O>,
        fault: ReclamationFault,
    ) -> Result<ManagedWriteResponse> {
        self.require_healthy()?;
        let (tenant, key, digest) = prepared.index_request_identity()?;
        if let Some(response) = self.replay_for_request(state, tenant, key, digest)? {
            return Ok(response);
        }
        let expected = prepared.original_head();
        if !prepared.original_index_account().shares_account(memory)
            || state.commit_seq != expected
            || wal.head() != expected
            || storage.head().map_err(storage_error)?.0 != expected
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_INDEX_COMMIT_STALE".into(),
                message: "Index reclamation original account or commit parent changed".into(),
            });
        }
        validate_claims(
            state,
            integration_record(&prepared.record)?,
            prepared._planning.native.claims,
        )?;
        if !matches!(prepared.admission.storage, PreparedStorage::Admitted(_))
            || !matches!(prepared.admission.wal_append, WalAppend::Local { .. })
        {
            return Err(Error::Conflict(
                "reclamation requires its original reattached local WAL path".into(),
            ));
        }
        // Original selection fees outlive all consumed durable data. Runtime
        // retains another owner and the actual claims outside every guard.
        let _planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        let commit_seq = admission.commit_seq;
        #[cfg(test)]
        let admission = if fault == ReclamationFault::MissingRotationAuthority {
            let mut admission = admission;
            admission.wal_append = WalAppend::Local {
                ready: None,
                deadline: None,
            };
            admission
        } else {
            admission
        };
        let mut boundary = ReclamationBoundary {
            owner: self,
            armed: true,
        };
        let result = (|| {
            boundary.owner.commit_admission(
                wal,
                storage,
                state,
                admission,
                record,
                fault.durable(),
            )?;
            #[cfg(test)]
            if fault == ReclamationFault::UnwindAfterStateApply {
                panic!("original reclamation unwind after durable State apply");
            }
            boundary
                .owner
                .synchronize_active(state, active, commit_seq)?;
            boundary
                .owner
                .integration_response(state, tenant, idempotency_key)
        })();
        match result {
            Ok(response) => {
                boundary.armed = false;
                Ok(response)
            }
            Err(error @ Error::RecoveryRequired { .. }) => Err(error),
            Err(error) => Err(boundary.owner.fence(
                "ENCRYPTED_INDEX_RECLAIM_PENDING",
                format!("reclamation durable tail requires authenticated reopen: {error}"),
            )),
        }
    }
}

fn validate_claims(
    state: &State,
    integration: &IntegrationRecord,
    claims: &[PreparedEncryptedArtifactReclamation<'_>],
) -> Result<()> {
    let reclamation = reclamation_payload(state, integration)?;
    if reclamation.generations.len() != claims.len()
        || claims.len() > 256
        || reclamation
            .generations
            .windows(2)
            .any(|pair| pair[0] >= pair[1])
    {
        return Err(Error::Conflict(
            "reclamation record does not match its original physical selection".into(),
        ));
    }
    // Fixed stack membership avoids allocating another selection or sorting
    // the original physical claims merely for validation.
    let mut seen = [0u64; 4];
    for claim in claims {
        let position = reclamation
            .generations
            .binary_search(&claim.key().generation)
            .map_err(|_| Error::Conflict("reclamation contains a foreign physical claim".into()))?;
        let mask = 1u64 << (position % 64);
        if claim.key().index_id != reclamation.index_id || seen[position / 64] & mask != 0 {
            return Err(Error::Conflict(
                "reclamation physical claim identity is inconsistent".into(),
            ));
        }
        seen[position / 64] |= mask;
        let matches = state
            .catalog
            .index_catalog
            .visit_generation(&reclamation.index_id, claim.key().generation, |record| {
                Ok::<_, Error>(record.artifact.as_ref().is_some_and(|artifact| {
                    &artifact.manifest_digest == claim.logical_manifest_digest()
                        && artifact.encryption.as_deref().is_some_and(|binding| {
                            binding.format_version == claim.binding().format_version()
                                && &binding.encrypted_manifest_digest
                                    == claim.encrypted_manifest_digest()
                        })
                }))
            })
            .map_err(index_error)?
            .unwrap_or(Ok(false))?;
        if !matches {
            return Err(Error::Conflict(
                "reclamation original physical binding changed".into(),
            ));
        }
    }
    Ok(())
}

struct ReclamationBoundary<'a> {
    owner: &'a mut EncryptedCommitCoordinator,
    armed: bool,
}
impl Drop for ReclamationBoundary<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.owner.fenced = true;
        }
    }
}
