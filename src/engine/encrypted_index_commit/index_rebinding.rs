//! The original rebinding record, prepared handle and complete durable fence.
use super::index_plan::OwnedIndexRecord;
use super::*;
use cognivium_types::{Generation, IndexId};
use std::marker::PhantomData;
#[cfg(test)]
mod replay_probe;

pub(in crate::engine) struct IndexRebindingContract;
pub(in crate::engine) struct RebindingPrepared<O> {
    swap: Option<PreparedActiveRebinding>,
    original: O,
}
pub(in crate::engine) type PreparedIndexRebindingCommit<O> = PreparedCommit<
    IndexRebindingContract,
    Option<Deadline>,
    IndexCommitOwner<RebindingPrepared<O>>,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine) enum RebindingFault {
    None,
    #[cfg(test)]
    AfterStateApply,
    #[cfg(test)]
    MissingActivePreparation,
    #[cfg(test)]
    WrongOperation,
    #[cfg(test)]
    WrongReceipt,
    #[cfg(test)]
    AfterArtifactHandoff,
    #[cfg(test)]
    AfterWalAppend,
    #[cfg(test)]
    MissingRotationAuthority,
    #[cfg(test)]
    UnwindAfterArtifactHandoff,
    #[cfg(test)]
    UnwindAfterStateApply,
    #[cfg(test)]
    ReplayOriginalTicket,
    #[cfg(test)]
    ForeignFinalAccount,
}
impl RebindingFault {
    fn durable(self) -> CommitFault {
        #[cfg(test)]
        match self {
            Self::AfterWalAppend => CommitFault::AfterWalAppend,
            Self::AfterStateApply => CommitFault::AfterStateApply,
            _ => CommitFault::IndexReencryption,
        }
        #[cfg(not(test))]
        {
            let _ = self;
            CommitFault::IndexReencryption
        }
    }
}

impl<O> PreparedIndexRebindingCommit<O> {
    pub(in crate::engine) fn original_rebinding_plan(&self) -> &O {
        &self._planning.native.original
    }
}

impl EncryptedCommitCoordinator {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_index_rebinding_commit<O>(
        &self,
        wal: &EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &State,
        active: &EncryptedActiveIndexSet,
        publication: &PreparedEncryptedArtifactReencryption<'_>,
        record: DurableRecord,
        swap: Option<PreparedActiveRebinding>,
        original: O,
        envelope: IndexCommitEnvelope,
    ) -> Result<PreparedIndexRebindingCommit<O>> {
        let owned = envelope.bind(record, RebindingPrepared { swap, original });
        owned.validate_envelope()?;
        let integration = integration_record(&owned.record)?;
        let rebinding = artifact_rebinding_payload(integration)?;
        active.validate_prepared_rebinding(state, rebinding, owned.owner.native.swap.as_ref())?;
        validate_reencryption_receipt(publication.receipt(), rebinding)?;
        let mut admission = self.prepare_record(
            wal,
            storage,
            state,
            owned.account(),
            &owned.record,
            |record| {
                let rebinding = artifact_rebinding_payload(record)?;
                state
                    .catalog
                    .index_catalog
                    .validate_artifact_rebinding(rebinding)
                    .map_err(index_error)?;
                validate_reencryption_receipt(publication.receipt(), rebinding)
            },
        )?;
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

    pub(in crate::engine) fn resolve_index_rebinding_replay(
        &mut self,
        state: &State,
        publication: &mut Option<PreparedEncryptedArtifactReencryption<'_>>,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<()> {
        let Some(candidate) = publication.as_ref() else {
            return Ok(());
        };
        let receipt = candidate.receipt();
        let owned = state
            .catalog
            .index_catalog
            .visit_generation(index_id, generation, |record| {
                Ok::<_, Error>(record.artifact.as_ref().is_some_and(|artifact| {
                    &artifact.manifest_digest == receipt.logical_manifest_digest()
                        && artifact.encryption.as_ref().is_some_and(|encryption| {
                            encryption.format_version
                                == receipt.replacement_binding().format_version()
                                && &encryption.encrypted_manifest_digest
                                    == receipt.encrypted_manifest_digest()
                        })
                }))
            })
            .map_err(index_error)
            .and_then(|value| value.unwrap_or(Ok(false)));
        match owned {
            Ok(true) => publication
                .take()
                .expect("replayed revision")
                .begin_catalog_commit(),
            Ok(false) => {}
            Err(error) => {
                publication
                    .take()
                    .expect("uncertain revision")
                    .begin_catalog_commit();
                return Err(self.fence(
                    "ENCRYPTED_INDEX_REBIND_REPLAY_OWNERSHIP",
                    format!("cached rebinding ownership requires authenticated reopen: {error}"),
                ));
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn commit_index_rebinding_ticket<O>(
        &mut self,
        wal: &mut EncryptedWalRuntime,
        storage: &LocalStorage,
        state: &mut State,
        active: &mut EncryptedActiveIndexSet,
        memory: &SharedMemoryBudget,
        publication: &mut Option<PreparedEncryptedArtifactReencryption<'_>>,
        prepared: PreparedIndexRebindingCommit<O>,
        fault: RebindingFault,
    ) -> Result<(ManagedWriteResponse, bool)> {
        self.require_healthy()?;
        let (tenant, key, digest) = prepared.index_request_identity()?;
        if let Some(response) = self.replay_for_request(state, tenant, key, digest)? {
            let rebinding = artifact_rebinding_payload(integration_record(&prepared.record)?)?;
            self.resolve_index_rebinding_replay(
                state,
                publication,
                &rebinding.index_id,
                rebinding.generation,
            )?;
            return Ok((response, prepared._planning.native.swap.is_some()));
        }
        let expected = prepared.original_head();
        if !prepared.original_index_account().shares_account(memory)
            || state.commit_seq != expected
            || wal.head() != expected
            || storage.head().map_err(storage_error)?.0 != expected
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_INDEX_COMMIT_STALE".into(),
                message: "Index rebinding original account or commit parent changed".into(),
            });
        }
        let candidate = publication.as_ref().ok_or_else(|| {
            Error::Conflict("rebinding lost its original physical publication".into())
        })?;
        let rebinding = artifact_rebinding_payload(integration_record(&prepared.record)?)?;
        state
            .catalog
            .index_catalog
            .validate_artifact_rebinding(rebinding)
            .map_err(index_error)?;
        validate_reencryption_receipt(candidate.receipt(), rebinding)?;
        active.validate_prepared_rebinding(
            state,
            rebinding,
            prepared._planning.native.swap.as_ref(),
        )?;
        if !matches!(prepared.admission.storage, PreparedStorage::Admitted(_))
            || !matches!(prepared.admission.wal_append, WalAppend::Local { .. })
        {
            return Err(Error::Conflict(
                "rebinding requires its original reattached local WAL path".into(),
            ));
        }
        // Runtime retains the real replacement and old reader owners outside
        // Engine, including rejection/unwind inside any owned ticket method.
        let mut planning = prepared._planning;
        let PreparedCommit {
            admission,
            record,
            tenant,
            idempotency_key,
            ..
        } = prepared;
        #[cfg(test)]
        let admission = if fault == RebindingFault::MissingRotationAuthority {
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
        let replaced = planning.native.swap.is_some();
        let mut boundary = RebindingBoundary {
            owner: self,
            armed: true,
        };
        publication
            .take()
            .expect("admitted revision")
            .begin_catalog_commit();
        let result = (|| {
            #[cfg(feature = "fault-injection")]
            boundary.owner.hit_index_reencryption_fault(
                crate::engine::index_reencryption_faults::IndexReencryptionCommitFaultPoint::AfterArtifactHandoff,
                "ENCRYPTED_INDEX_REBIND_WAL_BOUNDARY")?;
            #[cfg(test)]
            if fault == RebindingFault::AfterArtifactHandoff {
                return Err(boundary.owner.fence(
                    "ENCRYPTED_INDEX_REBIND_WAL_BOUNDARY",
                    "injected failure after encrypted revision handoff",
                ));
            }
            #[cfg(test)]
            if fault == RebindingFault::UnwindAfterArtifactHandoff {
                panic!("injected rebinding unwind after actual revision handoff");
            }
            boundary.owner.commit_admission(
                wal,
                storage,
                state,
                admission,
                record,
                fault.durable(),
            )?;
            #[cfg(test)]
            if fault == RebindingFault::UnwindAfterStateApply {
                panic!("injected rebinding unwind after actual durable State apply");
            }
            if let Some(swap) = planning.native.swap.take() {
                active.install_rebinding(state, swap).map_err(|error| {
                    boundary.owner.fence(
                        "ENCRYPTED_INDEX_ACTIVE_REBIND",
                        format!("durable rebinding awaits reopen: {error}"),
                    )
                })?;
                #[cfg(feature = "fault-injection")]
                boundary.owner.hit_index_reencryption_fault(
                    crate::engine::index_reencryption_faults::IndexReencryptionCommitFaultPoint::AfterActiveHandleInstall,
                    "ENCRYPTED_INDEX_ACTIVE_REBIND")?;
            }
            boundary
                .owner
                .synchronize_active(state, active, commit_seq)?;
            boundary
                .owner
                .integration_response(state, tenant, idempotency_key)
                .map(|response| (response, replaced))
        })();
        match result {
            Ok(response) => { boundary.armed = false; Ok(response) }
            Err(error @ Error::RecoveryRequired { .. }) => Err(error),
            Err(error) => Err(boundary.owner.fence("ENCRYPTED_INDEX_REBIND_PENDING", format!(
                "rebinding failed after revision handoff and requires authenticated reopen: {error}"))),
        }
    }
}

struct RebindingBoundary<'a> {
    owner: &'a mut EncryptedCommitCoordinator,
    armed: bool,
}
impl Drop for RebindingBoundary<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.owner.fenced = true;
        }
    }
}
