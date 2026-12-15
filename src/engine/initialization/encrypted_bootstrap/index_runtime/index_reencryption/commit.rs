//! The physical revision and actual readers remain outside every Engine guard.
use super::*;
use crate::engine::encrypted_index_commit::IndexCommitEnvelope;
use crate::engine::indexes::artifact_open::{
    OpenedGenerationDropOwner, prepare_rebinding_artifact_open,
};
use cognivium_index_artifact_local::PreparedEncryptedArtifactReencryption;
use std::ops::ControlFlow;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
#[cfg(test)]
mod probes;

pub(super) struct RebindingWork<'a> {
    reader: Option<OpenedGenerationDropOwner>,
    publication: Option<PreparedEncryptedArtifactReencryption<'a>>,
    // Both reader destruction and receipt compensation retain this original fee.
    _planning: Arc<CapturedGeneration>,
}

pub(super) struct CommittedRebinding {
    pub(super) response: ManagedWriteResponse,
    pub(super) active_handle_replaced: bool,
    pub(super) epoch: IndexMaintenanceEpoch,
}

impl EncryptedDatabaseRuntime {
    pub(super) fn publish_rebinding_work(
        &self,
        captured: &Arc<CapturedGeneration>,
        publication: PreparedEncryptedArtifactReencryption<'_>,
        envelope: IndexCommitEnvelope,
        after_owner: impl FnOnce(),
        fault: RebindingFault,
    ) -> Result<CommittedRebinding> {
        let mut work = RebindingWork {
            reader: None,
            publication: Some(publication),
            _planning: captured.clone(),
        };
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            self.prepare_rebinding_work(captured, &mut work, envelope, after_owner, fault)
        }));
        match outcome {
            Ok(result) => self.finish_rebinding_work(work, result),
            Err(payload) => {
                let _cleanup = self.finish_rebinding_work(
                    work,
                    Err(Error::Conflict(
                        "encrypted rebinding unwound before response".into(),
                    )),
                );
                resume_unwind(payload)
            }
        }
    }

    fn prepare_rebinding_work(
        &self,
        captured: &Arc<CapturedGeneration>,
        work: &mut RebindingWork<'_>,
        envelope: IndexCommitEnvelope,
        after_owner: impl FnOnce(),
        fault: RebindingFault,
    ) -> Result<CommittedRebinding> {
        after_owner();
        let publication = work.publication.as_ref().expect("original revision");
        let opened = if captured.metadata.record.state == LifecycleState::Active {
            Some(
                prepare_rebinding_artifact_open(
                    &captured.registry,
                    &captured.store,
                    &captured.index_memory,
                    &captured.metadata.record,
                    publication.receipt(),
                    None,
                )
                .map_err(|failure| failure.into_error())?,
            )
        } else {
            None
        };
        // A consuming factory/detach/final rejection may drop its handle while
        // Engine is held; this opaque actual reader prevents the final release.
        work.reader = opened.as_ref().map(|opened| opened.retain_drop_owner());
        let replacement = publication.receipt().replacement_binding();
        let record = rebinding_record(IndexGenerationArtifactRebinding {
            index_id: captured.metadata.key.index_id.clone(),
            generation: captured.metadata.key.generation,
            logical_manifest_digest: captured
                .metadata
                .record
                .artifact
                .as_ref()
                .expect("captured artifact")
                .manifest_digest
                .clone(),
            expected_encryption: captured.metadata.expected_encryption.clone(),
            replacement_encryption: GenerationArtifactEncryption {
                format_version: replacement.format_version(),
                encrypted_manifest_digest: replacement.encrypted_manifest_digest().clone(),
            },
            commit_seq: CommitSeq(captured.commit_seq),
        })?;
        #[cfg(test)]
        let record = corrupt_record(record, fault);
        let mut inner = self.lock()?;
        inner.coordinator.require_healthy()?;
        let DurableRecord::Integration(integration) = &record else {
            unreachable!("native rebinding Integration")
        };
        if let Some(response) = inner.coordinator.replay_for_request(
            &inner.replayed.state,
            &integration.tenant_id,
            &integration.idempotency_key,
            integration
                .request_digest
                .as_deref()
                .expect("original request digest"),
        )? {
            resolve_replay(&mut inner, work, captured)?;
            return committed(
                &mut inner,
                response,
                captured.metadata.record.state == LifecycleState::Active,
            );
        }
        require_capture_current(&inner, captured)?;
        let swap = inner.active.prepare_rebinding_from_opened(
            &inner.replayed.state,
            &captured.metadata.record,
            replacement,
            CommitSeq(captured.commit_seq),
            opened,
        )?;
        #[cfg(test)]
        let swap = if fault == RebindingFault::MissingActivePreparation {
            drop(swap);
            None
        } else {
            swap
        };
        let prepared = inner.coordinator.prepare_index_rebinding_commit(
            &*inner.replayed.wal.access()?,
            &inner.replayed.storage,
            &inner.replayed.state,
            &inner.active,
            publication,
            record,
            swap,
            captured.clone(),
            envelope,
        )?;
        #[cfg(test)]
        if fault == RebindingFault::ReplayOriginalTicket {
            return self.test_replay_original_rebinding_ticket(
                inner,
                prepared,
                &mut work.publication,
            );
        }
        let resumed = self.resume_index_plan_with_replay(inner, prepared, |inner| {
            resolve_replay(inner, work, captured)
        })?;
        let (inner, prepared) = match resumed {
            ControlFlow::Break(response) => {
                let mut inner = self.lock()?;
                inner.coordinator.require_healthy()?;
                return committed(
                    &mut inner,
                    response,
                    captured.metadata.record.state == LifecycleState::Active,
                );
            }
            ControlFlow::Continue(continuation) => continuation,
        };
        if let Err(error) = require_capture_current(&inner, prepared.original_rebinding_plan()) {
            drop(inner);
            drop(prepared);
            return Err(error);
        }
        self.finish_storage_commit_using(
            inner,
            |inner| {
                let Inner {
                    active,
                    coordinator,
                    transaction_memory,
                    replayed,
                    ..
                } = inner;
                #[cfg(test)]
                let foreign_account = (fault == RebindingFault::ForeignFinalAccount)
                    .then(|| SharedMemoryBudget::new(transaction_memory.usage().limit));
                #[cfg(test)]
                let transaction_memory = foreign_account.as_ref().unwrap_or(transaction_memory);
                let (response, replaced) = coordinator.commit_index_rebinding_ticket(
                    &mut *replayed.wal.access()?,
                    &replayed.storage,
                    &mut replayed.state,
                    active,
                    transaction_memory,
                    &mut work.publication,
                    prepared,
                    fault,
                )?;
                committed(inner, response, replaced)
            },
            |value| !value.response.idempotent_replay,
        )
    }

    fn finish_rebinding_work(
        &self,
        mut work: RebindingWork<'_>,
        result: Result<CommittedRebinding>,
    ) -> Result<CommittedRebinding> {
        // Engine and all local consumers have left the helper. Release the
        // actual replacement reader before attempting physical quarantine.
        drop(work.reader.take());
        let cleanup = match work.publication.take() {
            Some(publication) => publication
                .quarantine("encrypted rebinding rejected before Catalog WAL")
                .map(|_| ())
                .map_err(super::super::super::encrypted_index_artifact_error),
            None => Ok(()),
        };
        if let Err(error) = cleanup {
            self.inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .coordinator
                .fence_after_maintenance_failure();
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_REBIND_COMPENSATION_FAILED".into(),
                message: format!(
                    "revision cleanup failed: {error}; original error: {:?}",
                    result.as_ref().err()
                ),
            });
        }
        result
    }
}

fn resolve_replay(
    inner: &mut Inner,
    work: &mut RebindingWork<'_>,
    captured: &CapturedGeneration,
) -> Result<()> {
    inner.coordinator.resolve_index_rebinding_replay(
        &inner.replayed.state,
        &mut work.publication,
        &captured.metadata.key.index_id,
        captured.metadata.key.generation,
    )
}

fn committed(
    inner: &mut Inner,
    response: ManagedWriteResponse,
    replaced: bool,
) -> Result<CommittedRebinding> {
    let epoch = inner
        .replayed
        .state
        .catalog
        .index_catalog
        .maintenance_epoch()
        .map_err(|error| {
            inner.coordinator.fence_after_maintenance_failure();
            Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_REBIND_RESPONSE".into(),
                message: format!("durable rebinding epoch requires authenticated reopen: {error}"),
            }
        })?;
    Ok(CommittedRebinding {
        response,
        active_handle_replaced: replaced,
        epoch,
    })
}

#[cfg(test)]
fn corrupt_record(mut record: DurableRecord, fault: RebindingFault) -> DurableRecord {
    if !matches!(
        fault,
        RebindingFault::WrongOperation | RebindingFault::WrongReceipt
    ) {
        return record;
    }
    let DurableRecord::Integration(integration) = &mut record else {
        unreachable!()
    };
    if fault == RebindingFault::WrongOperation {
        integration.operation = IntegrationOperation::ReclaimIndexGenerations {
            reclamation: cognivium_index_catalog::Reclamation {
                index_id: IndexId::parse("wrong-rebinding-operation").unwrap(),
                generations: Vec::new(),
                commit_seq: CommitSeq(integration.commit_seq),
            },
        };
    } else {
        let IntegrationOperation::RebindIndexGenerationArtifact { rebinding } =
            &mut integration.operation
        else {
            unreachable!()
        };
        let value = &mut rebinding
            .replacement_encryption
            .encrypted_manifest_digest
            .value;
        value.replace_range(..1, if value.starts_with('0') { "1" } else { "0" });
    }
    record
}
