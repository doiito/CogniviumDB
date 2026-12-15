//! Ready-only native Retention consumer; all physical work and cleanup leave Engine.
use super::super::root_upgrade::DurableRootFence;
use super::*;
use crate::engine::encrypted_index_commit::{CommitFault, PreparedRetentionGenerationCommit};
use crate::engine::retention_runtime::{
    self, RetentionCandidateRequest,
    encrypted_publication::{self, PlannedRetentionPublication, PublicationIdentity},
};
use cognivium_index_artifact_local::{
    EncryptedArtifactPublicationReceipt, EncryptedLocalArtifactStore,
    PreparedEncryptedArtifactPublication,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_retention_catalog::{RetentionGenerationRecord, RetentionOpenState};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

#[cfg(test)]
mod tests;

pub(in crate::engine) struct ReadyRetentionRequest<'a> {
    pub authorization: Option<&'a dyn crate::QueryIdentityVerifier>,
    pub source: &'a Arc<EncryptedLocalArtifactStore>,
    pub generation: &'a RetentionGenerationRecord,
    pub key: &'a str,
    pub subject: &'a str,
    pub digest: &'a str,
    pub deadline: Deadline,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum RetentionPublicationFault {
    None,
    #[cfg(test)]
    AfterPrepared,
    #[cfg(test)]
    MissingCatalog,
    #[cfg(test)]
    ForeignCatalog,
    #[cfg(test)]
    AfterArtifactHandoff,
    #[cfg(test)]
    UnwindAfterArtifactHandoff,
    #[cfg(test)]
    AfterWalAppend,
    #[cfg(test)]
    AfterStateApply,
    #[cfg(test)]
    ExpireAfterDurable,
}

impl EncryptedDatabaseRuntime {
    /// Private until streaming generation and the remaining persistent owners
    /// are delivered. A completed request replays before needing another artifact.
    pub(in crate::engine) fn publish_ready_retention_generation(
        &self,
        request: ReadyRetentionRequest<'_>,
        artifact: Option<PreparedEncryptedArtifactPublication<'_>>,
        root: Option<DurableRootFence>,
        fault: RetentionPublicationFault,
    ) -> Result<ManagedWriteResponse> {
        self.publish_ready_retention_inner(request, artifact, root, fault, None)
    }

    pub(in crate::engine) fn publish_ready_retention_generation_with_work(
        &self,
        request: ReadyRetentionRequest<'_>,
        artifact: Option<PreparedEncryptedArtifactPublication<'_>>,
        root: Option<DurableRootFence>,
        fault: RetentionPublicationFault,
        work: &SharedResourceBudget,
    ) -> Result<ManagedWriteResponse> {
        self.publish_ready_retention_inner(request, artifact, root, fault, Some(work))
    }

    fn publish_ready_retention_inner(
        &self,
        request: ReadyRetentionRequest<'_>,
        mut artifact: Option<PreparedEncryptedArtifactPublication<'_>>,
        mut root: Option<DurableRootFence>,
        fault: RetentionPublicationFault,
        original_work: Option<&SharedResourceBudget>,
    ) -> Result<ManagedWriteResponse> {
        let mut planned = None;
        let mut recovery_owns = false;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            if let Some(authorization) = request.authorization {
                authorization.verify(request.deadline)?;
            }
            self.prepare_ready_retention_generation(
                request,
                &mut artifact,
                &mut planned,
                &mut root,
                &mut recovery_owns,
                fault,
                original_work,
            )
        }));
        let result = match outcome {
            Ok(result) => result,
            Err(payload) => {
                let _ = self.finish_retention_publication(
                    artifact,
                    planned,
                    recovery_owns,
                    Err(Error::Conflict("Retention publication unwound".into())),
                );
                resume_unwind(payload)
            }
        };
        self.finish_retention_publication(artifact, planned, recovery_owns, result)
    }

    #[allow(clippy::too_many_arguments)]
    fn prepare_ready_retention_generation<'a>(
        &self,
        request: ReadyRetentionRequest<'_>,
        artifact: &mut Option<PreparedEncryptedArtifactPublication<'a>>,
        planned: &mut Option<PlannedRetentionPublication<'a>>,
        root: &mut Option<DurableRootFence>,
        recovery_owns: &mut bool,
        fault: RetentionPublicationFault,
        original_work: Option<&SharedResourceBudget>,
    ) -> Result<ManagedWriteResponse> {
        let (head, storage, parent, transaction, config) = {
            let mut inner = self.root_upgrade_guard()?;
            let original = artifact.as_ref();
            let original_source = original.is_some_and(|p| {
                p.require_original_store(&inner.replayed.artifact_store)
                    .is_ok()
            });
            if let Some(response) = replay_locked(
                &mut inner,
                request.key,
                request.digest,
                original.map(|p| p.receipt()),
                original_source,
                recovery_owns,
            )? {
                return Ok(response);
            }
            require_commit_owners(&inner)?;
            let root = root.as_ref().ok_or_else(|| Error::CodedConflict {
                code: "ENCRYPTED_RETENTION_ROOT_REQUIRED".into(),
                message: "Retention publication requires its original durable root fence".into(),
            })?;
            root.require_current(&inner.replayed)?;
            if !Arc::ptr_eq(request.source, &inner.replayed.artifact_store) {
                return Err(stale_owner());
            }
            artifact
                .as_ref()
                .ok_or_else(|| {
                    Error::InvalidInput("Retention publication has no actual artifact".into())
                })?
                .require_original_store(&inner.replayed.artifact_store)
                .map_err(retention_runtime::runtime_error)?;
            (
                inner.replayed.state.commit_seq,
                inner.replayed.storage.clone(),
                inner.replayed.backup_catalog_memory.clone(),
                inner.transaction_memory.clone(),
                inner.replayed.config.retention_runtime,
            )
        };
        let deadline = root
            .as_ref()
            .expect("checked root")
            .original_deadline()
            .min(request.deadline);
        let governor = root.as_ref().expect("checked root").original_governor();
        if let Some(work) = original_work
            && (!work.shares_parent_memory(&parent)
                || work
                    .snapshot()
                    .map_err(retention_runtime::runtime_error)?
                    .deadline
                    != deadline)
        {
            return Err(Error::Conflict(
                "Retention final validation lost its original account or deadline".into(),
            ));
        }
        let (owned, candidate) = encrypted_publication::admit(
            request.source,
            artifact,
            request.generation,
            &transaction,
            PublicationIdentity {
                subject: request.subject,
                tenant: "system",
                key: request.key,
                digest: request.digest,
                source_head: head,
                deadline,
            },
        )?;
        *planned = Some(candidate);
        let publication = planned.as_mut().expect("original Retention publication");
        #[cfg(test)]
        let catalog_parent = parent.clone();

        // All actual registry, metadata and provider costs use the original root
        // parent. This Ready-only receiver does not install an Active runtime.
        root_io(&governor, deadline, || {
            let codecs = PageCodecRuntime::with_builtins(parent.clone())
                .map_err(retention_runtime::runtime_error)?;
            let opener = retention_runtime::with_paged_defaults(config, parent, codecs, None)?;
            let open = |work: &mut ResourceBudget| {
                retention_runtime::open_encrypted_candidate(
                    RetentionCandidateRequest {
                        record: encrypted_publication::generation(&owned.record)?,
                        expected: RetentionOpenState::Ready,
                        durable_head: CommitSeq(head),
                        config,
                    },
                    request.source,
                    storage.as_ref(),
                    opener.factory_registry(),
                    work,
                )
            };
            let opened = if let Some(work) = original_work {
                // Keep Engine errors intact while debiting the same original
                // cumulative logical ledger. No second allowance is created.
                let mut result = None;
                work.with_budget(|budget| {
                    result = Some(open(budget));
                    Ok(())
                })
                .map_err(retention_runtime::runtime_error)?;
                result.expect("original work callback executed")?
            } else {
                let mut work = ResourceBudget::new(
                    config.open_candidate_budget,
                    config.open_io_budget_bytes,
                    deadline,
                );
                open(&mut work)?
            };
            drop(opened);
            drop(opener);
            Ok(())
        })?;

        {
            let mut inner = self.root_upgrade_guard()?;
            if let Some(response) = replay_locked(
                &mut inner,
                request.key,
                request.digest,
                Some(publication.receipt()),
                true,
                recovery_owns,
            )? {
                return Ok(response);
            }
        }
        let bound = self.bind_retention_root(root.take(), &owned.record, deadline)?;
        let admissions = {
            let mut inner = self.root_upgrade_guard()?;
            if let Some(response) = replay_locked(
                &mut inner,
                request.key,
                request.digest,
                Some(publication.receipt()),
                true,
                recovery_owns,
            )? {
                return Ok(response);
            }
            bound.require_initial(&inner.replayed, &inner.transaction_memory)?;
            if !Arc::ptr_eq(request.source, &inner.replayed.artifact_store) {
                return Err(stale_owner());
            }
            inner.coordinator.prepare_retention_generation_admissions(
                &*inner.replayed.wal.access()?,
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                &owned,
                publication,
                request.source,
                bound.original_deadline(),
            )?
        };
        // The record/root/cleanup are never captured by an Engine-owned closure.
        let mut prepared = admissions.into_ticket(owned, bound)?;
        #[cfg(test)]
        if fault == RetentionPublicationFault::AfterPrepared {
            return Err(Error::Conflict(
                "injected Retention prepared refusal".into(),
            ));
        }
        #[cfg(test)]
        if fault == RetentionPublicationFault::MissingCatalog {
            prepared.clear_catalog_for_test();
        }
        #[cfg(test)]
        if fault == RetentionPublicationFault::ForeignCatalog {
            prepared.use_foreign_catalog_for_test(&catalog_parent)?;
        }

        let pressure_error = if prepared.needs_storage_pressure() {
            root_io(&governor, deadline, || {
                prepared.resume_storage_pressure(&storage)
            })
            .err()
        } else {
            None
        };
        if pressure_error.is_none() {
            root_io(&governor, deadline, || {
                prepared.prepare_retention_delta(&storage)
            })?;
        }
        let rotation = {
            let mut inner = self.root_upgrade_guard()?;
            if let Some(response) =
                replay_planned(&mut inner, &prepared, publication, recovery_owns)?
            {
                return Ok(response);
            }
            require_commit_owners(&inner)?;
            prepared
                .root()?
                .require_continuation(&inner.replayed, &inner.transaction_memory)?;
            if let Some(error) = pressure_error {
                return Err(error);
            }
            if !Arc::ptr_eq(request.source, &inner.replayed.artifact_store) {
                return Err(stale_owner());
            }
            inner.coordinator.validate_retention_generation_ticket(
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                publication,
                request.source,
                &prepared,
            )?;
            let rotation = inner
                .replayed
                .wal
                .access()?
                .capture_append_rotation(prepared.payload_bytes())
                .map_err(crate::wal::map_error)?;
            if rotation.is_some() {
                prepared.detach_for_rotation(&storage)?;
            }
            rotation
        };
        let preparation_error = if let Some(rotation) = rotation {
            match root_io(&governor, deadline, || {
                rotation
                    .prepare_until(deadline)
                    .and_then(|p| p.authenticate_parent_until(deadline))
                    .map_err(crate::wal::map_error)
            }) {
                Ok(ready) => root_io(&governor, deadline, || {
                    prepared.reattach_after_rotation(&storage, ready)
                })
                .err(),
                Err(error) => Some(error),
            }
        } else {
            None
        };
        prepared.root()?.require_payload(prepared.payload())?;
        let task = {
            let mut inner = self.root_upgrade_guard()?;
            if let Some(response) =
                replay_planned(&mut inner, &prepared, publication, recovery_owns)?
            {
                return Ok(response);
            }
            require_commit_owners(&inner)?;
            prepared
                .root()?
                .require_continuation(&inner.replayed, &inner.transaction_memory)?;
            if !Arc::ptr_eq(request.source, &inner.replayed.artifact_store) {
                return Err(stale_owner());
            }
            if let Some(error) = preparation_error {
                return Err(error);
            }
            inner.coordinator.validate_retention_generation_ticket(
                &inner.replayed.storage,
                &inner.replayed.state,
                &inner.transaction_memory,
                publication,
                request.source,
                &prepared,
            )?;
            prepared
                .root()?
                .reserve(&inner.replayed, &inner.transaction_memory)?
        };
        // The original task excludes alternate appends. Revalidate the live
        // witness outside Engine before handoff makes cleanup irreversible.
        if let Some(authorization) = request.authorization {
            authorization.verify(deadline)?;
        }
        let reserved = prepared.take_root()?.into_reserved(task)?;
        *recovery_owns = true;
        publication.begin_catalog_commit();
        #[cfg(test)]
        match fault {
            RetentionPublicationFault::AfterArtifactHandoff => {
                return Err(Error::Conflict("injected Retention handoff failure".into()));
            }
            RetentionPublicationFault::UnwindAfterArtifactHandoff => {
                panic!("actual Retention publication handoff unwind")
            }
            _ => {}
        }
        let durable = prepared.persist_root_bound_wal(reserved)?;
        #[cfg(test)]
        self.test_retention_after_durable(prepared.original_deadline());
        #[cfg(test)]
        if fault == RetentionPublicationFault::AfterWalAppend {
            return Err(Error::Conflict("injected Retention durable failure".into()));
        }
        #[cfg(test)]
        if fault == RetentionPublicationFault::ExpireAfterDurable {
            std::thread::sleep(prepared.original_deadline().remaining());
        }
        let mut prepared = Some(prepared);
        let apply_fault = {
            #[cfg(test)]
            {
                if fault == RetentionPublicationFault::AfterStateApply {
                    CommitFault::AfterStateApply
                } else {
                    CommitFault::None
                }
            }
            #[cfg(not(test))]
            {
                let _ = fault;
                CommitFault::None
            }
        };
        let response = self.complete_retention_root_wal(
            durable,
            |coordinator, wal, storage, state, active| {
                coordinator.commit_retention_generation_ticket(
                    wal,
                    storage,
                    state,
                    active,
                    prepared
                        .take()
                        .expect("one actual durable Retention ticket"),
                    apply_fault,
                )
            },
        )?;
        storage
            .finish_encrypted_commit_maintenance()
            .map_err(storage_error)?;
        Ok(response)
    }

    fn finish_retention_publication(
        &self,
        artifact: Option<PreparedEncryptedArtifactPublication<'_>>,
        mut planned: Option<PlannedRetentionPublication<'_>>,
        recovery_owns: bool,
        result: Result<ManagedWriteResponse>,
    ) -> Result<ManagedWriteResponse> {
        let cleanup = if recovery_owns {
            if let Some(artifact) = artifact {
                artifact.begin_catalog_commit();
            }
            if let Some(planned) = planned.as_mut() {
                planned.begin_catalog_commit();
            }
            Ok(())
        } else if let Some(artifact) = artifact {
            artifact
                .quarantine("Retention refused before original Catalog WAL")
                .map(|_| ())
                .map_err(retention_runtime::runtime_error)
        } else if let Some(planned) = planned.as_mut() {
            planned.quarantine()
        } else {
            Ok(())
        };
        if cleanup.is_err() || (recovery_owns && result.is_err()) {
            self.inner
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .coordinator
                .fence_after_maintenance_failure();
            return match result {
                Err(error @ Error::RecoveryRequired { .. }) if cleanup.is_ok() => Err(error),
                result => Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_RETENTION_PUBLICATION_PENDING".into(),
                    message: format!(
                        "Retention publication requires authenticated recovery: result={result:?}, cleanup={cleanup:?}"
                    ),
                }),
            };
        }
        result
    }
}

fn replay_planned(
    inner: &mut Inner,
    prepared: &PreparedRetentionGenerationCommit,
    publication: &PlannedRetentionPublication<'_>,
    recovery_owns: &mut bool,
) -> Result<Option<ManagedWriteResponse>> {
    let (_, key, digest) = prepared.request_identity()?;
    replay_locked(
        inner,
        key,
        digest,
        Some(publication.receipt()),
        true,
        recovery_owns,
    )
}

fn replay_locked(
    inner: &mut Inner,
    key: &str,
    digest: &str,
    receipt: Option<&EncryptedArtifactPublicationReceipt>,
    original_source: bool,
    recovery_owns: &mut bool,
) -> Result<Option<ManagedWriteResponse>> {
    let response =
        inner
            .coordinator
            .replay_for_request(&inner.replayed.state, "system", key, digest)?;
    if response.is_some()
        && original_source
        && let Some(receipt) = receipt
    {
        match encrypted_publication::catalog_owns(&inner.replayed.state, receipt) {
            Ok(owned) => *recovery_owns = owned,
            Err(error) => {
                *recovery_owns = true;
                inner.coordinator.fence_after_maintenance_failure();
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_RETENTION_REPLAY_OWNERSHIP".into(),
                    message: format!(
                        "Retention replay ownership requires authenticated reopen: {error}"
                    ),
                });
            }
        }
    }
    Ok(response)
}

fn stale_owner() -> Error {
    Error::Backpressure {
        code: "ENCRYPTED_RETENTION_PUBLICATION_OWNER".into(),
        message: "Retention original artifact store changed".into(),
    }
}

fn root_io<T>(
    governor: &DeviceIoGovernor,
    deadline: Deadline,
    work: impl FnOnce() -> Result<T>,
) -> Result<T> {
    governor
        .run_with_inherited_deadline(Some(deadline), || Ok(work()))
        .map_err(retention_runtime::runtime_error)?
}
