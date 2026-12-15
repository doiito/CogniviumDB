//! Move-only original-instance responsibility across unlocked preparation and tail.
use super::*;

pub(in crate::engine) struct OwnedRetentionCommitAdmission {
    runtime: Arc<ActiveRetentionRuntime>,
    nonce: u64,
    deadline: Option<Deadline>,
    transferred: bool,
}

#[must_use = "a durable retention owner must verify and publish or fence"]
pub(in crate::engine) struct DurableRetentionCommit {
    runtime: Arc<ActiveRetentionRuntime>,
    nonce: u64,
    completed: bool,
}

#[must_use = "a certified durable retention owner must finish or fence"]
pub(in crate::engine) struct CertifiedRetentionCommit {
    durable: DurableRetentionCommit,
    head: CommitSeq,
}

impl ActiveRetentionRuntime {
    /// Caller releases Engine/Storage/WAL locks before invoking this method.
    /// The same registry, ledger and original optional endpoint sponsor it.
    pub(in crate::engine) fn prepare_owned_commit(
        self: &Arc<Self>,
        record: &DurableRecord,
        before: Box<dyn AuthorityReadSnapshot>,
        after_payload: impl FnOnce() -> usize,
        deadline: Option<Deadline>,
    ) -> Result<Option<OwnedRetentionCommitAdmission>> {
        let Some(mut admission) =
            self.prepare_commit_inner(record, before, after_payload, deadline, true)?
        else {
            return Ok(None);
        };
        let owner = OwnedRetentionCommitAdmission {
            runtime: self.clone(),
            nonce: admission.nonce,
            deadline,
            transferred: false,
        };
        // Transfer the original slot, not its publication or dynamic metadata.
        admission.installed = true;
        Ok(Some(owner))
    }
}

impl OwnedRetentionCommitAdmission {
    /// Borrowed, I/O-free final preflight. No descriptor/config clones.
    pub(in crate::engine) fn require_current(
        &self,
        runtime: &Arc<ActiveRetentionRuntime>,
        catalog: &RetentionCatalog,
        head: CommitSeq,
        record: &DurableRecord,
    ) -> Result<()> {
        if let Some(deadline) = self.deadline {
            deadline.check().map_err(runtime_error)?;
        }
        if !Arc::ptr_eq(&self.runtime, runtime) {
            return Err(commit_error(
                "retention admission belongs to another Runtime",
            ));
        }
        let state = self.runtime.read()?;
        let slot = state
            .commit
            .as_ref()
            .filter(|s| s.nonce == self.nonce && !s.durable)
            .ok_or_else(|| commit_error("retention admission lost its original slot"))?;
        let prepared = slot
            .prepared
            .as_ref()
            .ok_or_else(|| commit_error("retention preparation is incomplete"))?;
        let installed = state
            .installed
            .as_ref()
            .ok_or_else(|| commit_error("retention runtime disappeared"))?;
        if state.fenced_code.is_some()
            || state.opening.is_some()
            || installed.durable_head != head
            || prepared.previous.watermark() != head
            || installed.provider.watermark().delta_seq != head
            || installed.catalog_record.descriptor.generation != prepared.generation
            || !Arc::ptr_eq(&installed.provider, &prepared.provider)
            || !catalog
                .matches_active(&installed.catalog_record)
                .map_err(runtime_error)?
            || prepared.commit_seq.0 != record.commit_seq()
            || prepared.digest != record_digest(record)?
        {
            return Err(commit_error(
                "retention original record, catalog or authority parent changed",
            ));
        }
        Ok(())
    }

    /// The enclosing WAL owner supplies the actually persisted original record.
    /// An invalid receipt cannot consume the slot or authorize publication.
    pub(in crate::engine) fn into_durable(
        mut self,
        record: &DurableRecord,
    ) -> Result<DurableRetentionCommit> {
        let mut state = self.runtime.write()?;
        let slot = state
            .commit
            .as_mut()
            .filter(|s| s.nonce == self.nonce && !s.durable)
            .ok_or_else(|| commit_error("retention durable handoff lost its original slot"))?;
        let prepared = slot
            .prepared
            .as_ref()
            .ok_or_else(|| commit_error("retention preparation is incomplete"))?;
        if prepared.commit_seq.0 != record.commit_seq()
            || prepared.digest != record_digest(record)?
            || prepared.after_proof.is_none()
            || prepared.expected_lineage.is_none()
        {
            return Err(commit_error(
                "retention durable record differs from its original admission",
            ));
        }
        slot.durable = true;
        self.transferred = true;
        Ok(DurableRetentionCommit {
            runtime: self.runtime.clone(),
            nonce: self.nonce,
            completed: false,
        })
    }
}

impl Drop for OwnedRetentionCommitAdmission {
    fn drop(&mut self) {
        if !self.transferred {
            // Reuse exactly the original nonce-aware cancellation mechanism.
            drop(RetentionCommitAdmission {
                runtime: &self.runtime,
                nonce: self.nonce,
                installed: false,
            });
        }
    }
}

impl DurableRetentionCommit {
    /// Borrowed final certification under the actual mutation gate. The
    /// returned owner no longer borrows Catalog, so all subsequent point I/O
    /// can run outside Engine while the caller retains its pending-ready fence.
    pub(in crate::engine) fn certify(
        self,
        catalog: &RetentionCatalog,
        head: CommitSeq,
    ) -> Result<CertifiedRetentionCommit> {
        {
            let state = self.runtime.read()?;
            let slot = state
                .commit
                .as_ref()
                .filter(|s| s.nonce == self.nonce && s.durable)
                .ok_or_else(|| commit_error("retention certification lost its durable slot"))?;
            let prepared = slot
                .prepared
                .as_ref()
                .ok_or_else(|| commit_error("retention durable preparation disappeared"))?;
            let installed = state
                .installed
                .as_ref()
                .ok_or_else(|| commit_error("retention runtime disappeared"))?;
            if prepared.commit_seq != head
                || state.fenced_code.is_some()
                || state.opening.is_some()
                || installed.catalog_record.descriptor.generation != prepared.generation
                || !Arc::ptr_eq(&installed.provider, &prepared.provider)
                || installed.durable_head != prepared.previous.watermark()
                || !catalog
                    .matches_active(&installed.catalog_record)
                    .map_err(runtime_error)?
            {
                return Err(commit_error(
                    "retention durable catalog or original parent changed",
                ));
            }
        }
        Ok(CertifiedRetentionCommit {
            durable: self,
            head,
        })
    }

    fn finish_inner(
        &self,
        head: CommitSeq,
        repository: &dyn AuthorityRepository,
    ) -> Result<RetentionCommitSync> {
        let mut prepared = {
            let mut state = self.runtime.write()?;
            let slot = state
                .commit
                .as_mut()
                .filter(|s| s.nonce == self.nonce && s.durable)
                .ok_or_else(|| commit_error("retention verification lost its durable slot"))?;
            slot.prepared
                .take()
                .ok_or_else(|| commit_error("retention durable preparation already consumed"))?
        };
        let _cleanup = RetentionCommitAdmission {
            runtime: &self.runtime,
            nonce: self.nonce,
            installed: false,
        };
        {
            let state = self.runtime.read()?;
            let installed = state
                .installed
                .as_ref()
                .ok_or_else(|| commit_error("retention runtime disappeared"))?;
            if state.fenced_code.is_some()
                || state.opening.is_some()
                || prepared.commit_seq != head
                || installed.catalog_record.descriptor.generation != prepared.generation
                || !Arc::ptr_eq(&installed.provider, &prepared.provider)
                || installed.durable_head != prepared.previous.watermark()
                || installed.provider.watermark().delta_seq != installed.durable_head
            {
                return Err(commit_error(
                    "retention durable instance or authority head changed",
                ));
            }
        }
        let memory = &prepared.verification;
        let _scratch = memory
            .reserve(
                projection_scratch_bytes(self.runtime.config.maximum_delta_mutations_per_commit)
                    .map_err(runtime_error)?,
            )
            .map_err(runtime_error)?;
        let after = repository.capture_authority(head.0, head.0)?;
        let mut point = EvidencePointRead {
            memory,
            maximum_payload_bytes: prepared.maximum_payload_bytes,
            deadline: None,
            work: &mut prepared.work,
        };
        prepared
            .after_proof
            .as_ref()
            .ok_or_else(|| commit_error("retention compact proof disappeared"))?
            .verify(
                after.as_ref(),
                self.runtime.config.maximum_delta_mutations_per_commit,
                &mut ProjectionRead::bounded(&mut point),
            )?;
        let lineage = prepared
            .expected_lineage
            .ok_or_else(|| commit_error("retention expected lineage disappeared"))?;
        self.runtime.publish_prepared(prepared, self.nonce, lineage)
    }
}

impl CertifiedRetentionCommit {
    /// The original prepaid transaction ledger spans this unlocked tail.
    pub(in crate::engine) fn finish(
        mut self,
        repository: &dyn AuthorityRepository,
    ) -> Result<RetentionCommitSync> {
        let result = self.durable.finish_inner(self.head, repository);
        if let Err(error) = &result {
            self.durable.runtime.fence(error)?;
        }
        self.durable.completed = true;
        result
    }
}

impl Drop for DurableRetentionCommit {
    fn drop(&mut self) {
        if !self.completed {
            let _ = self.runtime.fence(&commit_error(
                "durable retention owner abandoned before verified publication",
            ));
        }
    }
}

#[cfg(test)]
mod tests;
