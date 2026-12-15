//! Explicit encrypted maintenance retains its original maintenance exclusion.
use super::*;

impl LocalStorage {
    pub(crate) fn freeze_encrypted_locked(&self) -> Result<bool> {
        let _context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let (previous, start, end, rows, mut next_delta) = {
            let state = self.read_state()?;
            if state.head == state.file_view.manifest.durable_delta_watermark {
                return Ok(false);
            }
            let start = state
                .file_view
                .manifest
                .durable_delta_watermark
                .0
                .checked_add(1)
                .map(CommitSeq)
                .ok_or_else(|| limit("encrypted Delta coverage exhausted"))?;
            (
                state.file_view.clone(),
                start,
                state.head,
                state.delta.snapshot(),
                state.delta.clone(),
            )
        };
        // Build from the original lineage outside State; keep its old owners
        // pinned through the final installation and release them outside State.
        next_delta.remove_through(end)?;
        let mut runtime = self.lock_encrypted_runtime()?;
        if runtime.manifest.logical != previous.manifest {
            return Err(corrupt(
                "encrypted Storage physical and logical views differ",
            ));
        }
        let publication = runtime.with_owner(self, |owner, physical| {
            let (prepared, mut publication) = owner.prepare_fenced_delta_freeze(
                physical,
                start,
                end,
                rows.cursor()
                    .filter(|row| row.commit_seq <= end)
                    .map(|row| (**row).clone()),
                &self.publication_fence,
            )?;
            self.publication_hooks
                .hit(FaultPoint::EncryptedRunPrepared)?;
            let freezes_total = {
                let state = self.read_state()?;
                if !Arc::ptr_eq(&state.file_view, &previous) || state.head != end {
                    return Err(corrupt(
                        "encrypted Storage state changed during Delta freeze",
                    ));
                }
                state
                    .freezes_total
                    .checked_add(1)
                    .ok_or_else(|| limit("encrypted freeze counter overflow"))?
            };
            // The caller still owns its original maintenance/valid permit.
            // All Control preparation, provider work and durable I/O run here,
            // before taking State for the final authenticated view handoff.
            publication.at(PublicationPhase::PointerReplace);
            let file_view = owner.publish_prepared_delta(physical, &prepared)?;
            self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            if !Arc::ptr_eq(&state.file_view, &previous) || state.head != end {
                return Err(corrupt(
                    "encrypted Storage state changed before Delta freeze install",
                ));
            }
            let old_view = std::mem::replace(&mut state.file_view, file_view.clone());
            let old_delta = std::mem::replace(&mut state.delta, next_delta);
            state.freezes_total = freezes_total;
            state.last_error_code = None;
            publication.at(PublicationPhase::MemoryInstall);
            self.publication_hooks.hit(FaultPoint::Installed)?;
            publication.complete();
            drop(state);
            drop((old_delta, old_view));
            Ok(prepared.into_publication(file_view))
        })?;
        runtime.invalidate_backup(publication.manifest);
        Ok(true)
    }
}
