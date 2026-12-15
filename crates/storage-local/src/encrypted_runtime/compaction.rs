//! Explicit encrypted compaction under the caller's original maintenance guard.
use super::*;
use std::time::Instant;

impl EncryptedRuntime {
    pub(crate) fn prepay_compaction(
        &self,
        view: &Arc<crate::read_view::FileReadView>,
        plan: crate::source_policy::MergePlan,
    ) -> Result<crate::encrypted_manifest::files::PrepaidCompactionFees> {
        self.owner
            .as_ref()
            .ok_or_else(incomplete)?
            .prepay_compaction(&self.manifest, view, plan, &self.memory)
    }
}

impl LocalStorage {
    pub(crate) fn compact_encrypted_locked(&self) -> Result<usize> {
        let mut runtime = self.lock_encrypted_runtime()?;
        let mut compacted = 0_usize;
        loop {
            let started = Instant::now();
            let (previous, head, plan, total) = {
                let state = self.read_state()?;
                let Some(plan) = self.select_compaction(&state)? else {
                    return Ok(compacted);
                };
                (
                    state.file_view.clone(),
                    state.head,
                    plan,
                    state
                        .compactions_total
                        .checked_add(1)
                        .ok_or_else(|| limit("compaction counter overflow"))?,
                )
            };
            let next_count = compacted
                .checked_add(1)
                .ok_or_else(|| limit("compaction count overflow"))?;
            if runtime.manifest.logical != previous.manifest {
                return Err(corrupt(
                    "encrypted Storage physical and logical views differ",
                ));
            }
            let fees = runtime.prepay_compaction(&previous, plan)?;
            let next = runtime.with_owner(self, |owner, physical| {
                let admitted = owner.admit_compaction(physical, &previous, plan, Some(fees))?;
                let mut publication = None;
                let mut prepared = owner.prepare_compaction(admitted, || {
                    publication = Some(
                        self.publication_fence
                            .begin_io(PublicationPhase::DataWrite)?,
                    );
                    Ok(())
                })?;
                let mut publication = publication.ok_or_else(|| {
                    corrupt("encrypted compaction skipped creation responsibility")
                })?;
                self.publication_hooks
                    .hit(FaultPoint::EncryptedRunPrepared)?;
                publication.at(PublicationPhase::PointerReplace);
                let file_view = owner.publish_prepared_compaction(physical, &mut prepared)?;
                self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
                let mut state = self.state.write().map_err(|_| {
                    StableError::new("LOCK_POISONED", "storage write lock poisoned")
                })?;
                if state.head != head || !Arc::ptr_eq(&state.file_view, &previous) {
                    return Err(corrupt("encrypted compaction lost its captured parent"));
                }
                let old_view = std::mem::replace(&mut state.file_view, file_view);
                self.record_compaction_statistics(
                    &mut state,
                    prepared.kind,
                    prepared.build,
                    total,
                    started,
                );
                publication.at(PublicationPhase::MemoryInstall);
                self.publication_hooks.hit(FaultPoint::Installed)?;
                publication.complete();
                drop(state);
                drop(old_view);
                Ok(prepared.manifest)
            })?;
            runtime.invalidate_backup(next);
            compacted = next_count;
        }
    }
}
