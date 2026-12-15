//! One original-parent merge without writer exclusion during external work.
use super::*;
use crate::transaction;
use std::time::Instant;

impl LocalStorage {
    pub(crate) fn compact_encrypted_captured(
        &self,
        expected: Option<(CommitSeq, &Arc<crate::read_view::FileReadView>)>,
    ) -> Result<Option<Arc<crate::read_view::FileReadView>>> {
        self.require_writable()?;
        let _context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        let mut runtime = self.lock_encrypted_runtime()?;
        let started = Instant::now();
        let (previous, captured_head, plan, total) = {
            let _maintenance = self.lock_maintenance()?;
            let state = self.read_state()?;
            if expected.is_some_and(|(head, view)| {
                state.head != head || !Arc::ptr_eq(&state.file_view, view)
            }) {
                return Err(transaction::pressure_stale());
            }
            let Some(plan) = self.select_compaction(&state)? else {
                return Ok(None);
            };
            (
                state.file_view.clone(),
                state.head,
                plan,
                state
                    .compactions_total
                    .checked_add(1)
                    .ok_or_else(|| limit("encrypted compaction counter overflow"))?,
            )
        };
        if runtime.manifest.logical != previous.manifest {
            return Err(corrupt(
                "encrypted compaction physical and logical views differ",
            ));
        }
        let fees = runtime.prepay_compaction(&previous, plan)?;
        let (manifest, file_view) = runtime.with_owner(self, |owner, physical| {
            let admitted = owner.admit_compaction(physical, &previous, plan, Some(fees))?;
            let mut publication = None;
            let mut prepared = owner.prepare_compaction(admitted, || {
                publication = Some(
                    self.publication_fence
                        .begin_io(PublicationPhase::DataWrite)?,
                );
                Ok(())
            })?;
            let mut publication = publication
                .ok_or_else(|| corrupt("encrypted compaction skipped creation responsibility"))?;
            self.publication_hooks
                .hit(FaultPoint::EncryptedRunPrepared)?;
            // A writer may have arrived during Data generation/encoding. Avoid
            // reopening and synchronizing a Run, or generating Control keys,
            // when the original handoff is already busy. Release this probe
            // immediately; the final admission below still protects publication.
            if let Err(error) = self.lock_maintenance().map(drop) {
                if !matches!(
                    error.code.as_str(),
                    "STORAGE_WRITE_PENDING" | "STORAGE_MAINTENANCE_BUSY"
                ) {
                    return Err(error);
                }
                owner.discard_prepared_compaction(&prepared, || {
                    self.publication_hooks
                        .hit(FaultPoint::EncryptedRunDiscarded)
                })?;
                publication.complete();
                return Err(error);
            }
            // All data authentication and both Control key generations precede
            // writer exclusion. The original physical runtime stays captured.
            let control = owner.prepare_compaction_control(physical, &mut prepared)?;
            let admission = self.lock_maintenance().and_then(|guard| {
                let permit = self
                    .prepared_gate
                    .try_acquire()
                    .ok_or_else(transaction::pending)?;
                Ok((guard, permit))
            });
            let (_maintenance, _permit) = match admission {
                Ok(admission) => admission,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "STORAGE_WRITE_PENDING" | "STORAGE_MAINTENANCE_BUSY"
                    ) =>
                {
                    drop(control);
                    owner.discard_prepared_compaction(&prepared, || {
                        self.publication_hooks
                            .hit(FaultPoint::EncryptedRunDiscarded)
                    })?;
                    publication.complete();
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            let (head, stale_request) = {
                let state = self.read_state()?;
                if !Arc::ptr_eq(&state.file_view, &previous) || state.head < captured_head {
                    return Err(corrupt(
                        "encrypted compaction lost its captured physical parent",
                    ));
                }
                (
                    state.head,
                    expected.is_some() && state.head != captured_head,
                )
            };
            if stale_request {
                drop(control);
                owner.discard_prepared_compaction(&prepared, || {
                    self.publication_hooks
                        .hit(FaultPoint::EncryptedRunDiscarded)
                })?;
                publication.complete();
                return Err(transaction::pressure_stale());
            }
            let file_view = control.file_view();
            publication.at(PublicationPhase::PointerReplace);
            owner.publish_prepared_control(control, &|point| {
                use crate::encrypted_manifest::files::FaultPoint as ControlPoint;
                self.publication_hooks.hit(match point {
                    ControlPoint::SlotFileSynced => FaultPoint::EncryptedCompactionSlotFileSynced,
                    ControlPoint::SlotReplaced => FaultPoint::EncryptedCompactionSlotReplaced,
                    ControlPoint::SlotDirectorySynced => {
                        FaultPoint::EncryptedCompactionSlotDirectorySynced
                    }
                    ControlPoint::HeadFileSynced => FaultPoint::EncryptedCompactionHeadFileSynced,
                    ControlPoint::HeadReplaced => FaultPoint::EncryptedCompactionHeadReplaced,
                    ControlPoint::HeadDirectorySynced => {
                        FaultPoint::EncryptedCompactionHeadDirectorySynced
                    }
                })
            })?;
            self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            if state.head != head || !Arc::ptr_eq(&state.file_view, &previous) {
                return Err(corrupt(
                    "encrypted compaction handoff lost writer exclusion",
                ));
            }
            let old_view = std::mem::replace(&mut state.file_view, file_view.clone());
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
            Ok((prepared.manifest, file_view))
        })?;
        runtime.invalidate_backup(manifest);
        Ok(Some(file_view))
    }
}
