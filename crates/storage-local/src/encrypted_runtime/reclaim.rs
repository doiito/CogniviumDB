//! Public reclaim uses the original maintenance permit and detached owner.
use super::*;
use crate::StorageReclaimReport;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReclaimAdmission {
    AlreadyHeld,
    AfterPreparation,
}

impl LocalStorage {
    pub(crate) fn reclaim_encrypted_locked(&self) -> Result<StorageReclaimReport> {
        self.reclaim_encrypted(ReclaimAdmission::AlreadyHeld)
    }

    pub(super) fn reclaim_encrypted_after_commit(&self) -> Result<StorageReclaimReport> {
        let _context = cognivium_resource_governor::IoContext::maintenance().enter()?;
        self.reclaim_encrypted(ReclaimAdmission::AfterPreparation)
    }

    fn reclaim_encrypted(&self, admission: ReclaimAdmission) -> Result<StorageReclaimReport> {
        let mut runtime = self.lock_encrypted_runtime()?;
        let previous = self.read_state()?.file_view.clone();
        let paid = runtime
            .owner
            .as_ref()
            .ok_or_else(incomplete)?
            .prepay_reclamation(&runtime.manifest, &previous, &runtime.memory)?;
        runtime
            .physical_metrics
            .record_lease_skips(paid.report().leased_skipped);
        if !paid.has_work() {
            return Ok(paid.report().clone());
        }
        let deferred = admission == ReclaimAdmission::AfterPreparation;
        let mut writer = None;
        let mut publication = None;
        let outcome = runtime.with_owner(self, |owner, _| {
            owner.reclaim_online(paid, &self.publication_hooks, deferred, || {
                if deferred {
                    let guard = self.lock_maintenance()?;
                    let permit = self
                        .prepared_gate
                        .try_acquire()
                        .ok_or_else(crate::transaction::pending)?;
                    if !Arc::ptr_eq(&self.read_state()?.file_view, &previous) {
                        return Err(crate::transaction::pressure_stale());
                    }
                    writer = Some((guard, permit));
                }
                publication = Some(
                    self.publication_fence
                        .begin_io(PublicationPhase::PointerReplace)?,
                );
                Ok(())
            })
        })?;
        let Some(mut publication) = publication else {
            return Ok(outcome.report);
        };
        self.publication_hooks.hit(FaultPoint::BeforeInstall)?;
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if !Arc::ptr_eq(&state.file_view, &previous) {
            return Err(corrupt("encrypted reclaim lost its captured view"));
        }
        let old = std::mem::replace(&mut state.file_view, outcome.file_view);
        publication.at(PublicationPhase::MemoryInstall);
        self.publication_hooks.hit(FaultPoint::Installed)?;
        publication.complete();
        drop(state);
        drop(old);
        runtime.invalidate_backup(outcome.manifest);
        drop(writer);
        Ok(outcome.report)
    }
}

#[cfg(test)]
impl EncryptedRuntime {
    // Measure the actual original-account ticket without exposing its owner or
    // reproducing its fee formula in the resource-pressure contract.
    pub(crate) fn test_reclamation_prepayment_bytes(
        &self,
        view: &Arc<crate::read_view::FileReadView>,
    ) -> Result<usize> {
        let before = self.memory.usage().used;
        let paid = self
            .owner
            .as_ref()
            .ok_or_else(incomplete)?
            .prepay_reclamation(&self.manifest, view, &self.memory)?;
        assert!(paid.has_work());
        Ok(self.memory.usage().used - before)
    }
}
