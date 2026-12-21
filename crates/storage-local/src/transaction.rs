//! Candidate allocations precede the durable receipt. Publication consumes them.
use std::sync::atomic::Ordering;

use cognivium_common::ExclusivePermit;

use crate::*;

mod detached;
pub(crate) mod online;
pub use detached::DetachedPreparedWrite;
mod pressure;
pub(crate) use pressure::stale as pressure_stale;
pub use pressure::{EncryptedPrepare, EncryptedPreparePressure};
mod published;
pub use published::EncryptedPublishedCommit;

struct Prepared {
    candidate: DeltaMemTable,
    seq: CommitSeq,
    manifest_generation: u64,
    mutation_count: usize,
    // Release admission only after candidate allocations have been dropped.
    permit: ExclusivePermit,
}

impl std::fmt::Debug for Prepared {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Prepared")
            .field("commit_seq", &self.seq)
            .field("manifest_generation", &self.manifest_generation)
            .field("mutation_count", &self.mutation_count)
            .finish_non_exhaustive()
    }
}

impl PreparedWrite for Prepared {
    fn mutation_count(&self) -> usize {
        self.mutation_count
    }
    fn commit_seq(&self) -> CommitSeq {
        self.seq
    }
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any + Send> {
        self
    }
}

pub(crate) fn pending() -> StableError {
    StableError {
        code: "STORAGE_WRITE_PENDING".into(),
        message: "a prepared write owns storage publication; retry after publish or cancellation"
            .into(),
        retryable: true,
    }
}

pub(crate) fn maintenance_busy() -> StableError {
    StableError {
        code: "STORAGE_MAINTENANCE_BUSY".into(),
        message: "storage maintenance is active; retry the original operation".into(),
        retryable: true,
    }
}

pub(crate) fn maintenance_lock_error<T>(error: std::sync::TryLockError<T>) -> StableError {
    match error {
        std::sync::TryLockError::WouldBlock => maintenance_busy(),
        std::sync::TryLockError::Poisoned(_) => {
            StableError::new("LOCK_POISONED", "storage maintenance lock poisoned")
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CandidateMode {
    DurableMaintenance,
    // The typed online owner holds its writer gate across the WAL. A
    // background builder owns maintenance but cannot publish its manifest.
    ConcurrentAppend,
    DeferredMaintenance,
    HeldDeferredMaintenance,
    MemoryOnlyReplay,
    PressureContinuation,
}

impl LocalStorage {
    pub(crate) fn prepare_candidate(
        &self,
        batch: &MutationBatch,
    ) -> Result<Box<dyn PreparedWrite>> {
        self.require_writable()?;
        self.prepare_candidate_mode(batch, CandidateMode::DurableMaintenance)
    }

    pub(crate) fn prepare_replay_candidate(
        &self,
        batch: &MutationBatch,
    ) -> Result<Box<dyn PreparedWrite>> {
        self.prepare_candidate_mode(batch, CandidateMode::MemoryOnlyReplay)
    }

    fn prepare_candidate_mode(
        &self,
        batch: &MutationBatch,
        mode: CandidateMode,
    ) -> Result<Box<dyn PreparedWrite>> {
        match self.prepare_candidate_attempt(batch, mode, None)? {
            EncryptedPrepare::Admitted(write) => Ok(write),
            EncryptedPrepare::Pressure(_) => Err(pressure::invalid()),
        }
    }

    fn prepare_candidate_attempt(
        &self,
        batch: &MutationBatch,
        mode: CandidateMode,
        expected: Option<(CommitSeq, &Arc<FileReadView>)>,
    ) -> Result<EncryptedPrepare> {
        let _maintenance = if mode == CandidateMode::ConcurrentAppend {
            None
        } else {
            Some(self.lock_maintenance()?)
        };
        if mode == CandidateMode::MemoryOnlyReplay
            && self.encrypted
            && !self.read_only
            && self.recovery_ready.load(Ordering::Acquire)
        {
            return Err(replay_complete());
        }
        let permit = self.prepared_gate.try_acquire().ok_or_else(pending)?;
        self.validate_batch(batch)?;
        let head = {
            let state = self.read_state()?;
            if expected.is_some_and(|(head, view)| {
                state.head != head || !Arc::ptr_eq(&state.file_view, view)
            }) {
                return Err(pressure::stale());
            }
            state.head
        };
        let seq = head
            .0
            .checked_add(1)
            .map(CommitSeq)
            .ok_or_else(|| limit("storage commit sequence exhausted"))?;
        let rows: Vec<_> = batch
            .mutations
            .iter()
            .map(|mutation| PhysicalRow {
                resource_id: mutation.resource_id.clone(),
                commit_seq: seq,
                type_url: mutation.type_url.clone(),
                schema_version: mutation.schema_version,
                operation: to_row_operation(mutation.operation),
                payload: mutation.payload.clone(),
            })
            .collect();
        for attempt in 0..2 {
            // On failure, this scope drops its root before attempting a flush.
            let built: Result<(DeltaMemTable, u64)> = (|| {
                let (mut candidate, generation) = {
                    let state = self.read_state()?;
                    (state.delta.clone(), state.file_view.manifest.generation)
                };
                candidate.apply(&rows)?;
                Ok((candidate, generation))
            })();
            match built {
                Ok((candidate, manifest_generation)) => {
                    return Ok(EncryptedPrepare::Admitted(Box::new(Prepared {
                        candidate,
                        seq,
                        manifest_generation,
                        mutation_count: rows.len(),
                        permit,
                    })));
                }
                Err(error)
                    if mode == CandidateMode::PressureContinuation
                        && error.code == "STORAGE_BACKPRESSURE" =>
                {
                    // Capture while this very maintenance/permit admission
                    // still excludes drift. No candidate or Delta snapshot
                    // escapes; all failed candidate allocations drop first.
                    return pressure::capture(self, batch, head, error)
                        .map(|ticket| EncryptedPrepare::Pressure(Box::new(ticket)));
                }
                Err(error)
                    if mode == CandidateMode::DurableMaintenance
                        && error.code == "STORAGE_BACKPRESSURE"
                        && attempt == 0 =>
                {
                    if !self.encrypted {
                        self.compact_until_stable_locked()?;
                    }
                    if !self.freeze_locked()? {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("bounded preparation retry returns on its final attempt")
    }

    pub(crate) fn publish_candidate(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
    ) -> Result<()> {
        self.require_writable()?;
        self.publish_candidate_mode(write, receipt, CandidateMode::DurableMaintenance)
            .map(|_| ())
    }

    pub(crate) fn publish_replay_candidate(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
    ) -> Result<()> {
        self.publish_candidate_mode(write, receipt, CandidateMode::MemoryOnlyReplay)
            .map(|_| ())
    }

    /// The encrypted coordinator must finish its original typed State/active
    /// tail, release Engine, then call finish_encrypted_commit_maintenance.
    pub fn publish_encrypted_commit_deferred(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
    ) -> Result<()> {
        self.require_encrypted_deferred()?;
        self.publish_candidate_mode(write, receipt, CandidateMode::DeferredMaintenance)
            .map(|_| ())
    }

    fn publish_candidate_mode(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
        mode: CandidateMode,
    ) -> Result<Option<Box<Prepared>>> {
        self.ensure_write_healthy()?;
        let mut prepared = write.into_any().downcast::<Prepared>().map_err(|_| {
            StableError::new(
                "INVALID_PREPARED_WRITE",
                "prepared write belongs to a different provider",
            )
        })?;
        if !prepared.permit.belongs_to(&self.prepared_gate) {
            return Err(StableError::new(
                "INVALID_PREPARED_WRITE",
                "prepared write belongs to a different storage instance",
            ));
        }
        // A previously admitted encrypted writer already owns the gate. Every
        // physical publisher excludes new admission with maintenance and checks
        // this gate; it cannot change a manifest until this writer releases it.
        // Waiting for maintenance here would invert that ordering after WAL.
        let maintenance = if (!self.encrypted && mode != CandidateMode::ConcurrentAppend)
            || mode == CandidateMode::MemoryOnlyReplay
        {
            Some(self.lock_maintenance_raw()?)
        } else {
            None
        };
        self.ensure_write_healthy()?;
        if mode == CandidateMode::MemoryOnlyReplay
            && self.encrypted
            && !self.read_only
            && self.recovery_ready.load(Ordering::Acquire)
        {
            return Err(replay_complete());
        }
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        if prepared.seq != receipt.commit_seq || state.head.0.checked_add(1) != Some(prepared.seq.0)
        {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                "receipt does not match the reserved next commit",
            ));
        }
        if receipt.durable_lsn == 0
            || state.file_view.manifest.generation != prepared.manifest_generation
        {
            return Err(StableError::new(
                "INVALID_PREPARED_WRITE",
                "receipt is not durable or prepared view changed",
            ));
        }
        if mode == CandidateMode::HeldDeferredMaintenance {
            // Keep exactly the admitted Box, gate and charged old Delta. No
            // allocation or new admission follows this actual publication.
            std::mem::swap(&mut state.delta, &mut prepared.candidate);
            state.head = receipt.commit_seq;
            drop(state);
            drop(maintenance);
            return Ok(Some(prepared));
        }
        let Prepared {
            candidate, permit, ..
        } = *prepared;
        state.delta = candidate;
        state.head = receipt.commit_seq;
        let should_freeze = self.should_freeze(&state.delta);
        drop(state);
        drop(permit);
        drop(maintenance);
        // Committed visibility is not rolled back if optional file maintenance fails.
        if mode == CandidateMode::DurableMaintenance
            && should_freeze
            && let Err(error) = (|| {
                let _maintenance = self.lock_maintenance()?;
                self.freeze_locked().and_then(|_| {
                    if self.encrypted {
                        Ok(())
                    } else {
                        self.compact_until_stable_locked().map(|_| ())
                    }
                })
            })()
        {
            self.record_maintenance_error(&error)?;
        }
        Ok(None)
    }

    fn should_freeze(&self, delta: &DeltaMemTable) -> bool {
        delta.len() >= self.config.freeze_rows || delta.logical_bytes() >= self.config.freeze_bytes
    }
}

fn replay_complete() -> StableError {
    StableError::new(
        "STORAGE_REPLAY_MODE",
        "encrypted writable replay already completed",
    )
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
