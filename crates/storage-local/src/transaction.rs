//! Candidate allocations precede the durable receipt. Publication consumes them.
use cognivium_common::ExclusivePermit;

use crate::*;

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum CandidateMode {
    DurableMaintenance,
    MemoryOnlyReplay,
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
        let _maintenance = self.lock_maintenance()?;
        let permit = self.prepared_gate.try_acquire().ok_or_else(pending)?;
        self.validate_batch(batch)?;
        let seq = self
            .read_state()?
            .head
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
                    return Ok(Box::new(Prepared {
                        candidate,
                        seq,
                        manifest_generation,
                        mutation_count: rows.len(),
                        permit,
                    }));
                }
                Err(error)
                    if mode == CandidateMode::DurableMaintenance
                        && error.code == "STORAGE_BACKPRESSURE"
                        && attempt == 0 =>
                {
                    self.compact_until_stable_locked()?;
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
    }

    pub(crate) fn publish_replay_candidate(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
    ) -> Result<()> {
        self.publish_candidate_mode(write, receipt, CandidateMode::MemoryOnlyReplay)
    }

    fn publish_candidate_mode(
        &self,
        write: Box<dyn PreparedWrite>,
        receipt: CommitReceipt,
        mode: CandidateMode,
    ) -> Result<()> {
        self.ensure_write_healthy()?;
        let prepared = write.into_any().downcast::<Prepared>().map_err(|_| {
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
        let _maintenance = self.lock_maintenance_raw()?;
        self.ensure_write_healthy()?;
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
        let Prepared {
            candidate, permit, ..
        } = *prepared;
        state.delta = candidate;
        state.head = receipt.commit_seq;
        let should_freeze = state.delta.len() >= self.config.freeze_rows
            || state.delta.logical_bytes() >= self.config.freeze_bytes;
        drop(state);
        drop(permit);
        // Committed visibility is not rolled back if optional file maintenance fails.
        if mode == CandidateMode::DurableMaintenance
            && should_freeze
            && let Err(error) = self
                .freeze_locked()
                .and_then(|_| self.compact_until_stable_locked().map(|_| ()))
        {
            self.record_maintenance_error(&error)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod bench;
#[cfg(test)]
mod tests;
