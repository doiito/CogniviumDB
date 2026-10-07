use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{RwLock, TryLockError};

use cognivium_common::{
    Deadline, MemoryReservation, MemoryUsage, ResourceBudget, Result, SharedMemoryBudget,
    StableError,
};
use cognivium_types::CommitSeq;

use crate::format::{RetentionKey, RetentionTable};
use cognivium_retention_api::delta::{
    PreparedRetentionDeltaBatch, RetentionDeltaLineage, RetentionDeltaTarget, validate_record,
};

use super::config::{RetentionDeltaConfig, contract, corrupt, limit};
use super::model::RetentionDeltaBatch;
use super::state::{RetentionDeltaSnapshot, RetentionDeltaState};

#[derive(Debug)]
pub struct RetentionDeltaStore {
    base_seq: CommitSeq,
    config: RetentionDeltaConfig,
    parent_memory: SharedMemoryBudget,
    memory: SharedMemoryBudget,
    watermark: AtomicU64,
    state: RwLock<RetentionDeltaState>,
}

impl RetentionDeltaStore {
    pub fn new(
        base_seq: CommitSeq,
        config: RetentionDeltaConfig,
        parent_memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        config.validate()?;
        let memory = parent_memory.child(config.maximum_overlay_bytes);
        Ok(Self {
            base_seq,
            config,
            parent_memory: parent_memory.clone(),
            watermark: AtomicU64::new(base_seq.0),
            state: RwLock::new(RetentionDeltaState::empty(
                RetentionDeltaLineage::initial(base_seq),
                memory.clone(),
            )),
            memory,
        })
    }

    pub fn snapshot(&self) -> Result<RetentionDeltaSnapshot> {
        Ok(RetentionDeltaSnapshot::new(self.read()?.clone()))
    }

    pub fn memory_usage(&self) -> MemoryUsage {
        self.memory.usage()
    }

    pub const fn base_seq(&self) -> CommitSeq {
        self.base_seq
    }

    pub fn watermark(&self) -> CommitSeq {
        CommitSeq(self.watermark.load(Ordering::Acquire))
    }

    pub fn config(&self) -> RetentionDeltaConfig {
        self.config
    }

    pub fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.parent_memory.shares_account(memory)
    }

    pub fn lineage(&self) -> Result<RetentionDeltaLineage> {
        Ok(self.read()?.lineage())
    }

    pub fn apply(&self, batch: &RetentionDeltaBatch) -> Result<CommitSeq> {
        let deadline = Deadline::unbounded();
        let prepared = PreparedRetentionDeltaBatch::prepare(
            batch,
            self.config.maximum_batch_mutations,
            &self.parent_memory,
            deadline,
        )?;
        self.apply_prepared(prepared, deadline)
    }

    fn apply_prepared_batch(
        &self,
        batch: PreparedRetentionDeltaBatch,
        deadline: Deadline,
    ) -> Result<CommitSeq> {
        deadline.check()?;
        if !batch.shares_parent_memory(&self.parent_memory) {
            return Err(contract(
                "retention delta preparation uses a different parent memory",
            ));
        }
        if batch.len() > self.config.maximum_batch_mutations {
            return Err(limit("retention delta batch exceeds its mutation limit"));
        }
        let mut current = self.write_for(deadline)?;
        let next_lineage = current.lineage().advance(&batch, deadline)?;
        let commit_seq = batch.commit_seq();
        let mut final_entries = current.len();
        let mut shadow = current.clone();
        batch.visit_owned(|table, key, record, heap_bytes| {
            deadline.check()?;
            if shadow.table(table).get(&key).is_none() {
                final_entries = final_entries
                    .checked_add(1)
                    .ok_or_else(|| limit("retention delta entry count overflow"))?;
                if final_entries > self.config.maximum_entries {
                    return Err(limit("retention delta overlay exceeds its entry limit"));
                }
            }
            shadow
                .table_mut(table)
                .try_insert_with(key, heap_bytes, || record)
        })?;
        deadline.check()?;
        shadow.set_lineage(next_lineage);
        *current = shadow;
        self.watermark.store(commit_seq.0, Ordering::Release);
        Ok(commit_seq)
    }

    pub fn verify(&self, budget: &mut ResourceBudget) -> Result<()> {
        let snapshot = self.snapshot()?;
        self.verify_snapshot(&snapshot, budget)
    }

    pub(crate) fn verify_snapshot(
        &self,
        snapshot: &RetentionDeltaSnapshot,
        budget: &mut ResourceBudget,
    ) -> Result<()> {
        let _scratch = self
            .parent_memory
            .reserve(self.config.verify_scratch_bytes()?)?;
        let mut checked = 0_usize;
        for table in [
            RetentionTable::Schedule,
            RetentionTable::Chunk,
            RetentionTable::Evidence,
            RetentionTable::Claim,
        ] {
            let range = crate::query::RetentionRange::all(table);
            let mut previous: Option<Vec<u8>> = None;
            for entry in snapshot.range(&range) {
                budget.check_deadline()?;
                budget.consume_candidates(1)?;
                let key = RetentionKey::decode(table, entry.encoded_key())?;
                if key.encode()?.as_slice() != entry.encoded_key()
                    || previous
                        .as_ref()
                        .is_some_and(|value| value.as_slice() >= entry.encoded_key())
                {
                    return Err(corrupt(
                        "retention delta keys are not canonical and ordered",
                    ));
                }
                if let Some(record) = entry.record() {
                    validate_record(record, snapshot.watermark())?;
                    if record.table() != table
                        || record.key() != &key
                        || record.encode_key()?.as_slice() != entry.encoded_key()
                    {
                        return Err(corrupt("retention delta record binding is invalid"));
                    }
                }
                previous = Some(entry.encoded_key().to_vec());
                checked = checked
                    .checked_add(1)
                    .ok_or_else(|| limit("retention delta verification count overflow"))?;
            }
        }
        if checked != snapshot.len() {
            return Err(corrupt("retention delta table counts disagree"));
        }
        Ok(())
    }

    pub(crate) fn reserve_read(&self, concurrent_cursors: usize) -> Result<MemoryReservation> {
        self.parent_memory
            .reserve(self.config.read_scratch_bytes(concurrent_cursors)?)
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, RetentionDeltaState>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "retention delta lock poisoned"))
    }

    fn write_for(
        &self,
        deadline: Deadline,
    ) -> Result<std::sync::RwLockWriteGuard<'_, RetentionDeltaState>> {
        // Already committed synchronous updates must not fence readiness merely
        // because a reader is briefly cloning a snapshot. Preserve their
        // unbounded wait; finite candidate work retains nonblocking admission.
        if deadline == Deadline::unbounded() {
            return self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "retention delta lock poisoned"));
        }
        deadline.check()?;
        self.state.try_write().map_err(|error| match error {
            TryLockError::WouldBlock => StableError {
                code: "RETENTION_DELTA_BUSY".into(),
                message: "retention delta is busy".into(),
                retryable: true,
            },
            TryLockError::Poisoned(_) => {
                StableError::new("LOCK_POISONED", "retention delta lock poisoned")
            }
        })
    }
}

impl RetentionDeltaTarget for RetentionDeltaStore {
    fn base_seq(&self) -> CommitSeq {
        self.base_seq()
    }
    fn watermark(&self) -> CommitSeq {
        self.watermark()
    }
    fn lineage(&self) -> Result<RetentionDeltaLineage> {
        self.lineage()
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.shares_parent_memory(memory)
    }
    fn maximum_batch_mutations(&self) -> usize {
        self.config.maximum_batch_mutations
    }
    fn apply_prepared(
        &self,
        batch: PreparedRetentionDeltaBatch,
        deadline: Deadline,
    ) -> Result<CommitSeq> {
        self.apply_prepared_batch(batch, deadline)
    }
    fn verify_delta(&self, budget: &mut ResourceBudget) -> Result<()> {
        self.verify(budget)
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
