//! An owned writer lease and paid shadow can cross WAL I/O without a tree lock.
use std::mem::size_of;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, TryLockError};

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_retention_api::delta::{
    PreparedRetentionDeltaBatch, RetentionDeltaLineage, RetentionDeltaPublication,
};
use cognivium_types::CommitSeq;

use super::config::{RetentionDeltaConfig, contract, limit};
use super::state::RetentionDeltaState;

const ALLOCATION_OVERHEAD: usize = 4 * size_of::<usize>();

pub(super) const fn coordinator_bytes() -> usize {
    size_of::<PublicationState>() + 2 * size_of::<usize>() + ALLOCATION_OVERHEAD
}

#[derive(Debug)]
pub(super) struct PublicationState {
    pub(super) watermark: AtomicU64,
    pub(super) state: RwLock<RetentionDeltaState>,
    writer: Mutex<bool>,
    released: Condvar,
    // Last: destroy roots, locks and their backing before refunding this Arc.
    _charge: MemoryReservation,
}

impl PublicationState {
    pub(super) fn new(base_seq: CommitSeq, memory: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let charge = memory.reserve(coordinator_bytes())?;
        Ok(Arc::new(Self {
            watermark: AtomicU64::new(base_seq.0),
            state: RwLock::new(RetentionDeltaState::empty(
                RetentionDeltaLineage::initial(base_seq),
                memory.clone(),
            )),
            writer: Mutex::new(false),
            released: Condvar::new(),
            _charge: charge,
        }))
    }
}

#[derive(Debug)]
pub(super) struct WriterPermit {
    inner: Arc<PublicationState>,
}

impl WriterPermit {
    pub(super) fn acquire(inner: &Arc<PublicationState>, deadline: Deadline) -> Result<Self> {
        deadline.check()?;
        let mut held = if deadline == Deadline::unbounded() {
            inner.writer.lock().map_err(|_| poisoned())?
        } else {
            inner.writer.try_lock().map_err(|error| match error {
                TryLockError::WouldBlock => busy(),
                TryLockError::Poisoned(_) => poisoned(),
            })?
        };
        while *held {
            if deadline != Deadline::unbounded() {
                return Err(busy());
            }
            held = inner.released.wait(held).map_err(|_| poisoned())?;
        }
        deadline.check()?;
        *held = true;
        Ok(Self {
            inner: inner.clone(),
        })
    }
}

impl Drop for WriterPermit {
    fn drop(&mut self) {
        let mut held = self
            .inner
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *held = false;
        self.inner.released.notify_one();
    }
}

#[derive(Debug)]
struct PreparedPublication {
    // Drop the shadow before releasing the writer, and the ticket charge last.
    shadow: Option<RetentionDeltaState>,
    expected_lineage: RetentionDeltaLineage,
    next_lineage: RetentionDeltaLineage,
    writer: WriterPermit,
    _charge: MemoryReservation,
}

impl RetentionDeltaPublication for PreparedPublication {
    fn expected_previous(&self) -> CommitSeq {
        self.expected_lineage.watermark()
    }
    fn commit_seq(&self) -> CommitSeq {
        self.next_lineage.watermark()
    }
    fn lineage(&self) -> RetentionDeltaLineage {
        self.next_lineage
    }

    fn publish(mut self: Box<Self>) -> Result<CommitSeq> {
        let inner = &self.writer.inner;
        // No allocation, positive reservation or original caller-deadline check.
        let mut current = inner.state.write().map_err(|_| poisoned())?;
        if current.lineage() != self.expected_lineage {
            return Err(contract("prepared publication lost its original lineage"));
        }
        let shadow = self
            .shadow
            .take()
            .ok_or_else(|| contract("publication has no prepared root"))?;
        let old = std::mem::replace(&mut *current, shadow);
        let commit_seq = self.next_lineage.watermark();
        inner.watermark.store(commit_seq.0, Ordering::Release);
        drop(current);
        drop(old);
        Ok(commit_seq)
    }
}

pub(super) fn prepare(
    inner: &Arc<PublicationState>,
    parent: &SharedMemoryBudget,
    config: RetentionDeltaConfig,
    batch: PreparedRetentionDeltaBatch,
    deadline: Deadline,
) -> Result<Box<dyn RetentionDeltaPublication>> {
    deadline.check()?;
    if !batch.shares_parent_memory(parent) {
        return Err(contract(
            "retention delta preparation uses a different parent memory",
        ));
    }
    if batch.len() > config.maximum_batch_mutations {
        return Err(limit("retention delta batch exceeds its mutation limit"));
    }
    let charge = parent.reserve(size_of::<PreparedPublication>() + ALLOCATION_OVERHEAD)?;
    let writer = WriterPermit::acquire(inner, deadline)?;
    let mut shadow = if deadline == Deadline::unbounded() {
        inner.state.read().map_err(|_| poisoned())?.clone()
    } else {
        inner
            .state
            .try_read()
            .map_err(|error| match error {
                TryLockError::WouldBlock => busy(),
                TryLockError::Poisoned(_) => poisoned(),
            })?
            .clone()
    };
    let expected_lineage = shadow.lineage();
    shadow = build_shadow(shadow, batch, config, deadline)?;
    let next_lineage = shadow.lineage();
    Ok(Box::new(PreparedPublication {
        shadow: Some(shadow),
        expected_lineage,
        next_lineage,
        writer,
        _charge: charge,
    }))
}

pub(super) fn build_shadow(
    mut shadow: RetentionDeltaState,
    batch: PreparedRetentionDeltaBatch,
    config: RetentionDeltaConfig,
    deadline: Deadline,
) -> Result<RetentionDeltaState> {
    let next_lineage = shadow.lineage().advance(&batch, deadline)?;
    let mut entries = shadow.len();
    batch.visit_owned(|table, key, record, heap_bytes| {
        deadline.check()?;
        if shadow.table(table).get(&key).is_none() {
            entries = entries
                .checked_add(1)
                .ok_or_else(|| limit("retention delta entry count overflow"))?;
            if entries > config.maximum_entries {
                return Err(limit("retention delta overlay exceeds its entry limit"));
            }
        }
        shadow
            .table_mut(table)
            .try_insert_with(key, heap_bytes, || record)
    })?;
    deadline.check()?;
    shadow.set_lineage(next_lineage);
    Ok(shadow)
}

fn poisoned() -> StableError {
    StableError::new("LOCK_POISONED", "retention delta lock poisoned")
}
fn busy() -> StableError {
    StableError {
        code: "RETENTION_DELTA_BUSY".into(),
        message: "retention delta is busy".into(),
        retryable: true,
    }
}
