//! One original Root visibility owner, including before the first Active exists.
//! This is a health fence, not another expensive-operation allowance.
use super::*;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

mod append;
mod witness;
pub(in crate::engine) use witness::{OriginalRetentionSwitchAppend, RetentionSwitchEpoch};

const PHASE_BITS: u32 = 2;
const MASK: u64 = (1 << PHASE_BITS) - 1;
const IDLE: u64 = 0;
const RESERVED: u64 = 1;
const WRITING: u64 = 2;
const DURABLE: u64 = 3;
const MAX_EPOCH: u64 = u64::MAX >> PHASE_BITS;

#[derive(Debug)]
pub(in crate::engine) struct RetentionSwitchVisibility {
    state: AtomicU64,
    fenced: AtomicBool,
    _memory: MemoryReservation,
}

/// Only the original Root coordinator can create this move-only responsibility.
/// It must eventually join the actual typed WAL/State/certificate consumer.
#[must_use = "cancel before writing, or complete the actual durable switch; uncertain Drop fences"]
pub(in crate::engine) struct RetentionSwitchVisibilityPermit {
    owner: Arc<RetentionSwitchVisibility>,
    epoch: u64,
    acknowledged: bool,
}

impl std::fmt::Debug for RetentionSwitchVisibilityPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RetentionSwitchVisibilityPermit { responsibility: opaque }")
    }
}

impl RetentionSwitchVisibility {
    pub(in crate::engine) fn new_shared(memory: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let memory = memory
            .reserve(Self::metadata_bytes())
            .map_err(storage_error)?;
        Ok(Arc::new(Self {
            state: AtomicU64::new(IDLE),
            fenced: AtomicBool::new(false),
            _memory: memory,
        }))
    }

    fn metadata_bytes() -> usize {
        // Arc control block plus its original coordinator field, all before allocation.
        std::mem::size_of::<Self>()
            + 2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<Arc<Self>>()
    }

    pub(super) fn require_idle(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(fenced());
        }
        match self.state.load(Ordering::Acquire) & MASK {
            IDLE => Ok(()),
            RESERVED => Err(busy(false)),
            WRITING | DURABLE => Err(busy(true)),
            _ => unreachable!("closed visibility phase"),
        }
    }

    pub(super) fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    fn begin(self: &Arc<Self>) -> Result<RetentionSwitchVisibilityPermit> {
        self.require_idle()?;
        let previous = self.state.load(Ordering::Acquire);
        if previous & MASK != IDLE {
            return Err(busy(false));
        }
        let epoch = (previous >> PHASE_BITS)
            .checked_add(1)
            .filter(|epoch| *epoch <= MAX_EPOCH)
            .ok_or_else(|| Error::Conflict("encrypted Retention switch epoch exhausted".into()))?;
        self.state
            .compare_exchange(
                previous,
                word(epoch, RESERVED),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| busy(false))?;
        let permit = RetentionSwitchVisibilityPermit {
            owner: self.clone(),
            epoch,
            acknowledged: false,
        };
        if self.is_fenced() {
            return Err(fenced());
        }
        Ok(permit)
    }
}

impl EncryptedCommitCoordinator {
    pub(in crate::engine) fn with_retention_switch_visibility(
        mut self,
        visibility: Arc<RetentionSwitchVisibility>,
    ) -> Self {
        self.retention_switch_visibility = Some(visibility);
        self
    }

    pub(in crate::engine) fn begin_retention_switch_visibility(
        &self,
    ) -> Result<RetentionSwitchVisibilityPermit> {
        self.require_healthy()?;
        self.retention_switch_visibility
            .as_ref()
            .ok_or_else(fenced)?
            .begin()
    }

    pub(in crate::engine) fn require_reserved_retention_switch(
        &self,
        permit: &RetentionSwitchVisibilityPermit,
    ) -> Result<()> {
        self.require_owned_switch_visibility(permit, RESERVED)
    }
    pub(in crate::engine) fn require_durable_retention_switch(
        &self,
        permit: &RetentionSwitchVisibilityPermit,
    ) -> Result<()> {
        self.require_owned_switch_visibility(permit, DURABLE)
    }

    fn require_owned_switch_visibility(
        &self,
        permit: &RetentionSwitchVisibilityPermit,
        phase: u64,
    ) -> Result<()> {
        if self.fenced
            || self.retention_tail_fenced()
            || self.retention_pending.is_some()
            || self
                .retention_switch_visibility
                .as_ref()
                .is_none_or(|owner| !Arc::ptr_eq(owner, &permit.owner))
        {
            return Err(fenced());
        }
        permit.require_phase(phase)
    }
}

impl RetentionSwitchVisibilityPermit {
    fn require_phase(&self, phase: u64) -> Result<()> {
        if self.acknowledged
            || self.owner.is_fenced()
            || self.owner.state.load(Ordering::Acquire) != word(self.epoch, phase)
        {
            return Err(fenced());
        }
        Ok(())
    }

    pub(in crate::engine) fn mark_writing(&mut self) -> Result<()> {
        self.require_phase(RESERVED)?;
        self.owner
            .state
            .compare_exchange(
                word(self.epoch, RESERVED),
                word(self.epoch, WRITING),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| fenced())?;
        Ok(())
    }

    /// Call only from the actual typed WAL receipt consumer; never from a report.
    pub(in crate::engine) fn mark_durable(&mut self) -> Result<()> {
        if self.require_phase(WRITING).is_err()
            || self
                .owner
                .state
                .compare_exchange(
                    word(self.epoch, WRITING),
                    word(self.epoch, DURABLE),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
        {
            self.owner.fenced.store(true, Ordering::Release);
            return Err(fenced());
        }
        Ok(())
    }

    // Kept inside the transaction core. The forthcoming typed final consumer
    // must validate real installation/heads before acknowledging this primitive.
    pub(super) fn acknowledge(mut self, coordinator: &EncryptedCommitCoordinator) -> Result<()> {
        coordinator.require_owned_switch_visibility(&self, DURABLE)?;
        self.owner
            .state
            .compare_exchange(
                word(self.epoch, DURABLE),
                word(self.epoch, IDLE),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map_err(|_| fenced())?;
        self.acknowledged = true;
        Ok(())
    }
}

impl Drop for RetentionSwitchVisibilityPermit {
    fn drop(&mut self) {
        if self.acknowledged {
            return;
        }
        let state = self.owner.state.load(Ordering::Acquire);
        if state >> PHASE_BITS != self.epoch {
            return;
        }
        match state & MASK {
            RESERVED => {
                let _ = self.owner.state.compare_exchange(
                    state,
                    word(self.epoch, IDLE),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
            WRITING | DURABLE => self.owner.fenced.store(true, Ordering::Release),
            _ => {}
        }
    }
}

fn word(epoch: u64, phase: u64) -> u64 {
    (epoch << PHASE_BITS) | phase
}
fn fenced() -> Error {
    Error::RecoveryRequired {
        code: "ENCRYPTED_RETENTION_SWITCH_FENCED".into(),
        message: "encrypted Retention switch requires authenticated reopen".into(),
    }
}
fn busy(durable_risk: bool) -> Error {
    Error::Backpressure {
        code: if durable_risk {
            "ENCRYPTED_RETENTION_SWITCH_PENDING"
        } else {
            "ENCRYPTED_RETENTION_SWITCH_BUSY"
        }
        .into(),
        message: "original encrypted Root is owned by its Retention switch".into(),
    }
}

#[cfg(test)]
mod tests;
