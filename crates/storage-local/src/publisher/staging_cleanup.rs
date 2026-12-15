//! A receipt for one staging object's durable removal before publication.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget};

#[derive(Debug)]
struct State {
    abandoned: AtomicBool,
    _memory: MemoryReservation,
}

pub(crate) struct CleanupReceipt(Arc<State>);

#[derive(Debug)]
pub(crate) struct CleanupTracker(Arc<State>);

impl CleanupReceipt {
    pub(crate) fn new(memory: &SharedMemoryBudget) -> Result<(Self, CleanupTracker)> {
        // The two reference counts precede the aligned payload of Arc<State>.
        let layout = std::alloc::Layout::new::<(usize, usize, State)>();
        let reservation = memory.reserve(layout.size())?;
        let state = Arc::new(State {
            abandoned: AtomicBool::new(false),
            _memory: reservation,
        });
        Ok((Self(state.clone()), CleanupTracker(state)))
    }

    pub(crate) fn abandoned(&self) -> bool {
        self.0.abandoned.load(Ordering::Acquire)
    }
}

impl CleanupTracker {
    pub(super) fn confirm(self) {
        self.0.abandoned.store(true, Ordering::Release);
    }
}
