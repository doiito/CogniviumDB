//! Owned, bounded deadline cancellation. Callbacks must be short and nonblocking.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget, StableError};

pub(crate) const MAX_RUNS: usize = 64;
const STACK_BYTES: usize = 512 * 1024;
pub(crate) const RESERVED_BYTES: usize = STACK_BYTES + 64 * 1024;

pub(crate) trait Cancellation: Send + Sync + 'static {
    fn cancel(&self) -> Result<()>;
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct CancellationSnapshot {
    pub registrations_total: u64,
    pub active_registrations: usize,
    pub cancellation_attempts_total: u64,
    pub cancellation_errors_total: u64,
    pub faulted: bool,
}

struct Active<C> {
    deadline: Deadline,
    cancellation: Arc<C>,
}

struct State<C> {
    slots: [Option<Active<C>>; MAX_RUNS],
    maximum: usize,
    stopping: bool,
    counters: CancellationSnapshot,
}

struct Shared<C> {
    state: Mutex<State<C>>,
    changed: Condvar,
}

pub(crate) struct DeadlineWatchdog<C: Cancellation> {
    shared: Arc<Shared<C>>,
    worker: Option<JoinHandle<()>>,
    // Drop joins the worker before this reservation is returned.
    _memory: MemoryReservation,
}

impl<C: Cancellation> DeadlineWatchdog<C> {
    pub(crate) fn new(maximum: usize, memory: &SharedMemoryBudget) -> Result<Self> {
        if !(1..=MAX_RUNS).contains(&maximum) {
            return Err(error("native cancellation capacity is invalid"));
        }
        let reservation = memory.reserve(RESERVED_BYTES)?;
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                slots: std::array::from_fn(|_| None),
                maximum,
                stopping: false,
                counters: CancellationSnapshot::default(),
            }),
            changed: Condvar::new(),
        });
        let worker_shared = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("sparse-deadline".into())
            .stack_size(STACK_BYTES)
            .spawn(move || {
                if catch_unwind(AssertUnwindSafe(|| drive(&worker_shared))).is_err() {
                    let mut state = worker_shared
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    state.counters.faulted = true;
                    worker_shared.changed.notify_all();
                }
            })
            .map_err(|_| error("native cancellation worker could not start"))?;
        Ok(Self {
            shared,
            worker: Some(worker),
            _memory: reservation,
        })
    }

    pub(crate) fn register(
        &self,
        deadline: Deadline,
        cancellation: Arc<C>,
    ) -> Result<Registration<'_, C>> {
        deadline.check()?;
        let mut state = self
            .shared
            .state
            .lock()
            .map_err(|_| error("native cancellation state is unavailable"))?;
        if state.stopping || state.counters.faulted {
            return Err(error("native cancellation worker is unavailable"));
        }
        let index = state.slots[..state.maximum]
            .iter()
            .position(Option::is_none)
            .ok_or_else(|| error("native cancellation capacity is exhausted"))?;
        deadline.check()?;
        state.slots[index] = Some(Active {
            deadline,
            cancellation: Arc::clone(&cancellation),
        });
        state.counters.registrations_total = state.counters.registrations_total.saturating_add(1);
        state.counters.active_registrations += 1;
        self.shared.changed.notify_one();
        Ok(Registration {
            owner: self,
            index,
            cancellation,
        })
    }

    pub(crate) fn snapshot(&self) -> CancellationSnapshot {
        match self.shared.state.lock() {
            Ok(state) => state.counters,
            Err(poisoned) => CancellationSnapshot {
                faulted: true,
                ..poisoned.into_inner().counters
            },
        }
    }

    pub(crate) fn check_health(&self) -> Result<()> {
        if self.snapshot().faulted {
            Err(error("native cancellation worker is unavailable"))
        } else {
            Ok(())
        }
    }
}

pub(crate) struct Registration<'a, C: Cancellation> {
    owner: &'a DeadlineWatchdog<C>,
    index: usize,
    cancellation: Arc<C>,
}

impl<C: Cancellation> Drop for Registration<'_, C> {
    fn drop(&mut self) {
        let mut state = self
            .owner
            .shared
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if state.slots[self.index]
            .as_ref()
            .is_some_and(|active| Arc::ptr_eq(&active.cancellation, &self.cancellation))
        {
            state.slots[self.index] = None;
            state.counters.active_registrations -= 1;
            self.owner.shared.changed.notify_one();
        }
    }
}

impl<C: Cancellation> Drop for DeadlineWatchdog<C> {
    fn drop(&mut self) {
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.stopping = true;
            self.shared.changed.notify_one();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn drive<C: Cancellation>(shared: &Shared<C>) {
    loop {
        let next = {
            let mut state = shared.state.lock().unwrap_or_else(|e| {
                let mut state = e.into_inner();
                state.counters.faulted = true;
                state
            });
            loop {
                if state.stopping {
                    return;
                }
                let next = state
                    .slots
                    .iter()
                    .enumerate()
                    .filter_map(|(i, slot)| slot.as_ref().map(|run| (i, run.deadline)))
                    .min_by_key(|(_, deadline)| *deadline);
                if let Some((index, deadline)) = next {
                    if deadline.check().is_err() || state.counters.faulted {
                        let active = state.slots[index].take().expect("selected occupied slot");
                        state.counters.active_registrations -= 1;
                        state.counters.cancellation_attempts_total =
                            state.counters.cancellation_attempts_total.saturating_add(1);
                        break active.cancellation;
                    }
                    if deadline != Deadline::unbounded() {
                        state = shared
                            .changed
                            .wait_timeout(state, deadline.remaining())
                            .unwrap_or_else(|e| e.into_inner())
                            .0;
                        continue;
                    }
                }
                state = shared
                    .changed
                    .wait(state)
                    .unwrap_or_else(|e| e.into_inner());
            }
        };
        // Never call a provider while holding the registration lock. A late
        // signal only owns the old run's unique cancellation object.
        if !matches!(catch_unwind(AssertUnwindSafe(|| next.cancel())), Ok(Ok(()))) {
            let mut state = shared.state.lock().unwrap_or_else(|e| e.into_inner());
            state.counters.faulted = true;
            state.counters.cancellation_errors_total =
                state.counters.cancellation_errors_total.saturating_add(1);
        }
    }
}

fn error(message: &'static str) -> StableError {
    StableError::new("SPARSE_RUNTIME_CANCEL", message)
}

#[cfg(test)]
mod tests;
