//! Bounded FIFO admission for resource-intensive test classes.

use std::{
    collections::VecDeque,
    fmt,
    sync::{Condvar, Mutex, MutexGuard},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcurrencyGateSnapshot {
    pub capacity: usize,
    pub maximum_waiters: usize,
    pub active: usize,
    pub waiting: usize,
    pub peak_active: usize,
    pub peak_waiting: usize,
    pub admissions_total: u64,
    pub contended_admissions_total: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConcurrencyAdmission {
    pub ticket: u64,
    pub contended: bool,
    pub snapshot: ConcurrencyGateSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConcurrencyGateError {
    InvalidCapacity,
    InvalidMaximumWaiters,
    DeadlineOverflow,
    TicketExhausted,
    AdmissionCounterExhausted,
    QueueFull(ConcurrencyGateSnapshot),
    TimedOut(ConcurrencyGateSnapshot),
    Poisoned,
}

impl fmt::Display for ConcurrencyGateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCapacity => {
                formatter.write_str("concurrency gate capacity must be nonzero")
            }
            Self::InvalidMaximumWaiters => {
                formatter.write_str("concurrency gate maximum waiters must be nonzero")
            }
            Self::DeadlineOverflow => formatter.write_str("concurrency gate deadline overflows"),
            Self::TicketExhausted => formatter.write_str("concurrency gate ticket space exhausted"),
            Self::AdmissionCounterExhausted => {
                formatter.write_str("concurrency gate admission counter exhausted")
            }
            Self::QueueFull(snapshot) => write!(
                formatter,
                "concurrency gate queue full: active={} waiting={} capacity={} maximum_waiters={}",
                snapshot.active, snapshot.waiting, snapshot.capacity, snapshot.maximum_waiters
            ),
            Self::TimedOut(snapshot) => write!(
                formatter,
                "concurrency gate wait timed out: active={} waiting={} capacity={} maximum_waiters={}",
                snapshot.active, snapshot.waiting, snapshot.capacity, snapshot.maximum_waiters
            ),
            Self::Poisoned => formatter.write_str("concurrency gate state is poisoned"),
        }
    }
}

impl std::error::Error for ConcurrencyGateError {}

#[derive(Debug)]
pub struct ConcurrencyGate {
    capacity: usize,
    maximum_waiters: usize,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct State {
    active: usize,
    waiting: VecDeque<u64>,
    next_ticket: u64,
    peak_active: usize,
    peak_waiting: usize,
    admissions_total: u64,
    contended_admissions_total: u64,
}

#[derive(Debug)]
pub struct ConcurrencyPermit<'a> {
    gate: &'a ConcurrencyGate,
    admission: ConcurrencyAdmission,
}

impl ConcurrencyGate {
    pub fn new(capacity: usize, maximum_waiters: usize) -> Result<Self, ConcurrencyGateError> {
        if capacity == 0 {
            return Err(ConcurrencyGateError::InvalidCapacity);
        }
        if maximum_waiters == 0 {
            return Err(ConcurrencyGateError::InvalidMaximumWaiters);
        }
        Ok(Self {
            capacity,
            maximum_waiters,
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
        })
    }

    pub fn acquire(
        &self,
        maximum_wait: Duration,
    ) -> Result<ConcurrencyPermit<'_>, ConcurrencyGateError> {
        let deadline = Instant::now()
            .checked_add(maximum_wait)
            .ok_or(ConcurrencyGateError::DeadlineOverflow)?;
        let mut state = self.lock()?;
        let ticket = state.next_ticket;
        state.next_ticket = state
            .next_ticket
            .checked_add(1)
            .ok_or(ConcurrencyGateError::TicketExhausted)?;
        let contended = state.active >= self.capacity || !state.waiting.is_empty();
        if !contended {
            return self.admit(state, ticket, false);
        }
        if state.waiting.len() >= self.maximum_waiters {
            return Err(ConcurrencyGateError::QueueFull(self.snapshot_of(&state)));
        }
        state.waiting.push_back(ticket);
        state.peak_waiting = state.peak_waiting.max(state.waiting.len());
        loop {
            if state.waiting.front() == Some(&ticket) && state.active < self.capacity {
                let admitted = state.waiting.pop_front();
                debug_assert_eq!(admitted, Some(ticket));
                let result = self.admit(state, ticket, true);
                self.changed.notify_all();
                return result;
            }
            let now = Instant::now();
            if now >= deadline {
                remove_waiter(&mut state.waiting, ticket);
                let snapshot = self.snapshot_of(&state);
                self.changed.notify_all();
                return Err(ConcurrencyGateError::TimedOut(snapshot));
            }
            let remaining = deadline.saturating_duration_since(now);
            let (next, _) = self
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| ConcurrencyGateError::Poisoned)?;
            state = next;
        }
    }

    pub fn snapshot(&self) -> Result<ConcurrencyGateSnapshot, ConcurrencyGateError> {
        self.lock().map(|state| self.snapshot_of(&state))
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, ConcurrencyGateError> {
        self.state
            .lock()
            .map_err(|_| ConcurrencyGateError::Poisoned)
    }

    fn admit<'a>(
        &'a self,
        mut state: MutexGuard<'a, State>,
        ticket: u64,
        contended: bool,
    ) -> Result<ConcurrencyPermit<'a>, ConcurrencyGateError> {
        let admissions_total = state
            .admissions_total
            .checked_add(1)
            .ok_or(ConcurrencyGateError::AdmissionCounterExhausted)?;
        let contended_admissions_total = state
            .contended_admissions_total
            .checked_add(u64::from(contended))
            .ok_or(ConcurrencyGateError::AdmissionCounterExhausted)?;
        state.active += 1;
        state.peak_active = state.peak_active.max(state.active);
        state.admissions_total = admissions_total;
        state.contended_admissions_total = contended_admissions_total;
        let admission = ConcurrencyAdmission {
            ticket,
            contended,
            snapshot: self.snapshot_of(&state),
        };
        drop(state);
        Ok(ConcurrencyPermit {
            gate: self,
            admission,
        })
    }

    fn snapshot_of(&self, state: &State) -> ConcurrencyGateSnapshot {
        ConcurrencyGateSnapshot {
            capacity: self.capacity,
            maximum_waiters: self.maximum_waiters,
            active: state.active,
            waiting: state.waiting.len(),
            peak_active: state.peak_active,
            peak_waiting: state.peak_waiting,
            admissions_total: state.admissions_total,
            contended_admissions_total: state.contended_admissions_total,
        }
    }

    fn release(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        debug_assert!(state.active > 0);
        state.active = state.active.saturating_sub(1);
        drop(state);
        self.changed.notify_all();
    }
}

impl ConcurrencyPermit<'_> {
    pub fn admission(&self) -> ConcurrencyAdmission {
        self.admission
    }
}

impl Drop for ConcurrencyPermit<'_> {
    fn drop(&mut self) {
        self.gate.release();
    }
}

fn remove_waiter(waiting: &mut VecDeque<u64>, ticket: u64) {
    if let Some(index) = waiting.iter().position(|waiting| *waiting == ticket) {
        waiting.remove(index);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{Arc, mpsc},
        thread,
    };

    #[test]
    fn invalid_bounds_are_rejected() {
        assert_eq!(
            ConcurrencyGate::new(0, 1).unwrap_err(),
            ConcurrencyGateError::InvalidCapacity
        );
        assert_eq!(
            ConcurrencyGate::new(1, 0).unwrap_err(),
            ConcurrencyGateError::InvalidMaximumWaiters
        );
    }

    #[test]
    fn capacity_and_timeout_are_fail_closed_without_leaks() {
        let gate = ConcurrencyGate::new(2, 2).unwrap();
        let first = gate.acquire(Duration::ZERO).unwrap();
        let second = gate.acquire(Duration::ZERO).unwrap();
        let error = gate.acquire(Duration::ZERO).unwrap_err();
        assert!(matches!(error, ConcurrencyGateError::TimedOut(_)));
        assert_eq!(gate.snapshot().unwrap().active, 2);
        assert_eq!(gate.snapshot().unwrap().waiting, 0);
        drop((first, second));
        assert_eq!(gate.snapshot().unwrap().active, 0);
    }

    #[test]
    fn bounded_queue_rejects_excess_without_evicting_the_waiter() {
        let gate = Arc::new(ConcurrencyGate::new(1, 1).unwrap());
        let initial = gate.acquire(Duration::ZERO).unwrap();
        let (acquired_sender, acquired_receiver) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let waiter_gate = gate.clone();
        let waiter = thread::spawn(move || {
            let permit = waiter_gate.acquire(Duration::from_secs(2)).unwrap();
            acquired_sender.send(permit.admission().ticket).unwrap();
            released.recv().unwrap();
        });
        wait_for_waiters(&gate, 1);

        let error = gate.acquire(Duration::ZERO).unwrap_err();
        assert!(matches!(error, ConcurrencyGateError::QueueFull(_)));
        assert_eq!(gate.snapshot().unwrap().waiting, 1);
        drop(initial);
        assert_eq!(
            acquired_receiver
                .recv_timeout(Duration::from_secs(2))
                .unwrap(),
            1
        );
        release.send(()).unwrap();
        waiter.join().unwrap();
        assert_eq!(gate.snapshot().unwrap().active, 0);
    }

    #[test]
    fn queued_waiters_are_admitted_in_fifo_order() {
        let gate = Arc::new(ConcurrencyGate::new(1, 2).unwrap());
        let initial = gate.acquire(Duration::ZERO).unwrap();
        let (acquired_sender, acquired_receiver) = mpsc::channel();
        let (release_first, first_release) = mpsc::channel();
        let (release_second, second_release) = mpsc::channel();

        let first_gate = gate.clone();
        let first_acquired = acquired_sender.clone();
        let first = thread::spawn(move || {
            let permit = first_gate.acquire(Duration::from_secs(2)).unwrap();
            first_acquired.send(permit.admission().ticket).unwrap();
            first_release.recv().unwrap();
        });
        wait_for_waiters(&gate, 1);

        let second_gate = gate.clone();
        let second = thread::spawn(move || {
            let permit = second_gate.acquire(Duration::from_secs(2)).unwrap();
            acquired_sender.send(permit.admission().ticket).unwrap();
            second_release.recv().unwrap();
        });
        wait_for_waiters(&gate, 2);

        drop(initial);
        assert_eq!(
            acquired_receiver
                .recv_timeout(Duration::from_secs(2))
                .unwrap(),
            1
        );
        release_first.send(()).unwrap();
        assert_eq!(
            acquired_receiver
                .recv_timeout(Duration::from_secs(2))
                .unwrap(),
            2
        );
        release_second.send(()).unwrap();
        first.join().unwrap();
        second.join().unwrap();
        let snapshot = gate.snapshot().unwrap();
        assert_eq!(snapshot.active, 0);
        assert_eq!(snapshot.peak_waiting, 2);
        assert_eq!(snapshot.contended_admissions_total, 2);
    }

    #[test]
    fn panic_while_holding_permit_releases_capacity() {
        let gate = Arc::new(ConcurrencyGate::new(1, 1).unwrap());
        let thread_gate = gate.clone();
        assert!(
            thread::spawn(move || {
                let _permit = thread_gate.acquire(Duration::ZERO).unwrap();
                panic!("injected holder panic");
            })
            .join()
            .is_err()
        );
        assert_eq!(gate.snapshot().unwrap().active, 0);
        drop(gate.acquire(Duration::ZERO).unwrap());
    }

    #[test]
    fn poisoned_internal_state_is_reported() {
        let gate = Arc::new(ConcurrencyGate::new(1, 1).unwrap());
        let thread_gate = gate.clone();
        assert!(
            thread::spawn(move || {
                let _state = thread_gate.state.lock().unwrap();
                panic!("injected state poison");
            })
            .join()
            .is_err()
        );
        assert_eq!(gate.snapshot().unwrap_err(), ConcurrencyGateError::Poisoned);
        assert_eq!(
            gate.acquire(Duration::ZERO).unwrap_err(),
            ConcurrencyGateError::Poisoned
        );
    }

    fn wait_for_waiters(gate: &ConcurrencyGate, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if gate.snapshot().unwrap().waiting == expected {
                return;
            }
            assert!(Instant::now() < deadline, "waiter did not enter the queue");
            thread::yield_now();
        }
    }
}
