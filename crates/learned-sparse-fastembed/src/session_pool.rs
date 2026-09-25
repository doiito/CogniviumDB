use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

use cognivium_common::{Deadline, Result, StableError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionPoolSnapshot {
    pub configured_sessions: usize,
    pub available_sessions: usize,
    pub in_use_sessions: usize,
    pub queued_waiters: usize,
    pub peak_in_use_sessions: usize,
    pub peak_queued_waiters: usize,
    pub acquisitions: u64,
    pub deadline_rejections: u64,
    pub queue_rejections: u64,
}

#[derive(Debug)]
struct PoolState<T> {
    available: Vec<T>,
    waiters: VecDeque<u64>,
    next_ticket: u64,
    configured_sessions: usize,
    maximum_waiters: usize,
    in_use_sessions: usize,
    peak_in_use_sessions: usize,
    peak_queued_waiters: usize,
    acquisitions: u64,
    deadline_rejections: u64,
    queue_rejections: u64,
}

#[derive(Debug)]
pub(crate) struct SessionPool<T> {
    state: Mutex<PoolState<T>>,
    changed: Condvar,
}

impl<T> SessionPool<T> {
    pub(crate) fn new(sessions: Vec<T>, maximum_waiters: usize) -> Result<Self> {
        if sessions.is_empty() || maximum_waiters == 0 {
            return Err(pool_error("session pool shape is invalid"));
        }
        let configured_sessions = sessions.len();
        Ok(Self {
            state: Mutex::new(PoolState {
                available: sessions,
                waiters: VecDeque::new(),
                next_ticket: 0,
                configured_sessions,
                maximum_waiters,
                in_use_sessions: 0,
                peak_in_use_sessions: 0,
                peak_queued_waiters: 0,
                acquisitions: 0,
                deadline_rejections: 0,
                queue_rejections: 0,
            }),
            changed: Condvar::new(),
        })
    }

    pub(crate) fn acquire(&self, deadline: Deadline) -> Result<SessionLease<'_, T>> {
        deadline.check()?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| pool_error("session pool lock is poisoned"))?;
        if state.waiters.is_empty()
            && let Some(session) = take_session(&mut state)
        {
            return Ok(SessionLease {
                pool: self,
                session: Some(session),
            });
        }
        if state.waiters.len() >= state.maximum_waiters {
            state.queue_rejections = state.queue_rejections.saturating_add(1);
            return Err(busy_error("session wait queue is full"));
        }
        let ticket = state.next_ticket;
        state.next_ticket = state
            .next_ticket
            .checked_add(1)
            .ok_or_else(|| pool_error("session ticket sequence overflow"))?;
        state.waiters.push_back(ticket);
        state.peak_queued_waiters = state.peak_queued_waiters.max(state.waiters.len());

        loop {
            if deadline.check().is_err() {
                remove_waiter(&mut state, ticket);
                state.deadline_rejections = state.deadline_rejections.saturating_add(1);
                self.changed.notify_all();
                return Err(StableError::new(
                    "DEADLINE_EXCEEDED",
                    "request deadline exceeded while waiting for a model session",
                ));
            }
            if state.waiters.front() == Some(&ticket)
                && let Some(session) = state.available.pop()
            {
                state.waiters.pop_front();
                record_acquisition(&mut state);
                self.changed.notify_all();
                return Ok(SessionLease {
                    pool: self,
                    session: Some(session),
                });
            }
            let remaining = deadline.remaining();
            let (next, _) = self
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| pool_error("session pool lock is poisoned"))?;
            state = next;
        }
    }

    pub(crate) fn snapshot(&self) -> Result<SessionPoolSnapshot> {
        let state = self
            .state
            .lock()
            .map_err(|_| pool_error("session pool lock is poisoned"))?;
        Ok(SessionPoolSnapshot {
            configured_sessions: state.configured_sessions,
            available_sessions: state.available.len(),
            in_use_sessions: state.in_use_sessions,
            queued_waiters: state.waiters.len(),
            peak_in_use_sessions: state.peak_in_use_sessions,
            peak_queued_waiters: state.peak_queued_waiters,
            acquisitions: state.acquisitions,
            deadline_rejections: state.deadline_rejections,
            queue_rejections: state.queue_rejections,
        })
    }
}

fn take_session<T>(state: &mut PoolState<T>) -> Option<T> {
    let session = state.available.pop()?;
    record_acquisition(state);
    Some(session)
}

fn record_acquisition<T>(state: &mut PoolState<T>) {
    state.in_use_sessions += 1;
    state.peak_in_use_sessions = state.peak_in_use_sessions.max(state.in_use_sessions);
    state.acquisitions = state.acquisitions.saturating_add(1);
}

fn remove_waiter<T>(state: &mut PoolState<T>, ticket: u64) {
    if let Some(position) = state.waiters.iter().position(|value| *value == ticket) {
        state.waiters.remove(position);
    }
}

#[derive(Debug)]
pub(crate) struct SessionLease<'a, T> {
    pool: &'a SessionPool<T>,
    session: Option<T>,
}

impl<T> SessionLease<'_, T> {
    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.session
            .as_mut()
            .expect("session lease always owns a session before drop")
    }
}

impl<T> Drop for SessionLease<'_, T> {
    fn drop(&mut self) {
        let Some(session) = self.session.take() else {
            return;
        };
        let mut state = match self.pool.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.available.push(session);
        state.in_use_sessions = state.in_use_sessions.saturating_sub(1);
        self.pool.changed.notify_all();
    }
}

fn pool_error(message: impl Into<String>) -> StableError {
    StableError::new("SPARSE_RUNTIME_POOL", message)
}

fn busy_error(message: impl Into<String>) -> StableError {
    StableError {
        code: "SPARSE_RUNTIME_BUSY".into(),
        message: message.into(),
        retryable: true,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;

    fn wait_for_queued(pool: &SessionPool<u8>, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while pool.snapshot().unwrap().queued_waiters != expected {
            assert!(Instant::now() < deadline, "waiter did not enter the queue");
            thread::yield_now();
        }
    }

    #[test]
    fn fifo_waiters_cannot_overtake_and_peak_is_bounded() {
        let pool = Arc::new(SessionPool::new(vec![7_u8], 4).unwrap());
        let held = pool
            .acquire(Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let (send, receive) = mpsc::channel();
        let mut threads = Vec::new();
        for ordinal in 0..3_u8 {
            let worker_pool = pool.clone();
            let send = send.clone();
            threads.push(thread::spawn(move || {
                let _lease = worker_pool
                    .acquire(Deadline::after(Duration::from_secs(2)))
                    .unwrap();
                send.send(ordinal).unwrap();
            }));
            wait_for_queued(&pool, usize::from(ordinal) + 1);
        }
        drop(held);
        assert_eq!(receive.recv().unwrap(), 0);
        assert_eq!(receive.recv().unwrap(), 1);
        assert_eq!(receive.recv().unwrap(), 2);
        for thread in threads {
            thread.join().unwrap();
        }
        let snapshot = pool.snapshot().unwrap();
        assert_eq!(snapshot.available_sessions, 1);
        assert_eq!(snapshot.in_use_sessions, 0);
        assert_eq!(snapshot.peak_in_use_sessions, 1);
        assert_eq!(snapshot.peak_queued_waiters, 3);
        assert_eq!(snapshot.acquisitions, 4);
    }

    #[test]
    fn queue_cap_deadline_and_unwind_release_are_exact() {
        let pool = Arc::new(SessionPool::new(vec![1_u8], 1).unwrap());
        let held = pool
            .acquire(Deadline::after(Duration::from_secs(2)))
            .unwrap();
        let waiter_pool = pool.clone();
        let waiter = thread::spawn(move || {
            waiter_pool
                .acquire(Deadline::after(Duration::from_millis(30)))
                .map(drop)
        });
        wait_for_queued(&pool, 1);
        let full = pool
            .acquire(Deadline::after(Duration::from_secs(1)))
            .unwrap_err();
        assert_eq!(full.code, "SPARSE_RUNTIME_BUSY");
        assert!(full.retryable);
        let expired = waiter.join().unwrap().unwrap_err();
        assert_eq!(expired.code, "DEADLINE_EXCEEDED");
        assert_eq!(pool.snapshot().unwrap().queued_waiters, 0);
        drop(held);

        let unwind = std::panic::catch_unwind({
            let pool = pool.clone();
            move || {
                let _lease = pool
                    .acquire(Deadline::after(Duration::from_secs(1)))
                    .unwrap();
                panic!("fixture unwind");
            }
        });
        assert!(unwind.is_err());
        let snapshot = pool.snapshot().unwrap();
        assert_eq!(snapshot.available_sessions, 1);
        assert_eq!(snapshot.in_use_sessions, 0);
        assert_eq!(snapshot.queue_rejections, 1);
        assert_eq!(snapshot.deadline_rejections, 1);
    }

    #[test]
    fn two_sessions_can_be_leased_without_queueing() {
        let pool = SessionPool::new(vec![1_u8, 2], 1).unwrap();
        let first = pool
            .acquire(Deadline::after(Duration::from_secs(1)))
            .unwrap();
        let second = pool
            .acquire(Deadline::after(Duration::from_secs(1)))
            .unwrap();
        assert_eq!(pool.snapshot().unwrap().peak_in_use_sessions, 2);
        drop((first, second));
        assert_eq!(pool.snapshot().unwrap().available_sessions, 2);
    }
}
