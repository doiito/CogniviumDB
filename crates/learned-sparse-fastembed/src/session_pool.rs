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
        let ticket = enqueue_waiter(&mut state)?;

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

fn enqueue_waiter<T>(state: &mut PoolState<T>) -> Result<u64> {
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
    Ok(ticket)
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
mod tests;
