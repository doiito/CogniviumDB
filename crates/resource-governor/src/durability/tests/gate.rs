//! Test-only cyclic rendezvous: a failed assertion cannot strand joined workers.
use std::{
    io,
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
struct State {
    arrivals: usize,
    generation: usize,
    failed: bool,
}

#[derive(Debug)]
pub(super) struct TimedBarrier {
    participants: usize,
    timeout: Duration,
    state: Mutex<State>,
    changed: Condvar,
}

impl TimedBarrier {
    pub(super) fn new(participants: usize) -> Self {
        Self::with_timeout(participants, Duration::from_secs(5))
    }

    pub(super) fn with_timeout(participants: usize, timeout: Duration) -> Self {
        assert!(participants > 0);
        Self {
            participants,
            timeout,
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
        }
    }

    pub(super) fn wait(&self) -> io::Result<()> {
        let start = Instant::now();
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("test gate poisoned"))?;
        if state.failed {
            return Err(timeout());
        }
        let generation = state.generation;
        state.arrivals += 1;
        if state.arrivals == self.participants {
            state.arrivals = 0;
            state.generation += 1;
            self.changed.notify_all();
            return Ok(());
        }
        while state.generation == generation && !state.failed {
            let Some(remaining) = self.timeout.checked_sub(start.elapsed()) else {
                state.failed = true;
                self.changed.notify_all();
                return Err(timeout());
            };
            state = self
                .changed
                .wait_timeout(state, remaining)
                .map_err(|_| io::Error::other("test gate poisoned"))?
                .0;
        }
        if state.failed { Err(timeout()) } else { Ok(()) }
    }
}

fn timeout() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "test gate peer unavailable")
}
