//! In-memory qualification gate. Its scope owner releases workers on unwind.
use std::{
    io,
    sync::{Arc, Condvar, Mutex},
    time::Duration,
};

#[derive(Debug, Default)]
struct State {
    entered: bool,
    released: bool,
}

#[derive(Debug, Default)]
struct Gate {
    state: Mutex<State>,
    changed: Condvar,
}

/// One scope owns the release obligation; cloning cannot postpone unwinding.
#[derive(Debug)]
pub struct FaultPause(Arc<Gate>);

#[derive(Debug)]
pub(super) struct PauseWaiter(Arc<Gate>);

pub(super) fn new() -> (FaultPause, PauseWaiter) {
    let gate = Arc::new(Gate::default());
    (FaultPause(gate.clone()), PauseWaiter(gate))
}

impl FaultPause {
    /// Observe the actual selected worker entering, rather than its spawn.
    pub fn wait_until_entered(&self, timeout: Duration) -> io::Result<bool> {
        let state = self
            .0
            .state
            .lock()
            .map_err(|_| io::Error::other("fault pause poisoned"))?;
        let (state, _) = self
            .0
            .changed
            .wait_timeout_while(state, timeout, |state| !state.entered)
            .map_err(|_| io::Error::other("fault pause poisoned"))?;
        Ok(state.entered)
    }

    /// Idempotent, including when the selected hit has not happened yet.
    pub fn release(&self) {
        let mut state = self
            .0
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        state.released = true;
        self.0.changed.notify_all();
    }
}

impl Drop for FaultPause {
    fn drop(&mut self) {
        self.release();
    }
}

impl PauseWaiter {
    pub(super) fn wait(self) -> io::Result<()> {
        let mut state = self
            .0
            .state
            .lock()
            .map_err(|_| io::Error::other("fault pause poisoned"))?;
        state.entered = true;
        self.0.changed.notify_all();
        let _state = self
            .0
            .changed
            .wait_while(state, |state| !state.released)
            .map_err(|_| io::Error::other("fault pause poisoned"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::{FaultAction, FaultController};
    use std::{panic::AssertUnwindSafe, sync::mpsc, thread};

    #[test]
    fn selected_occurrence_waits_without_holding_controller_and_can_release_twice() {
        let controller = FaultController::<u8>::default();
        assert!(controller.arm_releasable_pause(1, 0).is_err());
        let pause = controller.arm_releasable_pause(1, 2).unwrap();
        assert!(controller.arm(1, 1, FaultAction::Error).is_err());
        controller.hit(0).unwrap();
        controller.hit(1).unwrap();
        assert!(!pause.wait_until_entered(Duration::ZERO).unwrap());
        let (sent, received) = mpsc::channel();
        thread::scope(|scope| {
            // Scope-local ownership releases before scope joins on panic.
            let pause = pause;
            let worker = scope.spawn(|| {
                controller.hit(1).unwrap();
                sent.send(()).unwrap();
            });
            assert!(pause.wait_until_entered(Duration::from_secs(5)).unwrap());
            assert!(controller.was_triggered());
            assert!(matches!(
                received.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            controller.arm(2, 1, FaultAction::Error).unwrap();
            assert!(controller.hit(2).is_err());
            pause.release();
            pause.release();
            worker.join().unwrap();
        });
        received.recv_timeout(Duration::from_secs(5)).unwrap();
    }

    #[test]
    fn dropped_owner_releases_both_future_hit_and_paused_worker_on_unwind() {
        let controller = FaultController::<u8>::default();
        drop(controller.arm_releasable_pause(1, 1).unwrap());
        controller.hit(1).unwrap();
        let pause = controller.arm_releasable_pause(2, 1).unwrap();
        thread::scope(|scope| {
            let worker = scope.spawn(|| controller.hit(2));
            let result = std::panic::catch_unwind(AssertUnwindSafe(move || {
                assert!(pause.wait_until_entered(Duration::from_secs(5)).unwrap());
                panic!("test owner unwinds while physical worker is paused");
            }));
            assert!(result.is_err());
            worker.join().unwrap().unwrap();
        });
        controller.arm(3, 1, FaultAction::Error).unwrap();
        assert!(controller.hit(3).is_err());
    }
}
