//! Test-only control plumbing; production owners must compile their hooks out.
use std::{
    fmt::Debug,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Debug, Clone, Copy)]
pub enum FaultAction {
    Error,
    Panic,
    Exit,
}

#[derive(Debug)]
struct Injection<P> {
    point: P,
    remaining: usize,
    action: FaultAction,
}

#[derive(Debug, Clone)]
pub struct FaultController<P> {
    injection: Arc<Mutex<Option<Injection<P>>>>,
    triggered: Arc<AtomicBool>,
}

impl<P> Default for FaultController<P> {
    fn default() -> Self {
        Self {
            injection: Arc::new(Mutex::new(None)),
            triggered: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl<P: Copy + Eq + Debug> FaultController<P> {
    pub fn arm(&self, point: P, occurrence: usize, action: FaultAction) -> io::Result<()> {
        if occurrence == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "fault occurrence must be positive",
            ));
        }
        let mut injection = self
            .injection
            .lock()
            .map_err(|_| io::Error::other("fault controller poisoned"))?;
        if injection.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a fault is already armed",
            ));
        }
        *injection = Some(Injection {
            point,
            remaining: occurrence,
            action,
        });
        self.triggered.store(false, Ordering::Release);
        Ok(())
    }
    pub fn was_triggered(&self) -> bool {
        self.triggered.load(Ordering::Acquire)
    }
    pub fn hit(&self, point: P) -> io::Result<()> {
        let action = {
            let mut injection = self
                .injection
                .lock()
                .map_err(|_| io::Error::other("fault controller poisoned"))?;
            let Some(armed) = injection.as_mut().filter(|armed| armed.point == point) else {
                return Ok(());
            };
            armed.remaining -= 1;
            if armed.remaining > 0 {
                return Ok(());
            }
            injection.take().expect("matched injection").action
        };
        self.triggered.store(true, Ordering::Release);
        match action {
            FaultAction::Error => Err(io::Error::other(format!("injected I/O error at {point:?}"))),
            FaultAction::Panic => panic!("injected unwind at {point:?}"),
            FaultAction::Exit => std::process::exit(86),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_hits_trigger_exactly_once_and_unwind_does_not_poison_controller() {
        let controller = FaultController::<u8>::default();
        assert!(controller.arm(1, 0, FaultAction::Error).is_err());
        controller.arm(1, 37, FaultAction::Error).unwrap();
        assert!(controller.arm(1, 1, FaultAction::Error).is_err());
        let mut threads = Vec::new();
        for _ in 0..4 {
            let controller = controller.clone();
            threads.push(std::thread::spawn(move || {
                (0..25).filter(|_| controller.hit(1).is_err()).count()
            }));
        }
        assert_eq!(
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .sum::<usize>(),
            1
        );
        assert!(controller.was_triggered());
        controller.arm(2, 1, FaultAction::Panic).unwrap();
        assert!(!controller.was_triggered());
        assert!(std::panic::catch_unwind(|| controller.hit(2)).is_err());
        controller.arm(3, 1, FaultAction::Error).unwrap();
        assert!(controller.hit(3).is_err());
        assert!(controller.hit(3).is_ok());
    }
}
