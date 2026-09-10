//! Per-instance hooks. Default builds contain no mutable fault controller.
use cognivium_common::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FaultPoint {
    ManifestCreated,
    ManifestWritten,
    BeforeFileSync,
    FileSynced,
    BeforeReplace,
    ManifestReplaced,
    DirectorySynced,
    BeforeInstall,
    Installed,
    OpenFileSync,
    OpenDirectorySync,
}

#[derive(Debug, Default)]
pub(crate) struct PublicationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub controller: FaultController,
}

impl PublicationHooks {
    #[inline]
    pub fn hit(&self, _point: FaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(_point)?;
        Ok(())
    }
}

#[cfg(any(test, feature = "fault-injection"))]
pub use enabled::{FaultAction, FaultController};

#[cfg(any(test, feature = "fault-injection"))]
mod enabled {
    use super::*;
    use cognivium_common::StableError;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };

    #[derive(Debug, Clone, Copy)]
    pub enum FaultAction {
        Error,
        Panic,
        Exit,
    }

    #[derive(Debug)]
    struct Injection {
        point: FaultPoint,
        remaining: usize,
        action: FaultAction,
    }

    #[derive(Debug, Clone, Default)]
    pub struct FaultController {
        injection: Arc<Mutex<Option<Injection>>>,
        triggered: Arc<AtomicBool>,
    }

    impl FaultController {
        pub fn arm(&self, point: FaultPoint, occurrence: usize, action: FaultAction) -> Result<()> {
            if occurrence == 0 {
                return Err(StableError::new(
                    "INVALID_FAULT",
                    "fault occurrence must be positive",
                ));
            }
            let mut injection = self
                .injection
                .lock()
                .map_err(|_| StableError::new("LOCK_POISONED", "fault controller poisoned"))?;
            if injection.is_some() {
                return Err(StableError::new(
                    "INVALID_FAULT",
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

        pub(super) fn hit(&self, point: FaultPoint) -> Result<()> {
            let action = {
                let mut injection = self
                    .injection
                    .lock()
                    .map_err(|_| StableError::new("LOCK_POISONED", "fault controller poisoned"))?;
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
                FaultAction::Error => Err(StableError::new(
                    "INJECTED_IO_ERROR",
                    format!("publication fault at {point:?}"),
                )),
                FaultAction::Panic => panic!("publication fault unwind at {point:?}"),
                // Process-level fixture: no Rust Drop, not a claim of device power loss.
                FaultAction::Exit => std::process::exit(86),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publication_fault_control_is_per_instance_counted_and_one_shot() {
        let first = PublicationHooks::default();
        let second = PublicationHooks::default();
        assert!(
            first
                .controller
                .arm(FaultPoint::BeforeReplace, 0, FaultAction::Error)
                .is_err()
        );
        first
            .controller
            .arm(FaultPoint::BeforeReplace, 2, FaultAction::Error)
            .unwrap();
        assert!(
            first
                .controller
                .arm(FaultPoint::Installed, 1, FaultAction::Error)
                .is_err()
        );
        second.hit(FaultPoint::BeforeReplace).unwrap();
        first.hit(FaultPoint::Installed).unwrap();
        first.hit(FaultPoint::BeforeReplace).unwrap();
        assert!(!first.controller.was_triggered());
        assert!(first.hit(FaultPoint::BeforeReplace).is_err());
        assert!(first.controller.was_triggered());
        assert!(!second.controller.was_triggered());
        first.hit(FaultPoint::BeforeReplace).unwrap();
        first
            .controller
            .arm(FaultPoint::Installed, 1, FaultAction::Error)
            .unwrap();
        assert!(!first.controller.was_triggered());
        assert!(first.hit(FaultPoint::Installed).is_err());
    }
}
