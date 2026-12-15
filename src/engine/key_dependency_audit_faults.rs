//! Explicit per-database synchronization for dependency-audit race tests.
//!
//! This module exists only with `fault-injection`; production builds have no
//! controller field, CLI, environment parser, or data-driven activation path.

use std::{
    io,
    sync::{
        Arc, Mutex,
        mpsc::{Receiver, SyncSender, sync_channel},
    },
    time::Duration,
};

const INTERNAL_WAIT: Duration = Duration::from_secs(180);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncryptedKeyDependencyAuditFaultPoint {
    AfterIndexScan,
}

struct ArmedPause {
    point: EncryptedKeyDependencyAuditFaultPoint,
    entered: SyncSender<()>,
    release: Receiver<()>,
}

#[derive(Clone, Default)]
pub struct EncryptedKeyDependencyAuditFaultController {
    armed: Arc<Mutex<Option<ArmedPause>>>,
}

pub struct EncryptedKeyDependencyAuditPause {
    entered: Receiver<()>,
    release: Option<SyncSender<()>>,
}

impl EncryptedKeyDependencyAuditFaultController {
    pub fn arm_pause(
        &self,
        point: EncryptedKeyDependencyAuditFaultPoint,
    ) -> io::Result<EncryptedKeyDependencyAuditPause> {
        let (entered, observed) = sync_channel(1);
        let (release, released) = sync_channel(1);
        let mut armed = self
            .armed
            .lock()
            .map_err(|_| io::Error::other("dependency audit fault controller poisoned"))?;
        if armed.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a dependency audit pause is already armed",
            ));
        }
        *armed = Some(ArmedPause {
            point,
            entered,
            release: released,
        });
        Ok(EncryptedKeyDependencyAuditPause {
            entered: observed,
            release: Some(release),
        })
    }

    pub(crate) fn hit(&self, point: EncryptedKeyDependencyAuditFaultPoint) -> io::Result<()> {
        self.hit_with_timeout(point, INTERNAL_WAIT)
    }

    fn hit_with_timeout(
        &self,
        point: EncryptedKeyDependencyAuditFaultPoint,
        timeout: Duration,
    ) -> io::Result<()> {
        let pause = {
            let mut armed = self
                .armed
                .lock()
                .map_err(|_| io::Error::other("dependency audit fault controller poisoned"))?;
            if armed.as_ref().is_some_and(|armed| armed.point == point) {
                armed.take()
            } else {
                None
            }
        };
        let Some(pause) = pause else {
            return Ok(());
        };
        pause
            .entered
            .send(())
            .map_err(|_| io::Error::other("dependency audit pause observer dropped"))?;
        pause
            .release
            .recv_timeout(timeout)
            .map_err(|error| match error {
                std::sync::mpsc::RecvTimeoutError::Timeout => {
                    io::Error::new(io::ErrorKind::TimedOut, "dependency audit pause timed out")
                }
                std::sync::mpsc::RecvTimeoutError::Disconnected => {
                    io::Error::other("dependency audit pause release dropped")
                }
            })
    }
}

impl EncryptedKeyDependencyAuditPause {
    pub fn wait_until_hit(&self, timeout: Duration) -> io::Result<()> {
        self.entered
            .recv_timeout(timeout)
            .map_err(|error| match error {
                std::sync::mpsc::RecvTimeoutError::Timeout => io::Error::new(
                    io::ErrorKind::TimedOut,
                    "dependency audit did not reach the armed boundary",
                ),
                std::sync::mpsc::RecvTimeoutError::Disconnected => {
                    io::Error::other("dependency audit exited before the armed boundary")
                }
            })
    }

    pub fn release(mut self) -> io::Result<()> {
        self.release_inner()
    }

    fn release_inner(&mut self) -> io::Result<()> {
        let Some(release) = self.release.take() else {
            return Ok(());
        };
        release
            .send(())
            .map_err(|_| io::Error::other("dependency audit pause owner exited before release"))
    }
}

impl Drop for EncryptedKeyDependencyAuditPause {
    fn drop(&mut self) {
        let _ = self.release_inner();
    }
}

impl std::fmt::Debug for EncryptedKeyDependencyAuditFaultController {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedKeyDependencyAuditFaultController")
            .field("state", &"[REDACTED]")
            .finish()
    }
}

impl std::fmt::Debug for EncryptedKeyDependencyAuditPause {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedKeyDependencyAuditPause")
            .field("state", &"[REDACTED]")
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_is_exclusive_releasable_and_redacted() {
        let controller = EncryptedKeyDependencyAuditFaultController::default();
        let pause = controller
            .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
            .unwrap();
        assert!(
            controller
                .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
                .is_err()
        );
        assert!(!format!("{controller:?}").contains("AfterIndexScan"));
        assert!(!format!("{pause:?}").contains("AfterIndexScan"));

        let worker = {
            let controller = controller.clone();
            std::thread::spawn(move || {
                controller.hit(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
            })
        };
        pause.wait_until_hit(Duration::from_secs(1)).unwrap();
        pause.release().unwrap();
        worker.join().unwrap().unwrap();
    }

    #[test]
    fn missing_release_is_bounded() {
        let controller = EncryptedKeyDependencyAuditFaultController::default();
        let pause = controller
            .arm_pause(EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan)
            .unwrap();
        let worker = {
            let controller = controller.clone();
            std::thread::spawn(move || {
                controller.hit_with_timeout(
                    EncryptedKeyDependencyAuditFaultPoint::AfterIndexScan,
                    Duration::from_millis(10),
                )
            })
        };
        pause.wait_until_hit(Duration::from_secs(1)).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }
}
