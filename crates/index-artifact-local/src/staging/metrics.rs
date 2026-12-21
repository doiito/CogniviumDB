//! Counters are shared with the artifact store, never with a path or tenant.
use cognivium_common::Result;
use cognivium_resource_governor::directory_cleanup::FlatCleanupReport;
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Debug, Default)]
pub(crate) struct StagingCounters {
    pub(crate) reclamation: CleanupCounters,
    pub(crate) discard: CleanupCounters,
    pub(crate) drop_guard: CleanupCounters,
}

#[derive(Debug, Default)]
pub(crate) struct CleanupCounters {
    attempts: AtomicU64,
    failures: AtomicU64,
    directories: AtomicU64,
    members: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct StagingCleanupSnapshot {
    pub reclamation: CleanupSnapshot,
    pub discard: CleanupSnapshot,
    pub drop_guard: CleanupSnapshot,
}

/// Failed attempts do not attribute partial work to a successful removal.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct CleanupSnapshot {
    pub attempts: u64,
    pub failures: u64,
    pub removed_directories: u64,
    pub removed_members: u64,
}

impl StagingCounters {
    pub(crate) fn snapshot(&self) -> StagingCleanupSnapshot {
        StagingCleanupSnapshot {
            reclamation: self.reclamation.snapshot(),
            discard: self.discard.snapshot(),
            drop_guard: self.drop_guard.snapshot(),
        }
    }
}

fn add(counter: &AtomicU64, delta: u64) {
    if delta != 0 {
        let _ = counter.fetch_update(Relaxed, Relaxed, |n| Some(n.saturating_add(delta)));
    }
}

impl CleanupCounters {
    pub(super) fn track(&self, cleanup: impl FnOnce() -> Result<FlatCleanupReport>) -> Result<()> {
        add(&self.attempts, 1);
        match cleanup() {
            Ok(report) => {
                add(&self.directories, u64::from(report.removed_directory));
                add(&self.members, report.removed_members as u64);
                Ok(())
            }
            Err(error) => {
                add(&self.failures, 1);
                Err(error)
            }
        }
    }

    fn snapshot(&self) -> CleanupSnapshot {
        CleanupSnapshot {
            attempts: self.attempts.load(Relaxed),
            failures: self.failures.load(Relaxed),
            removed_directories: self.directories.load(Relaxed),
            removed_members: self.members.load(Relaxed),
        }
    }
}
