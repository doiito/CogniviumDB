//! Test-only marks of the original accounts, never a replacement budget.
use std::{io::Write, mem::size_of, path::Path, time::Duration};

use cognivium_common::{
    Deadline, MemoryReservation, MemoryUsage, Result, SharedMemoryBudget, SharedResourceBudget,
};
use cognivium_resource_governor::{DeviceIoOperationReceipt, DeviceIoScopedOperation};
use cognivium_testkit::phase::PhaseTimeline;

mod batch_trace;
mod sync_trace;
pub(super) use sync_trace::write_identity as write_sync_identity;

#[derive(Debug, Clone, Copy)]
pub(super) struct BuildAccounts<'a> {
    pub memory: &'a SharedMemoryBudget,
    pub deadline: Deadline,
    pub io: &'a DeviceIoScopedOperation,
    pub source_work: &'a SharedResourceBudget,
    pub verification: Option<&'a SharedResourceBudget>,
}

#[derive(Debug, Clone, Copy)]
struct BudgetCounters {
    remaining_candidates: usize,
    remaining_io_bytes: u64,
    deadline_matches: bool,
}

impl BudgetCounters {
    fn snapshot(budget: &SharedResourceBudget, deadline: Deadline) -> Option<Self> {
        let snapshot = budget.snapshot().ok()?;
        Some(Self {
            remaining_candidates: snapshot.remaining_candidates,
            remaining_io_bytes: snapshot.remaining_io_bytes,
            deadline_matches: snapshot.deadline == deadline,
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct BuildSnapshot {
    wall_unix_ns: Option<u128>,
    failed: bool,
    deadline_remaining: Duration,
    memory: MemoryUsage,
    io: Option<DeviceIoOperationReceipt>,
    source_work: Option<BudgetCounters>,
    verification: Option<BudgetCounters>,
}

#[derive(Debug)]
pub(super) struct BuildDiagnostics<'root> {
    timeline: PhaseTimeline<BuildSnapshot, 8>,
    capture_failed: bool,
    sync_trace: bool,
    sync_root: Option<&'root Path>,
    _reservation: MemoryReservation,
}

const _: () = assert!(size_of::<BuildDiagnostics>() <= 4096);

impl<'root> BuildDiagnostics<'root> {
    pub(super) fn new(memory: &SharedMemoryBudget) -> Result<Self> {
        Self::with_sync_trace(memory, sync_trace::enabled())
    }

    fn with_sync_trace(memory: &SharedMemoryBudget, sync_trace: bool) -> Result<Self> {
        let reservation = memory.reserve(size_of::<Self>())?;
        Ok(Self {
            timeline: PhaseTimeline::new(),
            capture_failed: false,
            sync_trace,
            sync_root: None,
            _reservation: reservation,
        })
    }

    pub(super) fn with_sync_root(mut self, root: &'root Path) -> Self {
        self.sync_root = self.sync_trace.then_some(root);
        self
    }

    pub(super) fn record(
        &mut self,
        label: &'static str,
        accounts: BuildAccounts<'_>,
        failed: bool,
    ) {
        let result = self.timeline.capture(label, || BuildSnapshot {
            wall_unix_ns: self.sync_trace.then(sync_trace::timestamp).flatten(),
            failed,
            deadline_remaining: accounts.deadline.remaining(),
            memory: accounts.memory.usage(),
            io: accounts.io.receipt().ok(),
            source_work: BudgetCounters::snapshot(accounts.source_work, accounts.deadline),
            verification: accounts
                .verification
                .and_then(|budget| BudgetCounters::snapshot(budget, accounts.deadline)),
        });
        self.capture_failed |= result.is_err();
    }

    pub(super) fn observe<T>(
        &mut self,
        label: &'static str,
        accounts: BuildAccounts<'_>,
        operation: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let result = operation();
        self.record(label, accounts, result.is_err());
        result
    }

    fn write_to(&self, writer: &mut impl Write) -> std::io::Result<()> {
        if let Some(root) = self.sync_root {
            batch_trace::write_snapshot(writer, root, self)?;
        }
        writeln!(
            writer,
            "RETENTION_BUILD_PHASES capture_failed={}",
            self.capture_failed
        )?;
        for mark in self.timeline.marks() {
            // These are already-owned copies. Output never reads live accounts.
            let snapshot = mark.snapshot;
            writeln!(
                writer,
                "phase={} elapsed={:?} capture={:?} failed={} remaining={:?} memory={:?} io={:?} source={:?} verification={:?}",
                mark.label,
                mark.elapsed,
                mark.capture_elapsed,
                snapshot.failed,
                snapshot.deadline_remaining,
                snapshot.memory,
                snapshot.io,
                snapshot.source_work,
                snapshot.verification
            )?;
            if self.sync_trace {
                sync_trace::write_phase(
                    writer,
                    mark.label,
                    snapshot.wall_unix_ns,
                    mark.elapsed,
                    mark.capture_elapsed,
                )?;
            }
        }
        Ok(())
    }
}

impl Drop for BuildDiagnostics<'_> {
    fn drop(&mut self) {
        let _ = self.write_to(&mut std::io::stderr().lock());
    }
}

mod tests;
