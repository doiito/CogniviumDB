//! Budgeted postorder cleanup of an exclusively owned, fully validated tree.
//! Namespace/physical locks belong to the caller; this is not a filesystem sandbox.
use std::ffi::{OsStr, OsString};
use std::mem::size_of;
use std::path::{Component, Path, PathBuf};

use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};

use crate::directory_io::{DirectoryBatch, GovernedDirectory, MAX_DIRECTORY_PATH_BYTES};
use crate::{DeviceIoGovernor, IoContext};

mod deletion;
mod identity;
mod planning;
#[cfg(test)]
mod tests;
use identity::Identity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeCleanupEvent {
    BeforeMemberRemove,
    MemberRemoved,
    BeforeChildDirectoryRemove,
    ChildDirectoryRemoved,
    RootMembersSynced,
    BeforeMarkerRemove,
    MarkerRemoved,
    RootDirectorySynced,
    BeforeRootRemove,
    RootRemoved,
    ParentSynced,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TreeCleanupReport {
    pub complete: bool,
    pub validated_entries: usize,
    pub removed_members: usize,
    /// Actual successful unlinks, reported durably only when complete is true.
    pub removed_bytes: u64,
    pub removed_directory: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Start,
    Planning,
    Removing(usize),
    RootSync,
    MarkerRemove,
    RootFinalSync,
    RootRemove,
    ParentSync,
    Complete,
}

#[derive(Debug)]
struct Node {
    path: PathBuf,
    identity: Identity,
    is_directory: bool,
    bytes: u64,
    synced: bool,
    removed: bool,
}

/// A single owner retains the entire plan and original ancestor fees. A failed
/// planning cursor is fenced; mutation progress can resume without double counts.
#[derive(Debug)]
pub struct TreeCleanup {
    nodes: Vec<Node>,
    reader: Option<GovernedDirectory>,
    pending: Option<DirectoryBatch>,
    root: PathBuf,
    parent: PathBuf,
    marker: Option<OsString>,
    marker_index: Option<usize>,
    scan_index: usize,
    maximum_entries: usize,
    total_bytes: u64,
    phase: Phase,
    failed: bool,
    report: TreeCleanupReport,
    memory: SharedMemoryBudget,
    governor: Option<DeviceIoGovernor>,
    // All paths, nodes, readers and batches drop before their fees.
    _memory: MemoryReservation,
}

impl TreeCleanup {
    /// Admission only: no filesystem inspection or deletion occurs here.
    pub fn new(
        directory: &Path,
        maximum_entries: usize,
        marker_last: Option<&OsStr>,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        let parent = directory
            .parent()
            .filter(|path| !path.as_os_str().is_empty());
        if parent.is_none()
            || !normal_last(directory)
            || directory.as_os_str().as_encoded_bytes().len() > MAX_DIRECTORY_PATH_BYTES
            || directory.as_os_str().as_encoded_bytes().contains(&0)
            || maximum_entries == 0
            || maximum_entries > 65_536
            || marker_last.is_some_and(|value| {
                value.as_encoded_bytes().len() > 255
                    || value.as_encoded_bytes().contains(&0)
                    || Path::new(value).components().count() != 1
                    || !normal_last(Path::new(value))
            })
        {
            return Err(invalid("tree cleanup path or policy is invalid"));
        }
        let bytes = (maximum_entries + 1)
            .checked_mul(size_of::<Node>())
            .and_then(|bytes| {
                bytes.checked_add(4 * MAX_DIRECTORY_PATH_BYTES + size_of::<Self>() + 1024)
            })
            .ok_or_else(|| invalid("tree cleanup plan charge overflows"))?;
        let reservation = memory.reserve(bytes)?;
        let mut nodes = Vec::new();
        nodes
            .try_reserve_exact(maximum_entries + 1)
            .map_err(|_| invalid("tree cleanup plan allocation failed"))?;
        Ok(Self {
            nodes,
            reader: None,
            pending: None,
            root: directory.to_owned(),
            parent: parent.expect("validated parent").to_owned(),
            marker: marker_last.map(OsStr::to_owned),
            marker_index: None,
            scan_index: 0,
            maximum_entries,
            total_bytes: 0,
            phase: Phase::Start,
            failed: false,
            report: TreeCleanupReport::default(),
            memory: memory.clone(),
            governor: None,
            _memory: reservation,
        })
    }

    pub fn reserved_plan_bytes(&self) -> usize {
        self._memory.bytes()
    }

    /// Pure syscall progress observation. Removed bytes are not a durable
    /// receipt until complete; observing never admits I/O or clears a fence.
    pub fn progress(&self) -> TreeCleanupReport {
        self.report
    }

    /// Each call borrows the original cumulative budget. A partial result is
    /// progress, not a durable generation receipt. No scope or quota is refilled.
    pub fn advance(
        &mut self,
        governor: &DeviceIoGovernor,
        context: IoContext,
        budget: &mut ResourceBudget,
        mut event: impl FnMut(TreeCleanupEvent) -> Result<()>,
    ) -> Result<TreeCleanupReport> {
        if self.failed {
            return Err(StableError::new(
                "TREE_CLEANUP_FENCED",
                "tree planning cursor is fenced",
            ));
        }
        budget.check_deadline()?;
        if budget.remaining_candidates() == 0 {
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "tree cleanup requires work allowance",
            ));
        }
        if let Some(bound) = &self.governor {
            if !bound.shares_domain(governor) {
                return Err(StableError::new(
                    "TREE_CLEANUP_DOMAIN",
                    "tree cleanup device domain changed",
                ));
            }
            if !bound.shares_operation_binding(governor) {
                return Err(StableError::new(
                    "TREE_CLEANUP_ACCOUNT",
                    "tree cleanup explicit account changed",
                ));
            }
        } else {
            governor.require_write_allowed()?;
            self.governor = Some(governor.clone());
        }
        let governor = self
            .governor
            .as_ref()
            .expect("first advance bound the device")
            .clone();
        governor.require_write_allowed()?;
        while self.phase != Phase::Complete && budget.remaining_candidates() != 0 {
            let planning = matches!(self.phase, Phase::Start | Phase::Planning);
            let result = if planning {
                self.plan_step(&governor, context, budget)
            } else {
                budget.consume_candidates(1)?;
                self.delete_step(&governor, context, budget.deadline(), &mut event)
            };
            if result.is_err() && planning {
                self.failed = true;
            }
            result?;
        }
        budget.check_deadline()?;
        Ok(self.report)
    }
}

fn normal_last(path: &Path) -> bool {
    matches!(path.components().next_back(), Some(Component::Normal(_)))
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("TREE_CLEANUP_INVALID", message)
}

fn io_error(error: std::io::Error) -> StableError {
    cognivium_common::io_errors::stable_io_error("IO_ERROR", error)
}
