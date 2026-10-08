//! Bounded synchronous directory batches with allocation ownership and I/O admission.
use std::ffi::{OsStr, OsString};
use std::fs::{self, FileType, ReadDir};
use std::path::Path;

use cognivium_common::{
    Deadline, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};

use crate::stream_io::{
    metadata_operation, metadata_operation_until, metadata_result_operation,
    metadata_result_operation_until,
};
use crate::{DeviceIoGovernor, IoContext};

pub const DIRECTORY_BATCH_ENTRIES: usize = 64;
pub const MAX_DIRECTORY_PATH_BYTES: usize = 4096;
pub const MAX_DIRECTORY_NAME_BYTES: usize = 255;
/// Conservative fixed handle/path workspace, not an allocator RSS measurement.
pub const DIRECTORY_HANDLE_MEMORY_BYTES: usize = 64 * 1024;
pub const DIRECTORY_BATCH_MEMORY_BYTES: usize = DIRECTORY_BATCH_ENTRIES
    * (std::mem::size_of::<DirectoryEntry>() + 2 * MAX_DIRECTORY_NAME_BYTES + 128)
    + 2 * MAX_DIRECTORY_PATH_BYTES;

pub struct DirectoryEntry {
    name: OsString,
    kind: FileType,
}

impl DirectoryEntry {
    pub fn name(&self) -> &OsStr {
        &self.name
    }

    pub fn file_type(&self) -> FileType {
        self.kind
    }
}

impl std::fmt::Debug for DirectoryEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DirectoryEntry")
            .field("name_bytes", &self.name.as_encoded_bytes().len())
            .field("kind", &self.kind)
            .finish()
    }
}

/// Entries cannot be moved out without retaining their allocation charge.
#[derive(Debug)]
pub struct DirectoryBatch {
    entries: Vec<DirectoryEntry>,
    _reservation: MemoryReservation,
}

impl DirectoryBatch {
    pub fn entries(&self) -> &[DirectoryEntry] {
        &self.entries
    }
}

pub struct GovernedDirectory {
    reader: ReadDir,
    governor: DeviceIoGovernor,
    context: IoContext,
    memory: SharedMemoryBudget,
    deadline: Option<Deadline>,
    finished: bool,
    failed: bool,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for GovernedDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedDirectory")
            .field("finished", &self.finished)
            .field("failed", &self.failed)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl GovernedDirectory {
    /// The owner supplies namespace validation and exclusive mutation control.
    /// No implicit unbounded account is created, and the root is not canonicalized.
    pub fn open(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
        memory: &SharedMemoryBudget,
    ) -> Result<Self> {
        Self::open_inner(path, governor, context, memory, None, None)
    }

    /// Retains the caller's absolute deadline for the whole reader lifetime.
    /// Later windows cannot extend it. Admission preserves stricter I/O scopes.
    pub fn open_with_deadline(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        deadline.check()?;
        Self::open_inner(
            path,
            governor,
            context,
            memory,
            Some(deadline),
            Some(deadline),
        )
    }

    /// Bounds opening by the current window, without imposing that window's
    /// expiry on a lifecycle reader. Later reads still need their own budget.
    /// Explicitly captured I/O accounts are never replaced or detached.
    pub fn open_for_window(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<Self> {
        deadline.check()?;
        Self::open_inner(path, governor, context, memory, Some(deadline), None)
    }

    fn open_inner(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
        memory: &SharedMemoryBudget,
        open_deadline: Option<Deadline>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        if path.as_os_str().is_empty()
            || path.as_os_str().as_encoded_bytes().len() > MAX_DIRECTORY_PATH_BYTES
        {
            return Err(limit("directory path is empty or exceeds its byte limit"));
        }
        let reservation = memory.reserve(DIRECTORY_HANDLE_MEMORY_BYTES)?;
        let reader = match open_deadline {
            Some(deadline) => {
                metadata_operation_until(governor, context, deadline, || fs::read_dir(path))?
            }
            None => metadata_operation(governor, context, || fs::read_dir(path))?,
        };
        Ok(Self {
            reader,
            governor: governor.clone(),
            context,
            memory: memory.clone(),
            deadline,
            finished: false,
            failed: false,
            _reservation: reservation,
        })
    }

    /// One metadata admission per bounded batch (including the final EOF probe),
    /// not one per OS syscall. Errors fence the cursor; a partial batch is never
    /// skipped by retrying. Retained batches keep charging their actual parent.
    pub fn next_batch(&mut self) -> Result<Option<DirectoryBatch>> {
        self.check_cursor()?;
        if let Some(deadline) = self.deadline {
            deadline.check()?;
        }
        self.read_and_fence(DIRECTORY_BATCH_ENTRIES, self.deadline, || Ok(()))
    }

    /// No uncharged lookahead: each attempted `ReadDir::next`, including the
    /// first EOF probe, costs one candidate before advancing the OS cursor.
    /// A full window need not prove EOF. Preflight refusal does not advance or
    /// fence the reader; an execution error fences possibly partial progress.
    pub fn next_batch_with_budget(
        &mut self,
        maximum_entries: usize,
        budget: &mut ResourceBudget,
    ) -> Result<Option<DirectoryBatch>> {
        self.check_cursor()?;
        if maximum_entries == 0 || maximum_entries > DIRECTORY_BATCH_ENTRIES {
            return Err(limit("directory window entry limit is outside 1..=64"));
        }
        budget.check_deadline()?;
        let deadline = self
            .deadline
            .map_or(budget.deadline(), |value| value.min(budget.deadline()));
        deadline.check()?;
        if budget.remaining_candidates() == 0 {
            return Err(StableError::new(
                "BUDGET_EXCEEDED",
                "directory window requires a candidate allowance",
            ));
        }
        let maximum_entries = maximum_entries.min(budget.remaining_candidates());
        self.read_and_fence(maximum_entries, Some(deadline), || {
            budget.consume_candidates(1)
        })
    }

    fn check_cursor(&self) -> Result<()> {
        if self.failed {
            Err(StableError::new(
                "DIRECTORY_READ_FAILED",
                "directory cursor is fenced",
            ))
        } else {
            Ok(())
        }
    }

    fn read_and_fence(
        &mut self,
        maximum_entries: usize,
        deadline: Option<Deadline>,
        before_entry: impl FnMut() -> Result<()>,
    ) -> Result<Option<DirectoryBatch>> {
        if self.finished {
            return Ok(None);
        }
        let result = self.read_batch(maximum_entries, deadline, before_entry);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn read_batch(
        &mut self,
        maximum_entries: usize,
        deadline: Option<Deadline>,
        mut before_entry: impl FnMut() -> Result<()>,
    ) -> Result<Option<DirectoryBatch>> {
        let reservation = self.memory.reserve(DIRECTORY_BATCH_MEMORY_BYTES)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(DIRECTORY_BATCH_ENTRIES)
            .map_err(|_| limit("directory batch allocation failed"))?;
        let read = || {
            while entries.len() < maximum_entries {
                if let Some(deadline) = deadline {
                    deadline.check()?;
                }
                before_entry()?;
                let Some(entry) = self.reader.next().transpose().map_err(io_error)? else {
                    return Ok(true);
                };
                let name = entry.file_name();
                if name.is_empty() || name.as_encoded_bytes().len() > MAX_DIRECTORY_NAME_BYTES {
                    return Err(limit("directory entry name exceeds its byte limit"));
                }
                let kind = entry.file_type().map_err(io_error)?;
                entries.push(DirectoryEntry { name, kind });
            }
            Ok(false)
        };
        let finished = match deadline {
            Some(deadline) => {
                metadata_result_operation_until(&self.governor, self.context, deadline, read)?
            }
            None => metadata_result_operation(&self.governor, self.context, read)?,
        };
        self.finished = finished;
        if entries.is_empty() {
            Ok(None)
        } else {
            Ok(Some(DirectoryBatch {
                entries,
                _reservation: reservation,
            }))
        }
    }
}

fn limit(message: &'static str) -> StableError {
    StableError::new("DIRECTORY_LIMIT", message)
}

fn io_error(error: std::io::Error) -> StableError {
    cognivium_common::io_errors::stable_io_error("IO_ERROR", error)
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod window_tests;
