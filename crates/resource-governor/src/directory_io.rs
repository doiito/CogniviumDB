//! Bounded synchronous directory batches with allocation ownership and I/O admission.
use std::ffi::{OsStr, OsString};
use std::fs::{self, FileType, ReadDir};
use std::path::Path;

use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};

use crate::stream_io::{metadata_operation, metadata_result_operation};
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
    finished: bool,
    failed: bool,
    _reservation: MemoryReservation,
}

impl std::fmt::Debug for GovernedDirectory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedDirectory")
            .field("finished", &self.finished)
            .field("failed", &self.failed)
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
        if path.as_os_str().is_empty()
            || path.as_os_str().as_encoded_bytes().len() > MAX_DIRECTORY_PATH_BYTES
        {
            return Err(limit("directory path is empty or exceeds its byte limit"));
        }
        let reservation = memory.reserve(DIRECTORY_HANDLE_MEMORY_BYTES)?;
        let reader = metadata_operation(governor, context, || fs::read_dir(path))?;
        Ok(Self {
            reader,
            governor: governor.clone(),
            context,
            memory: memory.clone(),
            finished: false,
            failed: false,
            _reservation: reservation,
        })
    }

    /// One metadata admission per bounded batch (including the final EOF probe),
    /// not one per OS syscall. Errors fence the cursor; a partial batch is never
    /// skipped by retrying. Retained batches keep charging their actual parent.
    pub fn next_batch(&mut self) -> Result<Option<DirectoryBatch>> {
        if self.failed {
            return Err(StableError::new(
                "DIRECTORY_READ_FAILED",
                "directory cursor is fenced",
            ));
        }
        if self.finished {
            return Ok(None);
        }
        let result = self.read_batch();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn read_batch(&mut self) -> Result<Option<DirectoryBatch>> {
        let reservation = self.memory.reserve(DIRECTORY_BATCH_MEMORY_BYTES)?;
        let mut entries = Vec::new();
        entries
            .try_reserve_exact(DIRECTORY_BATCH_ENTRIES)
            .map_err(|_| limit("directory batch allocation failed"))?;
        let finished = metadata_result_operation(&self.governor, self.context, || {
            while entries.len() < DIRECTORY_BATCH_ENTRIES {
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
        })?;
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
