//! Joined, bounded file durability with the caller's original I/O account.
use std::{
    any::Any,
    fmt::Debug,
    fs::File,
    io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
};

use cognivium_common::{Deadline, Result, SharedMemoryBudget, StableError};

use crate::{DeviceIoGovernor, IoContext, stream_io::metadata_operation_until};

pub const MAX_SYNC_FILES: usize = 4096;
pub const MAX_SYNC_PARTICIPANTS: usize = 8;
const STACK_BYTES: usize = 256 * 1024;
const WORKER_MEMORY_BYTES: usize = STACK_BYTES + 64 * 1024;
const CONTROL_MEMORY_BYTES: usize = 4096;

/// A synchronous completion contract. Returning Ok means this exact file is
/// durable; queued or merely submitted work is not a completion.
pub trait FileSyncBackend: Debug + Send + Sync {
    fn sync_all(&self, file: &File) -> io::Result<()>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct BlockingFileSync;

impl FileSyncBackend for BlockingFileSync {
    fn sync_all(&self, file: &File) -> io::Result<()> {
        file.sync_all()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SyncBarrierAccounts<'a> {
    pub memory: &'a SharedMemoryBudget,
    pub governor: &'a DeviceIoGovernor,
    pub context: IoContext,
    pub deadline: Deadline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncBarrierReceipt {
    pub files_synced: usize,
    pub participants: usize,
    /// Governance charge, not a claim about total process or kernel RSS.
    pub reserved_memory_bytes: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct DurabilityBarrier {
    participants: usize,
}

impl Default for DurabilityBarrier {
    fn default() -> Self {
        Self { participants: 1 }
    }
}

impl DurabilityBarrier {
    pub fn new(maximum_participants: usize) -> Result<Self> {
        if !(1..=MAX_SYNC_PARTICIPANTS).contains(&maximum_participants) {
            return Err(error(
                "DURABILITY_CONFIG",
                "invalid durability participant limit",
            ));
        }
        Ok(Self {
            participants: maximum_participants,
        })
    }

    pub fn required_memory_bytes(self, file_count: usize) -> Result<usize> {
        if file_count > MAX_SYNC_FILES {
            return Err(error(
                "DURABILITY_LIMIT",
                "file count exceeds durability bound",
            ));
        }
        if file_count == 0 {
            return Ok(0);
        }
        self.participants
            .min(file_count)
            .saturating_sub(1)
            .checked_mul(WORKER_MEMORY_BYTES)
            .and_then(|bytes| bytes.checked_add(CONTROL_MEMORY_BYTES))
            .ok_or_else(|| error("DURABILITY_LIMIT", "durability memory overflow"))
    }

    pub fn sync_files(
        self,
        files: &[File],
        accounts: SyncBarrierAccounts<'_>,
        backend: &dyn FileSyncBackend,
    ) -> Result<SyncBarrierReceipt> {
        self.sync_with_spawn_check(files, accounts, backend, |_| Ok(()))
    }

    fn sync_with_spawn_check(
        self,
        files: &[File],
        accounts: SyncBarrierAccounts<'_>,
        backend: &dyn FileSyncBackend,
        mut before_spawn: impl FnMut(usize) -> io::Result<()>,
    ) -> Result<SyncBarrierReceipt> {
        let bytes = self.required_memory_bytes(files.len())?;
        let governor = accounts.governor.capture_required_write_operation()?;
        governor.require_write_allowed()?;
        check_deadline(&governor, accounts.deadline)?;
        if files.is_empty() {
            return Ok(SyncBarrierReceipt {
                files_synced: 0,
                participants: 0,
                reserved_memory_bytes: 0,
            });
        }
        let _memory = accounts.memory.reserve(bytes)?;
        let participants = self.participants.min(files.len());
        let work = Work {
            files,
            governor: &governor,
            context: accounts.context,
            deadline: accounts.deadline,
            backend,
            next: AtomicUsize::new(0),
            stopped: AtomicBool::new(false),
        };
        // All borrowed files, reservations and account bindings outlive joins,
        // including error and unwind. No detached threads or FD clones.
        let completed = thread::scope(|scope| {
            let mut handles: [Option<thread::ScopedJoinHandle<'_, Outcome>>;
                MAX_SYNC_PARTICIPANTS - 1] = std::array::from_fn(|_| None);
            let mut starts: [Option<mpsc::SyncSender<()>>; MAX_SYNC_PARTICIPANTS - 1] =
                std::array::from_fn(|_| None);
            for slot in 0..participants - 1 {
                let (send, receive) = mpsc::sync_channel(1);
                let worker = &work;
                let spawned = before_spawn(slot).and_then(|()| {
                    thread::Builder::new()
                        .stack_size(STACK_BYTES)
                        .spawn_scoped(scope, move || {
                            if receive.recv().is_err() {
                                return Outcome::Completed(0);
                            }
                            worker.run()
                        })
                });
                match spawned {
                    Ok(handle) => {
                        handles[slot] = Some(handle);
                        starts[slot] = Some(send);
                    }
                    Err(_) => {
                        work.stopped.store(true, Ordering::Release);
                        // Disconnection releases every already-spawned worker
                        // without calling the backend. Scope joins before Err.
                        drop(starts);
                        return Err(error(
                            "DURABILITY_WORKER_SPAWN",
                            "durability worker could not start",
                        ));
                    }
                }
            }
            let mut start_failed = false;
            for start in starts.into_iter().flatten() {
                if start.send(()).is_err() {
                    work.stopped.store(true, Ordering::Release);
                    start_failed = true;
                }
            }
            let mut aggregate = Aggregate::default();
            aggregate.accept(work.run());
            for handle in handles.into_iter().flatten() {
                aggregate.accept(match handle.join() {
                    Ok(outcome) => outcome,
                    Err(payload) => Outcome::Panicked(payload),
                });
            }
            if let Some(payload) = aggregate.panic {
                resume_unwind(payload);
            }
            if let Some((_, error)) = aggregate.failure {
                return Err(error);
            }
            if start_failed {
                return Err(error(
                    "DURABILITY_WORKER_START",
                    "durability start gate failed",
                ));
            }
            Ok(aggregate.completed)
        })?;
        check_deadline(&governor, accounts.deadline)?;
        if completed != files.len() {
            return Err(error(
                "DURABILITY_INCOMPLETE",
                "durability completion count disagrees",
            ));
        }
        Ok(SyncBarrierReceipt {
            files_synced: completed,
            participants,
            reserved_memory_bytes: bytes,
        })
    }
}

struct Work<'a> {
    files: &'a [File],
    governor: &'a DeviceIoGovernor,
    context: IoContext,
    deadline: Deadline,
    backend: &'a dyn FileSyncBackend,
    next: AtomicUsize,
    stopped: AtomicBool,
}

impl Work<'_> {
    fn run(&self) -> Outcome {
        match catch_unwind(AssertUnwindSafe(|| self.drive())) {
            Ok(outcome) => outcome,
            Err(payload) => {
                self.stopped.store(true, Ordering::Release);
                Outcome::Panicked(payload)
            }
        }
    }

    fn drive(&self) -> Outcome {
        let mut completed = 0;
        while !self.stopped.load(Ordering::Acquire) {
            let index = self.next.fetch_add(1, Ordering::Relaxed);
            let Some(file) = self.files.get(index) else {
                break;
            };
            if self.stopped.load(Ordering::Acquire) {
                break;
            }
            if let Err(error) =
                metadata_operation_until(self.governor, self.context, self.deadline, || {
                    self.backend.sync_all(file)
                })
            {
                self.stopped.store(true, Ordering::Release);
                return Outcome::Failed(index, error);
            }
            completed += 1;
        }
        Outcome::Completed(completed)
    }
}

enum Outcome {
    Completed(usize),
    Failed(usize, StableError),
    Panicked(Box<dyn Any + Send>),
}

#[derive(Default)]
struct Aggregate {
    completed: usize,
    failure: Option<(usize, StableError)>,
    panic: Option<Box<dyn Any + Send>>,
}

impl Aggregate {
    fn accept(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Completed(count) => self.completed += count,
            Outcome::Failed(index, error) => {
                if self.failure.as_ref().is_none_or(|(old, _)| index < *old) {
                    self.failure = Some((index, error));
                }
            }
            Outcome::Panicked(payload) => {
                if self.panic.is_none() {
                    self.panic = Some(payload);
                }
            }
        }
    }
}

fn check_deadline(governor: &DeviceIoGovernor, deadline: Deadline) -> Result<()> {
    governor.check_operation_available()?;
    deadline.check().map_err(|_| StableError {
        code: "IO_ADMISSION_TIMEOUT".into(),
        message: "absolute durability deadline expired".into(),
        retryable: true,
    })
}

fn error(code: &'static str, message: &'static str) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests;
