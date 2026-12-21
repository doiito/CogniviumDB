//! Online, plaintext writes can append to memory while a worker builds a run.
//! The physical maintenance lock is never released inside a merge.
use super::{CandidateMode, LocalStorage};
use cognivium_common::{Result, StableError};
use cognivium_storage_api::{CommitReceipt, MutationBatch, PreparedWrite};
use cognivium_types::CommitSeq;
use std::{
    ops::Deref,
    sync::{
        Arc, Mutex, MutexGuard,
        mpsc::{self, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

const LARGE_MERGE: usize = 64 * 1024 * 1024;

#[derive(Debug)]
struct Core {
    storage: LocalStorage,
    building: Mutex<bool>,
    counters: Counters,
    failure: Mutex<Option<OnlineMergeFailure>>,
    #[cfg(test)]
    pause: Mutex<Option<(SyncSender<()>, mpsc::Receiver<()>)>>,
    #[cfg(test)]
    pressure: Mutex<Option<SyncSender<()>>>,
    #[cfg(test)]
    installing: Mutex<Option<SyncSender<()>>>,
}

#[derive(Debug)]
struct Worker {
    wake: SyncSender<()>,
    handle: JoinHandle<()>,
}

/// Owns at most one worker. Drop before releasing the database directory lock.
/// Ordinary StorageEngine methods keep their synchronous contract.
#[derive(Debug)]
pub struct OnlineStorage {
    core: Arc<Core>,
    worker: Mutex<Option<Worker>>,
    threshold: usize,
}

impl Deref for OnlineStorage {
    type Target = LocalStorage;

    fn deref(&self) -> &Self::Target {
        &self.core.storage
    }
}

impl Drop for OnlineStorage {
    fn drop(&mut self) {
        if let Some(worker) = self
            .worker
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            drop(worker.wake);
            let _ = worker.handle.join();
        }
    }
}

/// Single writer admission spans preparation, WAL and publication. Finish or
/// drop it before requesting further maintenance, including disk inventory.
#[derive(Debug)]
pub struct OnlineWrite<'a> {
    write: Box<dyn PreparedWrite>,
    guard: MutexGuard<'a, bool>,
    owner: &'a OnlineStorage,
}

impl OnlineWrite<'_> {
    pub fn commit_seq(&self) -> CommitSeq {
        self.write.commit_seq()
    }

    pub fn publish(self, receipt: CommitReceipt) -> Result<()> {
        let Self {
            write,
            guard,
            owner,
        } = self;
        if owner.encrypted {
            return owner.publish_candidate(write, receipt);
        }
        owner.require_writable()?;
        let mode = if *guard {
            CandidateMode::ConcurrentAppend
        } else {
            CandidateMode::DeferredMaintenance
        };
        owner.publish_candidate_mode(write, receipt, mode)?;
        if *guard {
            owner
                .core
                .counters
                .overlapping_commits
                .fetch_add(1, Ordering::Relaxed);
        }
        drop(guard);
        owner.finish_online_commit()
    }
}

fn poisoned() -> StableError {
    StableError::new("LOCK_POISONED", "online compaction lock poisoned")
}

impl OnlineStorage {
    pub fn new(storage: LocalStorage) -> Self {
        Self {
            core: Arc::new(Core {
                storage,
                building: Mutex::new(false),
                counters: Counters::default(),
                failure: Mutex::new(None),
                #[cfg(test)]
                pause: Mutex::new(None),
                #[cfg(test)]
                pressure: Mutex::new(None),
                #[cfg(test)]
                installing: Mutex::new(None),
            }),
            worker: Mutex::new(None),
            threshold: LARGE_MERGE,
        }
    }

    /// Caller serializes commits. Physical operations retain the original
    /// maintenance and prepared gates, including on pressure retries.
    pub fn prepare_online(&self, batch: &MutationBatch) -> Result<OnlineWrite<'_>> {
        self.require_writable()?;
        loop {
            let guard = timed_gate(&self.core.building, &self.core.counters.writer_gate_wait_us)?;
            let write = if *guard {
                self.ensure_write_healthy()?;
                match self.prepare_candidate_mode(batch, CandidateMode::ConcurrentAppend) {
                    Err(e) if e.code == "STORAGE_BACKPRESSURE" => {
                        // Never wait on maintenance while holding an append window.
                        drop(guard);
                        #[cfg(test)]
                        if let Some(signal) = self.core.pressure.lock().unwrap().take() {
                            let _ = signal.send(());
                        }
                        drop(self.lock_maintenance_raw()?);
                        continue;
                    }
                    result => result?,
                }
            } else {
                self.prepare_candidate(batch)?
            };
            return Ok(OnlineWrite {
                write,
                guard,
                owner: self,
            });
        }
    }

    fn finish_online_commit(&self) -> Result<()> {
        let state = self.read_state()?;
        if !self.should_freeze(&state.delta) {
            return Ok(());
        }
        drop(state);
        if let Err(error) = self.freeze_and_schedule() {
            self.record_maintenance_error(&error)?;
        }
        Ok(())
    }

    fn freeze_and_schedule(&self) -> Result<()> {
        let _maintenance = self.lock_maintenance()?;
        self.freeze_locked()?;
        let large = {
            let state = self.read_state()?;
            self.select_compaction(&state)?.is_some_and(|plan| {
                state.file_view.runs[plan.start..plan.end]
                    .iter()
                    .fold(0usize, |sum, run| sum.saturating_add(run.encoded_len()))
                    >= self.threshold
            })
        };
        if large && self.schedule() {
            self.core.counters.scheduled.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.compact_until_stable_locked().map(|_| ())
    }

    fn schedule(&self) -> bool {
        let Ok(mut slot) = self.worker.lock() else {
            return false;
        };
        if slot.is_none() {
            let (wake, rx) = mpsc::sync_channel(1);
            let core = self.core.clone();
            let Ok(handle) =
                thread::Builder::new()
                    .name("cognivium-merge".into())
                    .spawn(move || {
                        while rx.recv().is_ok() {
                            let mut attempted = OnlineMergeFailure {
                                stage: "admission",
                                durable: CommitSeq(0),
                                input_bytes: 0,
                                code: String::new(),
                                retryable: false,
                            };
                            if let Err(error) = core.run(&mut attempted) {
                                attempted.retryable = error.retryable;
                                attempted.code = diagnostic_code(&error.code);
                                *core.failure.lock().unwrap_or_else(|e| e.into_inner()) =
                                    Some(attempted);
                                core.counters.worker_errors.fetch_add(1, Ordering::Release);
                                let _ = core.storage.record_maintenance_error(&error);
                            }
                        }
                    })
            else {
                return false;
            };
            *slot = Some(Worker { wake, handle });
        }
        slot.as_ref().is_some_and(|worker| {
            matches!(
                worker.wake.try_send(()),
                Ok(()) | Err(TrySendError::Full(()))
            )
        })
    }
}

impl Core {
    fn run(&self, attempted: &mut OnlineMergeFailure) -> Result<()> {
        let guard = self.building.lock().map_err(|_| poisoned())?;
        let _maintenance = self.storage.lock_maintenance()?;
        let mut gate = BuildGate {
            core: self,
            guard: Some(guard),
            attempted,
        };
        self.storage.compact_online_locked(&mut gate).map(|_| ())
    }
}

// Only the worker may open this window. It holds maintenance and owns the
// only transition out of the building phase, including on error and unwind.
pub(crate) struct BuildGate<'a> {
    core: &'a Core,
    guard: Option<MutexGuard<'a, bool>>,
    pub(crate) attempted: &'a mut OnlineMergeFailure,
}

impl BuildGate<'_> {
    pub(crate) fn open(&mut self) {
        let mut guard = self.guard.take().expect("worker owns the closed gate");
        *guard = true;
        drop(guard);
        #[cfg(test)]
        if let Some((started, release)) = self.core.pause.lock().unwrap().take() {
            let _ = started.send(());
            let _ = release.recv_timeout(std::time::Duration::from_secs(10));
        }
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        if self.guard.is_none() {
            #[cfg(test)]
            if let Some(signal) = self.core.installing.lock().unwrap().take() {
                let _ = signal.send(());
            }
            let mut guard = timed_gate(
                &self.core.building,
                &self.core.counters.install_gate_wait_us,
            )?;
            *guard = false;
            self.guard = Some(guard);
        }
        Ok(())
    }
}

impl Drop for BuildGate<'_> {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Last failure of the asynchronous compactor in this database instance.
/// Captures only diagnostic metadata. No path, record or error message.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct OnlineMergeFailure {
    pub stage: &'static str,
    /// Captured durable run frontier. Zero before the plan is selected.
    pub durable: CommitSeq,
    /// Encoded bytes chosen for this attempt. Zero before sizing the inputs.
    pub input_bytes: usize,
    pub code: String,
    pub retryable: bool,
}

fn diagnostic_code(code: &str) -> String {
    if (1..=96).contains(&code.len())
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    {
        code.into()
    } else {
        "OTHER".into()
    }
}

/// Constant-space counters. This snapshot never waits for file inventory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct OnlineWriteActivity {
    pub head: CommitSeq,
    pub durable: CommitSeq,
    pub freezes: u64,
    pub merges: u64,
    pub last_merge_us: u64,
    pub last_merge_input: usize,
    pub last_merge_output: usize,
    pub scheduled: u64,
    pub overlapping_commits: u64,
    pub writer_gate_wait_us: u64,
    pub install_gate_wait_us: u64,
    pub worker_errors: u64,
}

#[derive(Default, Debug)]
struct Counters {
    scheduled: AtomicU64,
    overlapping_commits: AtomicU64,
    writer_gate_wait_us: AtomicU64,
    install_gate_wait_us: AtomicU64,
    worker_errors: AtomicU64,
}

fn timed_gate<'a>(gate: &'a Mutex<bool>, wait: &AtomicU64) -> Result<MutexGuard<'a, bool>> {
    match gate.try_lock() {
        Ok(guard) => Ok(guard),
        Err(std::sync::TryLockError::Poisoned(_)) => Err(poisoned()),
        Err(std::sync::TryLockError::WouldBlock) => {
            let start = Instant::now();
            let guard = gate.lock().map_err(|_| poisoned())?;
            wait.fetch_add(
                u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            Ok(guard)
        }
    }
}

impl OnlineStorage {
    pub fn last_merge_failure(&self) -> Result<Option<OnlineMergeFailure>> {
        Ok(self.core.failure.lock().map_err(|_| poisoned())?.clone())
    }

    pub fn write_activity(&self) -> Result<OnlineWriteActivity> {
        let state = self.read_state()?;
        let counters = &self.core.counters;
        Ok(OnlineWriteActivity {
            head: state.head,
            durable: state.file_view.manifest.durable_delta_watermark,
            freezes: state.freezes_total,
            merges: state.compactions_total,
            last_merge_us: state.last_compaction_elapsed_micros,
            last_merge_input: state.last_compaction_input_bytes,
            last_merge_output: state.last_compaction_output_bytes,
            scheduled: counters.scheduled.load(Ordering::Relaxed),
            overlapping_commits: counters.overlapping_commits.load(Ordering::Relaxed),
            writer_gate_wait_us: counters.writer_gate_wait_us.load(Ordering::Relaxed),
            install_gate_wait_us: counters.install_gate_wait_us.load(Ordering::Relaxed),
            worker_errors: counters.worker_errors.load(Ordering::Acquire),
        })
    }
}

#[cfg(test)]
mod tests;
