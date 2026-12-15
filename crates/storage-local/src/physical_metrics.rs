//! Observed encrypted directory bytes, updated by the actual format owners.
//! No telemetry lock is held across I/O or a caller callback.
use std::fs::File;
use std::io::{self, IoSlice, Write};
use std::mem::{align_of, size_of};
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::publication::{PublicationPhase, RecoveryFence, RecoveryStatus};
use cognivium_common::{MemoryReservation, Result, SharedMemoryBudget, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, current_io_context};

use crate::config::LocalStorageConfig;
use crate::metadata_io::{self, MetadataMemoryPool};

#[derive(Clone, Copy)]
pub(crate) enum ControlFile {
    Slot0,
    Slot1,
    Head,
}
impl ControlFile {
    pub(crate) fn slot(slot: u8) -> Result<Self> {
        match slot {
            0 => Ok(Self::Slot0),
            1 => Ok(Self::Slot1),
            _ => Err(inconsistent()),
        }
    }
    fn index(self) -> usize {
        match self {
            Self::Slot0 => 0,
            Self::Slot1 => 1,
            Self::Head => 2,
        }
    }
    fn named(name: &str) -> Option<Self> {
        match name {
            "MANIFEST-0.enc" => Some(Self::Slot0),
            "MANIFEST-1.enc" => Some(Self::Slot1),
            "MANIFEST.head" => Some(Self::Head),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Facts {
    pub(crate) managed: u64,
    pub(crate) active: u64,
    control: [u64; 3],
    uncertain_files: usize,
    invalid: bool,
    pub(crate) retired_pending: usize,
    pub(crate) lease_skips_total: u64,
    pub(crate) quarantined_files_total: u64,
    pub(crate) quarantined_bytes_total: u64,
    pub(crate) purged_files_total: u64,
    pub(crate) purged_bytes_total: u64,
}
impl Facts {
    fn add(&mut self, bytes: u64) {
        match self.managed.checked_add(bytes) {
            Some(next) => self.managed = next,
            None => self.invalid = true,
        }
    }
    fn remove(&mut self, bytes: u64) {
        match self.managed.checked_sub(bytes) {
            Some(next) => self.managed = next,
            None => self.invalid = true,
        }
    }
}

#[derive(Debug)]
pub(crate) struct PhysicalMetrics {
    facts: Mutex<Facts>,
    fence: Arc<RecoveryFence>,
    owner_available: AtomicBool,
    account: SharedMemoryBudget,
    pub(crate) key_owners: Arc<crate::historical_keys::HistoricalKeyOwners>,
    // Charge before Arc allocation and keep the original lineage until last drop.
    _memory: MemoryReservation,
}
impl PhysicalMetrics {
    pub(crate) fn new(account: &SharedMemoryBudget) -> Result<Arc<Self>> {
        let bytes = arc_bytes::<Self>()?
            .checked_add(arc_bytes::<RecoveryFence>()?)
            .ok_or_else(inconsistent)?;
        let memory = account.reserve(bytes)?;
        let key_owners = crate::historical_keys::HistoricalKeyOwners::new(account)?;
        Ok(Arc::new(Self {
            facts: Mutex::new(Facts::default()),
            fence: Arc::new(RecoveryFence::default()),
            owner_available: AtomicBool::new(true),
            account: account.clone(),
            key_owners,
            _memory: memory,
        }))
    }
    pub(crate) fn shares_account(&self, account: &SharedMemoryBudget) -> bool {
        self.account.shares_account(account)
    }
    pub(crate) fn fence(&self) -> Arc<RecoveryFence> {
        self.fence.clone()
    }
    pub(crate) fn publication_status(&self) -> RecoveryStatus {
        let status = self.fence.status();
        if status.recovery_required || self.owner_available.load(Ordering::Acquire) {
            status
        } else {
            RecoveryStatus {
                recovery_required: true,
                first_failed_phase: Some(PublicationPhase::MemoryInstall),
            }
        }
    }
    pub(crate) fn handoff(&self) -> OwnerHandoff<'_> {
        OwnerHandoff {
            metrics: self,
            complete: false,
        }
    }
    pub(crate) fn observe_directory(
        &self,
        directory: &Path,
        config: &LocalStorageConfig,
        governor: &DeviceIoGovernor,
        memory: &MetadataMemoryPool,
        active: u64,
        mut recognized: impl FnMut(&str) -> bool,
    ) -> Result<()> {
        // Only authenticated open calls this. Rebind retains this same ledger;
        // live metrics and live writers never perform an observation scan.
        let context = current_io_context();
        let mut observed = Facts::default();
        metadata_io::try_fold_directory_bounded(
            directory,
            config.max_directory_entries,
            governor,
            context,
            memory,
            |entry| {
                let name = entry.name.to_str().ok_or_else(inconsistent)?;
                if !entry.file_type.is_file() || !recognized(name) {
                    return Err(inconsistent());
                }
                let metadata =
                    metadata_io::symlink_metadata(&directory.join(name), governor, context)?;
                if !metadata.file_type().is_file() {
                    return Err(inconsistent());
                }
                let bytes = metadata.len();
                observed.managed = observed
                    .managed
                    .checked_add(bytes)
                    .ok_or_else(inconsistent)?;
                if let Some(control) = ControlFile::named(name) {
                    observed.control[control.index()] = bytes;
                }
                Ok(())
            },
        )?;
        if active > observed.managed || observed.control[ControlFile::Head.index()] == 0 {
            return Err(inconsistent());
        }
        observed.active = active;
        *self.facts.lock().map_err(|_| inconsistent())? = observed;
        Ok(())
    }
    pub(crate) fn observed(&self) -> Result<Facts> {
        let facts = self.facts.lock().map_err(|_| inconsistent())?;
        if facts.invalid || facts.uncertain_files != 0 {
            return Err(inconsistent());
        }
        Ok(*facts)
    }
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Result<(u64, u64)> {
        let facts = self.observed()?;
        Ok((facts.active, facts.managed))
    }
    fn update(&self, update: impl FnOnce(&mut Facts)) {
        if let Ok(mut facts) = self.facts.lock() {
            update(&mut facts);
        }
    }
    pub(crate) fn remove_known_file(&self, bytes: u64) {
        self.update(|facts| facts.remove(bytes));
    }
    pub(crate) fn record_lease_skips(&self, skipped: usize) {
        if skipped != 0 {
            self.update(|facts| {
                facts.lease_skips_total = facts.lease_skips_total.saturating_add(skipped as u64);
            });
        }
    }
    pub(crate) fn record_quarantine(&self, bytes: u64) {
        self.update(|facts| {
            facts.quarantined_files_total = facts.quarantined_files_total.saturating_add(1);
            facts.quarantined_bytes_total = facts.quarantined_bytes_total.saturating_add(bytes);
        });
    }
    pub(crate) fn remove_retired_file(&self, bytes: u64) {
        self.update(|facts| {
            facts.remove(bytes);
            facts.purged_files_total = facts.purged_files_total.saturating_add(1);
            facts.purged_bytes_total = facts.purged_bytes_total.saturating_add(bytes);
        });
    }
    pub(crate) fn publish_active(&self, bytes: u64) {
        self.update(|facts| facts.active = bytes);
    }
    pub(crate) fn publish_retired_pending(&self, count: usize) {
        self.update(|facts| facts.retired_pending = count);
    }
    pub(crate) fn retired_pending(&self) -> Result<usize> {
        Ok(self.observed()?.retired_pending)
    }
    pub(crate) fn track_file(self: &Arc<Self>) -> Result<FileBytes> {
        let memory = self.account.reserve(size_of::<FileBytes>())?;
        Ok(FileBytes {
            metrics: self.clone(),
            position: Some(0),
            length: 0,
            entries: 1,
            uncertain: false,
            _memory: memory,
        })
    }
}

pub(crate) struct OwnerHandoff<'a> {
    metrics: &'a PhysicalMetrics,
    complete: bool,
}
impl OwnerHandoff<'_> {
    pub(crate) fn complete(mut self) {
        self.complete = true;
    }
}
impl Drop for OwnerHandoff<'_> {
    fn drop(&mut self) {
        if !self.complete {
            self.metrics.owner_available.store(false, Ordering::Release);
        }
    }
}

/// One real inode's progress and currently owned directory entries.
#[derive(Debug)]
pub(crate) struct FileBytes {
    metrics: Arc<PhysicalMetrics>,
    position: Option<u64>,
    length: u64,
    entries: u64,
    uncertain: bool,
    _memory: MemoryReservation,
}
impl FileBytes {
    pub(crate) fn seek(&mut self, position: Option<u64>) {
        self.position = position;
    }
    pub(crate) fn read_result(&mut self, result: &io::Result<usize>) {
        self.position = result.as_ref().ok().and_then(|bytes| {
            self.position
                .and_then(|position| position.checked_add(*bytes as u64))
        });
    }
    fn write_result(&mut self, result: &io::Result<usize>) {
        match result {
            Ok(bytes) => {
                self.position = self
                    .position
                    .and_then(|position| position.checked_add(*bytes as u64));
                if let Some(position) = self.position {
                    self.set_length(self.length.max(position));
                } else {
                    self.mark_uncertain();
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::Interrupted
                        | io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                ) => {}
            Err(_) => self.mark_uncertain(),
        }
    }
    fn set_length(&mut self, length: u64) {
        let previous = self.length;
        let entries = self.entries;
        self.metrics.update(|facts| {
            let delta = length.abs_diff(previous).checked_mul(entries);
            match delta {
                Some(bytes) if length >= previous => facts.add(bytes),
                Some(bytes) => facts.remove(bytes),
                None => facts.invalid = true,
            }
        });
        self.length = length;
    }
    fn mark_uncertain(&mut self) {
        if !self.uncertain {
            self.metrics
                .update(|facts| match facts.uncertain_files.checked_add(1) {
                    Some(next) => facts.uncertain_files = next,
                    None => facts.invalid = true,
                });
            self.uncertain = true;
        }
    }
    fn clear_uncertain(&mut self) {
        if self.uncertain {
            self.metrics
                .update(|facts| match facts.uncertain_files.checked_sub(1) {
                    Some(next) => facts.uncertain_files = next,
                    None => facts.invalid = true,
                });
            self.uncertain = false;
        }
    }
    pub(crate) fn confirm_length(&mut self, physical_bytes: u64) {
        self.set_length(physical_bytes);
        self.clear_uncertain();
    }
    pub(crate) fn linked(&mut self) {
        self.metrics.update(|facts| facts.add(self.length));
        match self.entries.checked_add(1) {
            Some(next) => self.entries = next,
            None => self.metrics.update(|facts| facts.invalid = true),
        }
    }
    pub(crate) fn removed(&mut self) {
        self.metrics.update(|facts| facts.remove(self.length));
        match self.entries.checked_sub(1) {
            Some(next) => self.entries = next,
            None => self.metrics.update(|facts| facts.invalid = true),
        }
        if self.entries == 0 {
            self.clear_uncertain();
        }
    }
    pub(crate) fn replaced(&self, control: ControlFile) {
        self.metrics.update(|facts| {
            facts.remove(facts.control[control.index()]);
            facts.control[control.index()] = self.length;
        });
    }
    pub(crate) fn length(&self) -> u64 {
        self.length
    }
}

/// Sits inside governed I/O, so admission errors do not imply unknown OS progress.
pub(crate) struct ObservedWriter<'a> {
    file: &'a mut File,
    bytes: Option<&'a mut FileBytes>,
}
impl<'a> ObservedWriter<'a> {
    pub(crate) fn new(file: &'a mut File, bytes: Option<&'a mut FileBytes>) -> Self {
        Self { file, bytes }
    }
    fn record(&mut self, result: &io::Result<usize>) {
        if let Some(bytes) = &mut self.bytes {
            bytes.write_result(result);
        }
    }
}
impl Write for ObservedWriter<'_> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let result = self.file.write(buffer);
        self.record(&result);
        result
    }
    fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
        let result = self.file.write_vectored(buffers);
        self.record(&result);
        result
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub(crate) struct ControlWriter {
    file: File,
    pub(crate) bytes: FileBytes,
}
impl ControlWriter {
    pub(crate) fn new(file: File, bytes: FileBytes) -> Self {
        Self { file, bytes }
    }

    pub(crate) fn into_file(self) -> File {
        self.file
    }
}
impl Deref for ControlWriter {
    type Target = File;
    fn deref(&self) -> &File {
        &self.file
    }
}
impl Write for ControlWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        ObservedWriter::new(&mut self.file, Some(&mut self.bytes)).write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn inconsistent() -> StableError {
    StableError::new(
        "STORAGE_METRICS_UNTRUSTED",
        "encrypted physical byte observation requires authenticated reopen",
    )
}

fn arc_bytes<T>() -> Result<usize> {
    let alignment = align_of::<T>().max(align_of::<usize>());
    let bytes = size_of::<T>()
        .checked_add(2 * size_of::<usize>())
        .and_then(|bytes| bytes.checked_add(alignment - 1))
        .ok_or_else(inconsistent)?;
    Ok(bytes & !(alignment - 1))
}
