use std::{
    fs::{self, File, OpenOptions, ReadDir},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{IoOutcome, IoRequest};
use serde::Serialize;

use crate::{
    ReclaimReport, RecoveryPackConfig, files, format,
    model::{ReclaimFaultPoint, ReclaimHooks},
    resources::RecoveryPackIo,
};

#[cfg(test)]
mod bench;

const DIRECTORY_ENTRY_QUANTUM: usize = 64;
const MAX_DIRECTORY_ENTRY_NAME_BYTES: usize = 255;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct RecoveryPackNamespaceSnapshot {
    pub inventory_scan_passes: u64,
    pub inventory_entries: u64,
    pub inventory_quanta: u64,
    pub reconcile_validation_passes: u64,
    pub reconcile_mutation_passes: u64,
    pub reconcile_entries: u64,
    pub reconcile_quanta: u64,
    pub verified_opens: u64,
    pub admission_failures: u64,
}

#[derive(Debug, Default)]
pub struct RecoveryPackNamespaceCounters {
    inventory_scan_passes: AtomicU64,
    inventory_entries: AtomicU64,
    inventory_quanta: AtomicU64,
    reconcile_validation_passes: AtomicU64,
    reconcile_mutation_passes: AtomicU64,
    reconcile_entries: AtomicU64,
    reconcile_quanta: AtomicU64,
    verified_opens: AtomicU64,
    admission_failures: AtomicU64,
}

impl RecoveryPackNamespaceCounters {
    pub fn snapshot(&self) -> RecoveryPackNamespaceSnapshot {
        RecoveryPackNamespaceSnapshot {
            inventory_scan_passes: load(&self.inventory_scan_passes),
            inventory_entries: load(&self.inventory_entries),
            inventory_quanta: load(&self.inventory_quanta),
            reconcile_validation_passes: load(&self.reconcile_validation_passes),
            reconcile_mutation_passes: load(&self.reconcile_mutation_passes),
            reconcile_entries: load(&self.reconcile_entries),
            reconcile_quanta: load(&self.reconcile_quanta),
            verified_opens: load(&self.verified_opens),
            admission_failures: load(&self.admission_failures),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Inventory {
    pub(crate) next_id: u64,
}

pub(crate) struct VerifiedRegularFile {
    pub(crate) file: File,
    pub(crate) bytes: u64,
}

pub(crate) fn path_exists(path: &Path, io: RecoveryPackIo<'_>) -> Result<bool> {
    metadata(io, || path.try_exists().map_err(format::io_error))
}

pub(crate) fn ensure_directory(path: &Path, io: RecoveryPackIo<'_>) -> Result<()> {
    metadata(io, || {
        let metadata = fs::symlink_metadata(path).map_err(format::io_error)?;
        if metadata.file_type().is_dir() {
            Ok(())
        } else {
            Err(format::corrupt("recovery path is not a real directory"))
        }
    })
}

pub(crate) fn inventory(
    directory: &Path,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
) -> Result<Inventory> {
    inventory_with_names(directory, config, io, false)
}

pub(crate) fn inventory_encrypted(
    directory: &Path,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
) -> Result<Inventory> {
    inventory_with_names(directory, config, io, true)
}

fn inventory_with_names(
    directory: &Path,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    encrypted: bool,
) -> Result<Inventory> {
    let counters = io.namespace_counters;
    increment_optional(counters.map(|value| &value.inventory_scan_passes));
    let mut iterator = open_directory(directory, io)?;
    let mut entries = 0_usize;
    let mut maximum_id = 0_u64;
    loop {
        let (chunk_entries, finished, chunk_maximum) =
            metadata(io, || -> Result<(usize, bool, u64)> {
                let mut chunk_entries = 0_usize;
                let mut chunk_maximum = maximum_id;
                while chunk_entries < DIRECTORY_ENTRY_QUANTUM {
                    let Some(entry) = iterator.next().transpose().map_err(format::io_error)? else {
                        return Ok((chunk_entries, true, chunk_maximum));
                    };
                    validate_regular_name(&entry)?;
                    let name = entry_name(&entry)?;
                    let id = if encrypted {
                        files::parse_encrypted_pack_name(&name)
                    } else {
                        files::parse_pack_name(&name)
                    };
                    if let Some(id) = id {
                        chunk_maximum = chunk_maximum.max(id);
                    } else if !files::is_temporary(&name) {
                        return Err(format::corrupt("unrecognized recovery directory entry"));
                    }
                    chunk_entries += 1;
                }
                Ok((chunk_entries, false, chunk_maximum))
            })?;
        increment_optional(counters.map(|value| &value.inventory_quanta));
        add_optional(
            counters.map(|value| &value.inventory_entries),
            chunk_entries as u64,
        );
        entries = entries
            .checked_add(chunk_entries)
            .ok_or_else(|| format::limit("recovery directory entry overflow"))?;
        if entries
            .checked_add(2)
            .is_none_or(|needed| needed > config.max_directory_entries)
        {
            return Err(format::limit(
                "recovery directory lacks two publication entries",
            ));
        }
        maximum_id = chunk_maximum;
        if finished {
            break;
        }
    }
    let next_id = maximum_id
        .checked_add(1)
        .ok_or_else(|| format::limit("recovery pack id exhausted"))?;
    Ok(Inventory { next_id })
}

pub(crate) fn verified_open(
    path: &Path,
    writable: bool,
    io: RecoveryPackIo<'_>,
) -> Result<VerifiedRegularFile> {
    let verified = metadata(io, || {
        let before = fs::symlink_metadata(path).map_err(format::io_error)?;
        if !before.file_type().is_file() {
            return Err(format::corrupt("recovery pack is not a regular file"));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(path)
            .map_err(format::io_error)?;
        let after = file.metadata().map_err(format::io_error)?;
        if !after.file_type().is_file() {
            return Err(format::corrupt("opened recovery pack is not regular"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
                return Err(format::corrupt(
                    "recovery pack identity changed while opening",
                ));
            }
        }
        Ok(VerifiedRegularFile {
            file,
            bytes: after.len(),
        })
    })?;
    increment_optional(io.namespace_counters.map(|value| &value.verified_opens));
    Ok(verified)
}

/// Publication must still name the original inode. This does not authenticate
/// content and must follow the original-source proof under the caller's root
/// exclusion lease. It never opens a second File or follows a final symlink.
pub(crate) fn require_original_file(
    path: &Path,
    file: &File,
    expected_bytes: u64,
    io: RecoveryPackIo<'_>,
) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| format::corrupt("recovery pack publication namespace lacks a parent"))?;
    ensure_directory(parent, io)?;
    metadata(io, || {
        let named = fs::symlink_metadata(path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                format::corrupt(
                    "recovery pack publication namespace no longer selects its original inode",
                )
            } else {
                format::io_error(error)
            }
        })?;
        let original = file.metadata().map_err(format::io_error)?;
        if !named.file_type().is_file()
            || !original.file_type().is_file()
            || named.len() != expected_bytes
            || original.len() != expected_bytes
        {
            return Err(format::corrupt(
                "recovery pack publication namespace differs from its original inode",
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (named.dev(), named.ino()) != (original.dev(), original.ino()) {
                return Err(format::corrupt(
                    "recovery pack publication namespace differs from its original inode",
                ));
            }
        }
        #[cfg(not(unix))]
        return Err(format::corrupt(
            "recovery pack publication namespace identity is unavailable",
        ));
        #[cfg(unix)]
        Ok(())
    })?;
    io.check_deadline()
}

pub(crate) fn reconcile(
    directory: &Path,
    active: Option<&str>,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    hooks: &ReclaimHooks,
) -> Result<ReclaimReport> {
    reconcile_inner(directory, active, config, io, false, hooks)
}

pub(crate) fn reconcile_encrypted(
    directory: &Path,
    active: Option<&str>,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    hooks: &ReclaimHooks,
) -> Result<ReclaimReport> {
    reconcile_inner(directory, active, config, io, true, hooks)
}

fn reconcile_inner(
    directory: &Path,
    active: Option<&str>,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    encrypted: bool,
    hooks: &ReclaimHooks,
) -> Result<ReclaimReport> {
    let counters = io.namespace_counters;
    increment_optional(counters.map(|value| &value.reconcile_validation_passes));
    let maximum_id = validate_reconcile_directory(directory, active, config, io, encrypted)?;
    increment_optional(counters.map(|value| &value.reconcile_mutation_passes));
    let mut iterator = open_directory(directory, io)?;
    let mut report = ReclaimReport::default();
    let mut observed = 0_usize;
    loop {
        let permit = io
            .acquire(IoRequest::metadata(io.context.class, io.context.workload))
            .map_err(|error| record_admission(error, counters))?;
        let mut chunk = 0_usize;
        let mut finished = false;
        let mut operation_failed = false;
        let result = (|| -> Result<()> {
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(format::io_error)? else {
                    finished = true;
                    break;
                };
                validate_regular_name(&entry)?;
                let name = entry_name(&entry)?;
                let pack_id = classify_reconcile_name(&name, encrypted)?;
                chunk += 1;
                if active == Some(name.as_str()) || encrypted && pack_id == Some(maximum_id) {
                    continue;
                }
                let removed: Result<u64> = (|| {
                    hooks.hit(ReclaimFaultPoint::BeforeDelete)?;
                    let metadata = entry.metadata().map_err(format::io_error)?;
                    fs::remove_file(entry.path()).map_err(format::io_error)?;
                    hooks.hit(ReclaimFaultPoint::Deleted)?;
                    Ok(metadata.len())
                })();
                match removed {
                    Ok(bytes) => {
                        report.deleted_files = report.deleted_files.saturating_add(1);
                        report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
                    }
                    Err(_) => {
                        operation_failed = true;
                        report.pending_files = report.pending_files.saturating_add(1);
                        report.last_error_code = Some("RECOVERY_PACK_RECLAIM_IO".into());
                    }
                }
            }
            Ok(())
        })();
        let outcome = if result.is_ok() && !operation_failed {
            IoOutcome::Success
        } else {
            IoOutcome::Failed
        };
        permit.finish(0, outcome)?;
        io.check_deadline()
            .map_err(|error| record_admission(error, counters))?;
        result?;
        increment_optional(counters.map(|value| &value.reconcile_quanta));
        add_optional(counters.map(|value| &value.reconcile_entries), chunk as u64);
        observed = observed
            .checked_add(chunk)
            .ok_or_else(|| format::limit("recovery directory entry overflow"))?;
        if observed > config.max_directory_entries {
            return Err(format::limit("recovery directory entry budget exceeded"));
        }
        if finished {
            return Ok(report);
        }
    }
}

fn validate_reconcile_directory(
    directory: &Path,
    active: Option<&str>,
    config: &RecoveryPackConfig,
    io: RecoveryPackIo<'_>,
    encrypted: bool,
) -> Result<u64> {
    let counters = io.namespace_counters;
    let mut iterator = open_directory(directory, io)?;
    let mut entries = 0_usize;
    let mut found_active = active.is_none();
    let mut maximum_id = 0_u64;
    loop {
        let (chunk, finished, active_seen, chunk_maximum) = metadata(io, || {
            let mut chunk = 0_usize;
            let mut active_seen = false;
            let mut chunk_maximum = maximum_id;
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(format::io_error)? else {
                    return Ok((chunk, true, active_seen, chunk_maximum));
                };
                validate_regular_name(&entry)?;
                let name = entry_name(&entry)?;
                if let Some(id) = classify_reconcile_name(&name, encrypted)? {
                    chunk_maximum = chunk_maximum.max(id);
                }
                active_seen |= active == Some(name.as_str());
                chunk += 1;
            }
            Ok((chunk, false, active_seen, chunk_maximum))
        })?;
        increment_optional(counters.map(|value| &value.reconcile_quanta));
        add_optional(counters.map(|value| &value.reconcile_entries), chunk as u64);
        entries = entries
            .checked_add(chunk)
            .ok_or_else(|| format::limit("recovery directory entry overflow"))?;
        if entries > config.max_directory_entries {
            return Err(format::limit("recovery directory entry budget exceeded"));
        }
        found_active |= active_seen;
        maximum_id = chunk_maximum;
        if finished {
            break;
        }
    }
    if !found_active {
        return Err(format::corrupt(
            "active recovery pack is missing from its directory",
        ));
    }
    Ok(maximum_id)
}

fn classify_reconcile_name(name: &str, encrypted: bool) -> Result<Option<u64>> {
    let id = if encrypted {
        files::parse_encrypted_pack_name(name)
    } else {
        files::parse_pack_name(name)
    };
    if id.is_none() && !files::is_temporary(name) {
        return Err(format::corrupt("unrecognized recovery directory entry"));
    }
    Ok(id)
}

fn open_directory(directory: &Path, io: RecoveryPackIo<'_>) -> Result<ReadDir> {
    metadata(io, || fs::read_dir(directory).map_err(format::io_error))
}

fn validate_regular_name(entry: &fs::DirEntry) -> Result<()> {
    if !entry.file_type().map_err(format::io_error)?.is_file() {
        return Err(format::corrupt(
            "recovery directory entries must be regular files",
        ));
    }
    if entry.file_name().as_encoded_bytes().len() > MAX_DIRECTORY_ENTRY_NAME_BYTES {
        return Err(format::limit(
            "recovery directory entry name exceeds the supported limit",
        ));
    }
    Ok(())
}

fn entry_name(entry: &fs::DirEntry) -> Result<String> {
    entry
        .file_name()
        .into_string()
        .map_err(|_| format::corrupt("non-UTF-8 recovery filename"))
}

fn metadata<T>(io: RecoveryPackIo<'_>, operation: impl FnOnce() -> Result<T>) -> Result<T> {
    io.metadata_result(operation)
        .map_err(|error| record_admission(error, io.namespace_counters))
}

fn record_admission(
    error: StableError,
    counters: Option<&RecoveryPackNamespaceCounters>,
) -> StableError {
    if error.code.starts_with("IO_") {
        increment_optional(counters.map(|value| &value.admission_failures));
    }
    error
}

fn increment_optional(counter: Option<&AtomicU64>) {
    if let Some(counter) = counter {
        add(counter, 1);
    }
}

fn add_optional(counter: Option<&AtomicU64>, value: u64) {
    if let Some(counter) = counter {
        add(counter, value);
    }
}

fn add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

pub(crate) fn create_directory(path: &Path, io: RecoveryPackIo<'_>) -> Result<()> {
    metadata(io, || fs::create_dir(path).map_err(format::io_error))
}

pub(crate) fn sync_directory(path: &Path, io: RecoveryPackIo<'_>) -> Result<()> {
    ensure_directory(path, io)?;
    metadata(io, || {
        File::open(path)
            .and_then(|directory| directory.sync_all())
            .map_err(format::io_error)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};

    #[test]
    fn inventory_is_streaming_gap_safe_quantized_and_retryable() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        for id in 1..=65 {
            fs::write(root.path().join(files::pack_name(id * 2)), []).unwrap();
        }
        fs::write(root.path().join(files::temporary_name(999)), []).unwrap();
        let config = RecoveryPackConfig {
            max_directory_entries: 100,
            ..Default::default()
        };
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            default_wait_millis: 1,
            ..Default::default()
        })
        .unwrap();
        let counters = RecoveryPackNamespaceCounters::default();
        let io = RecoveryPackIo::unbounded(&governor, IoContext::maintenance(), Some(&counters));
        let found = inventory(root.path(), &config, io).unwrap();
        assert_eq!(found.next_id, 131);
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.inventory_scan_passes, 1);
        assert_eq!(snapshot.inventory_entries, 66);
        assert_eq!(snapshot.inventory_quanta, 2);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);

        let blocker = governor
            .acquire_default(IoRequest::metadata(
                IoContext::maintenance().class,
                IoContext::maintenance().workload,
            ))
            .unwrap();
        let error = inventory(root.path(), &config, io).unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(counters.snapshot().admission_failures, 1);
        drop(blocker);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    }

    #[test]
    fn reconcile_validation_never_deletes_before_unknown_entry_rejection() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let managed = root.path().join(files::pack_name(1));
        let unknown = root.path().join("unknown");
        fs::write(&managed, b"managed").unwrap();
        fs::write(&unknown, b"unknown").unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let counters = RecoveryPackNamespaceCounters::default();
        let error = reconcile(
            root.path(),
            None,
            &RecoveryPackConfig::default(),
            RecoveryPackIo::unbounded(&governor, IoContext::maintenance(), Some(&counters)),
            &ReclaimHooks::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_CORRUPT");
        assert_eq!(fs::read(managed).unwrap(), b"managed");
        assert_eq!(fs::read(unknown).unwrap(), b"unknown");
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.reconcile_validation_passes, 1);
        assert_eq!(snapshot.reconcile_mutation_passes, 0);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    }
}
