use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, current_io_context};
use cognivium_storage_columnar::SegmentReader;
use cognivium_storage_delta::ImmutableRun;

use crate::config::LocalStorageConfig;
use crate::manifest::Manifest;
use crate::{LocalStorage, StorageReclaimReport, limit, metadata_io, usize_to_u64};

const MANIFEST_NAME: &str = "MANIFEST.json";
const QUARANTINE_NAME: &str = "quarantine";

#[derive(Debug)]
pub(crate) enum ReaderLease {
    Base(Weak<SegmentReader>),
    Run(Weak<ImmutableRun>),
}

impl ReaderLease {
    pub(crate) fn is_live(&self) -> bool {
        match self {
            Self::Base(reader) => reader.strong_count() > 0,
            Self::Run(reader) => reader.strong_count() > 0,
        }
    }
}

#[derive(Debug)]
pub(crate) struct RetiredFile {
    name: String,
    retired_generation: u64,
    lease: ReaderLease,
}

#[derive(Debug)]
struct ReclaimOutcome {
    report: StorageReclaimReport,
    pending: Vec<RetiredFile>,
    error: Option<StableError>,
}

#[derive(Debug)]
struct PurgeOutcome {
    report: StorageReclaimReport,
    error: Option<StableError>,
}

#[derive(Debug, Default)]
pub(crate) struct OutputInventoryCounters {
    scans: AtomicU64,
    admissions: AtomicU64,
    reused_admissions: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OutputInventoryMetrics {
    pub(crate) scans: u64,
    pub(crate) admissions: u64,
    pub(crate) reused_admissions: u64,
}

impl OutputInventoryCounters {
    pub(crate) fn snapshot(&self) -> OutputInventoryMetrics {
        OutputInventoryMetrics {
            scans: self.scans.load(Ordering::Relaxed),
            admissions: self.admissions.load(Ordering::Relaxed),
            reused_admissions: self.reused_admissions.load(Ordering::Relaxed),
        }
    }

    fn record_scan(&self) {
        saturating_increment(&self.scans);
    }

    fn record_admission(&self, reused: bool) {
        saturating_increment(&self.admissions);
        if reused {
            saturating_increment(&self.reused_admissions);
        }
    }
}

#[derive(Debug)]
pub(crate) struct OutputInventory {
    managed_bytes: u64,
    managed_entries: usize,
    next_generation: u64,
    admission_attempts: usize,
    counters: Arc<OutputInventoryCounters>,
    directory: PathBuf,
    governor: DeviceIoGovernor,
    capacity_counters: Arc<crate::output_capacity::OutputCapacityCounters>,
    manifest_capacity: crate::output_capacity::ManifestCapacityGuard,
}

pub(crate) type OutputAdmission = crate::output_capacity::FileCapacityAdmission;

impl OutputInventory {
    pub(crate) fn open(
        directory: &Path,
        start_generation: u64,
        config: &LocalStorageConfig,
        governor: &DeviceIoGovernor,
        memory: &metadata_io::MetadataMemoryPool,
        counters: Arc<OutputInventoryCounters>,
        capacity_counters: Arc<crate::output_capacity::OutputCapacityCounters>,
    ) -> Result<Self> {
        counters.record_scan();
        let mut maximum_generation = start_generation;
        let (managed_bytes, managed_entries) = managed_directory_usage_with_root(
            directory,
            config,
            governor,
            current_io_context(),
            memory,
            |name| {
                if let Some(generation) = occupied_generation(name) {
                    maximum_generation = maximum_generation.max(generation);
                }
                Ok(())
            },
        )?;
        let next_generation = maximum_generation
            .checked_add(1)
            .ok_or_else(|| limit("manifest generation exhausted"))?;
        let manifest_capacity = crate::output_capacity::reserve_manifest(
            directory,
            usize_to_u64(config.max_manifest_bytes)?,
            config.storage_capacity_emergency_reserve_bytes,
            governor,
            &capacity_counters,
        )?;
        Ok(Self {
            managed_bytes,
            managed_entries,
            next_generation,
            admission_attempts: 0,
            counters,
            directory: directory.to_path_buf(),
            governor: governor.clone(),
            capacity_counters,
            manifest_capacity,
        })
    }

    pub(crate) fn next_generation(&self) -> u64 {
        self.next_generation
    }

    pub(crate) fn admit_file(
        &mut self,
        maximum_bytes: u64,
        config: &LocalStorageConfig,
    ) -> Result<OutputAdmission> {
        self.record_admission_attempt();
        self.ensure_capacity(maximum_bytes, 2, config)?;
        crate::output_capacity::reserve_file(
            &self.directory,
            maximum_bytes,
            config.storage_capacity_emergency_reserve_bytes,
            &self.governor,
            &self.capacity_counters,
        )
    }

    pub(crate) fn record_staged_file(
        &mut self,
        admission: &mut OutputAdmission,
        actual_bytes: u64,
        config: &LocalStorageConfig,
    ) -> Result<()> {
        admission.record(actual_bytes)?;
        let next_bytes = self
            .managed_bytes
            .checked_add(actual_bytes)
            .ok_or_else(|| limit("storage output byte count overflow"))?;
        let next_entries = self
            .managed_entries
            .checked_add(1)
            .ok_or_else(|| limit("storage output entry count overflow"))?;
        if next_bytes > config.max_storage_directory_bytes
            || next_entries > config.max_directory_entries
        {
            return Err(backpressure());
        }
        self.managed_bytes = next_bytes;
        self.managed_entries = next_entries;
        Ok(())
    }

    pub(crate) fn admit_manifest(
        &mut self,
        actual_bytes: usize,
        config: &LocalStorageConfig,
    ) -> Result<()> {
        self.record_admission_attempt();
        self.ensure_capacity(0, 0, config)?;
        self.manifest_capacity.covers(actual_bytes)
    }

    fn ensure_capacity(
        &self,
        output_bytes: u64,
        output_entries: usize,
        config: &LocalStorageConfig,
    ) -> Result<()> {
        let manifest_reserve = usize_to_u64(config.max_manifest_bytes)?;
        let peak_bytes = output_bytes
            .checked_add(manifest_reserve)
            .and_then(|bytes| self.managed_bytes.checked_add(bytes))
            .ok_or_else(|| limit("storage output admission byte count overflow"))?;
        let peak_entries = self
            .managed_entries
            .checked_add(output_entries)
            .and_then(|entries| entries.checked_add(1))
            .ok_or_else(|| limit("storage output admission entry count overflow"))?;
        if peak_bytes > config.max_storage_directory_bytes
            || peak_entries > config.max_directory_entries
        {
            return Err(backpressure());
        }
        Ok(())
    }

    fn record_admission_attempt(&mut self) {
        self.counters.record_admission(self.admission_attempts > 0);
        self.admission_attempts = self.admission_attempts.saturating_add(1);
    }
}

pub(crate) fn retired_between(
    old_manifest: &Manifest,
    old_bases: &[Arc<SegmentReader>],
    old_runs: &[Arc<ImmutableRun>],
    next_manifest: &Manifest,
) -> Result<Vec<RetiredFile>> {
    if old_manifest.runs.len() != old_runs.len() || old_manifest.bases.len() != old_bases.len() {
        return Err(corrupt(
            "retirement view does not match the active manifest",
        ));
    }
    let active = active_names(next_manifest);
    let mut retired = Vec::new();
    for (binding, reader) in old_manifest.bases.iter().zip(old_bases) {
        if !active.contains(binding.file.name.as_str()) {
            retired.push(RetiredFile {
                name: binding.file.name.clone(),
                retired_generation: next_manifest.generation,
                lease: ReaderLease::Base(Arc::downgrade(reader)),
            });
        }
    }
    for (binding, reader) in old_manifest.runs.iter().zip(old_runs) {
        if !active.contains(binding.file.name.as_str()) {
            retired.push(RetiredFile {
                name: binding.file.name.clone(),
                retired_generation: next_manifest.generation,
                lease: ReaderLease::Run(Arc::downgrade(reader)),
            });
        }
    }
    Ok(retired)
}

pub(crate) fn reconcile_startup(
    directory: &Path,
    manifest: &Manifest,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<StorageReclaimReport> {
    let context = current_io_context();
    let quarantine = require_quarantine(directory, governor, context)?;
    let active = active_names(manifest);
    let mut report = StorageReclaimReport::default();
    let mut entries = read_entries_bounded(
        directory,
        config.max_directory_entries,
        governor,
        context,
        memory,
    )?;
    let remaining_entries = config
        .max_directory_entries
        .checked_sub(entries.len())
        .ok_or_else(|| limit("storage directory entry limit exceeded"))?;
    validate_entries_streaming(&quarantine, remaining_entries, governor, context, memory)?;
    entries.sort_by_name();
    for entry in entries {
        let name = entry
            .name
            .into_string()
            .map_err(|_| corrupt("storage directory contains a non-UTF-8 name"))?;
        let path = directory.join(&name);
        let file_type = entry.file_type;
        if name == MANIFEST_NAME || name == QUARANTINE_NAME || active.contains(name.as_str()) {
            continue;
        }
        if !file_type.is_file() {
            return Err(corrupt(
                "storage directory contains an unexpected non-regular entry",
            ));
        }
        if !is_managed_name(&name) && !is_temporary_name(&name) {
            return Err(corrupt("storage directory contains an unmanaged file"));
        }
        let bytes = metadata_io::symlink_metadata(&path, governor, context)?.len();
        move_to_quarantine(directory, &quarantine, &path, &name, 0, governor, context)?;
        report.quarantined_files = checked_add_usize(report.quarantined_files, 1)?;
        report.quarantined_bytes = checked_add_u64(report.quarantined_bytes, bytes)?;
        report.orphan_reconciled = checked_add_usize(report.orphan_reconciled, 1)?;
    }
    let purge = purge_quarantine(&quarantine, config, governor, context, memory);
    report.purged_files = purge.report.purged_files;
    report.purged_bytes = purge.report.purged_bytes;
    if let Some(error) = purge.error {
        return Err(error);
    }
    Ok(report)
}

/// Verifies an immutable storage namespace without creating quarantine,
/// syncing files or reconciling inactive outputs.
pub(crate) fn validate_startup_read_only(
    directory: &Path,
    manifest: &Manifest,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<()> {
    let context = current_io_context();
    match metadata_io::optional_symlink_metadata(directory, governor, context)? {
        None if manifest == &Manifest::empty() => return Ok(()),
        None => return Err(corrupt("read-only storage base directory is missing")),
        Some(metadata) if metadata.file_type().is_dir() => {}
        Some(_) => return Err(corrupt("read-only storage base is not a directory")),
    }
    let mut active = active_names(manifest);
    let entries = read_entries_bounded(
        directory,
        config.max_directory_entries,
        governor,
        context,
        memory,
    )?;
    let remaining = config
        .max_directory_entries
        .checked_sub(entries.len())
        .ok_or_else(|| limit("storage directory entry limit exceeded"))?;
    let mut quarantine_present = false;
    for entry in entries {
        let name = entry
            .name
            .to_str()
            .ok_or_else(|| corrupt("storage directory contains a non-UTF-8 name"))?;
        if name == MANIFEST_NAME {
            if !entry.file_type.is_file() {
                return Err(corrupt("read-only storage Manifest is not a regular file"));
            }
        } else if name == QUARANTINE_NAME {
            if !entry.file_type.is_dir() {
                return Err(corrupt("read-only storage quarantine is not a directory"));
            }
            quarantine_present = true;
        } else if active.remove(name) {
            if !entry.file_type.is_file() {
                return Err(corrupt(
                    "read-only storage active member is not a regular file",
                ));
            }
        } else {
            return Err(corrupt(
                "read-only storage contains an inactive or unknown member",
            ));
        }
    }
    if !active.is_empty() {
        return Err(corrupt("read-only storage active member is missing"));
    }
    if quarantine_present
        && read_entries_bounded(
            &directory.join(QUARANTINE_NAME),
            remaining,
            governor,
            context,
            memory,
        )?
        .len()
            != 0
    {
        return Err(corrupt("read-only storage quarantine is not empty"));
    }
    Ok(())
}

pub(crate) fn active_bytes(
    directory: &Path,
    manifest: &Manifest,
    governor: &DeviceIoGovernor,
) -> Result<u64> {
    let context = current_io_context();
    let mut bytes = metadata_len_if_file(&directory.join(MANIFEST_NAME), governor, context)?;
    for base in &manifest.bases {
        bytes = checked_add_u64(
            bytes,
            metadata_len(&directory.join(&base.file.name), governor, context)?,
        )?;
    }
    for run in &manifest.runs {
        bytes = checked_add_u64(
            bytes,
            metadata_len(&directory.join(&run.file.name), governor, context)?,
        )?;
    }
    Ok(bytes)
}

pub(crate) fn managed_directory_bytes(
    directory: &Path,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<u64> {
    Ok(managed_directory_usage(directory, config, governor, current_io_context(), memory)?.0)
}

fn managed_directory_usage(
    directory: &Path,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<(u64, usize)> {
    managed_directory_usage_with_root(directory, config, governor, context, memory, |_| Ok(()))
}

fn managed_directory_usage_with_root(
    directory: &Path,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
    mut root_visitor: impl FnMut(&str) -> Result<()>,
) -> Result<(u64, usize)> {
    let mut count = 0usize;
    let mut bytes = 0u64;
    metadata_io::try_fold_directory_bounded(
        directory,
        config.max_directory_entries,
        governor,
        context,
        memory,
        |entry| {
            let name = entry
                .name
                .into_string()
                .map_err(|_| corrupt("storage directory contains a non-UTF-8 name"))?;
            count = checked_add_usize(count, 1)?;
            if name == QUARANTINE_NAME {
                if !entry.file_type.is_dir() {
                    return Err(corrupt("storage quarantine is not a directory"));
                }
                return Ok(());
            }
            if !entry.file_type.is_file() {
                return Err(corrupt(
                    "storage directory contains an unexpected non-regular entry",
                ));
            }
            if name != MANIFEST_NAME && !is_managed_name(&name) && !is_temporary_name(&name) {
                return Err(corrupt("storage directory contains an unmanaged file"));
            }
            let path = directory.join(&name);
            bytes = checked_add_u64(bytes, metadata_len(&path, governor, context)?)?;
            root_visitor(&name)?;
            Ok(())
        },
    )?;
    let quarantine = directory.join(QUARANTINE_NAME);
    if metadata_io::optional_symlink_metadata(&quarantine, governor, context)?.is_some() {
        metadata_io::try_fold_directory_bounded(
            &quarantine,
            config.max_directory_entries.saturating_sub(count),
            governor,
            context,
            memory,
            |entry| {
                count = checked_add_usize(count, 1)?;
                if count > config.max_directory_entries || !entry.file_type.is_file() {
                    return Err(if count > config.max_directory_entries {
                        limit("storage directory entry limit exceeded")
                    } else {
                        corrupt("storage quarantine contains a non-regular entry")
                    });
                }
                let path = quarantine.join(&entry.name);
                bytes = checked_add_u64(bytes, metadata_len(&path, governor, context)?)?;
                Ok(())
            },
        )?;
    }
    Ok((bytes, count))
}

fn occupied_generation(name: &str) -> Option<u64> {
    let managed_name = name
        .strip_prefix('.')
        .and_then(|value| value.split_once(".tmp-"))
        .map_or(name, |(target, _)| target);
    crate::publisher::occupied_generation(managed_name)
}

#[cfg(test)]
pub(crate) fn ensure_output_space(
    directory: &Path,
    output_bytes: u64,
    output_files: usize,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<()> {
    let (managed_bytes, managed_entries) =
        managed_directory_usage(directory, config, governor, current_io_context(), memory)?;
    let manifest_reserve = usize_to_u64(config.max_manifest_bytes)?;
    let peak_bytes = output_bytes
        .checked_add(manifest_reserve)
        .ok_or_else(|| limit("storage output admission byte count overflow"))?;
    let peak_entries = managed_entries
        .checked_add(output_files)
        .and_then(|entries| entries.checked_add(1))
        .ok_or_else(|| limit("storage output admission entry count overflow"))?;
    if managed_bytes
        .checked_add(peak_bytes)
        .is_none_or(|total| total > config.max_storage_directory_bytes)
        || peak_entries > config.max_directory_entries
    {
        return Err(StableError {
            code: "STORAGE_BACKPRESSURE".into(),
            message: "storage directory byte or entry admission limit reached".into(),
            retryable: true,
        });
    }
    Ok(())
}

pub(crate) fn maximum_output_bytes(
    output_files: usize,
    config: &LocalStorageConfig,
) -> Result<u64> {
    maximum_output_bytes_for(output_files, config.columnar.max_segment_bytes)
}

pub(crate) fn maximum_base_output_bytes(
    output_files: usize,
    config: &LocalStorageConfig,
) -> Result<u64> {
    maximum_output_bytes_for(output_files, config.max_base_segment_bytes)
}

fn maximum_output_bytes_for(output_files: usize, maximum_file_bytes: usize) -> Result<u64> {
    let maximum_file = usize_to_u64(maximum_file_bytes)?
        .checked_add(1_024)
        .ok_or_else(|| limit("storage output file limit overflow"))?;
    maximum_file
        .checked_mul(usize_to_u64(output_files)?)
        .ok_or_else(|| limit("storage output estimate overflow"))
}

impl LocalStorage {
    pub(crate) fn output_inventory(&self, start_generation: u64) -> Result<OutputInventory> {
        self.require_plaintext_maintenance()?;
        OutputInventory::open(
            &self.directory,
            start_generation,
            &self.config,
            &self.device_io,
            &self.metadata_memory,
            self.output_inventory_counters.clone(),
            self.output_capacity_counters.clone(),
        )
    }

    pub(crate) fn reclaim_locked(&self) -> Result<StorageReclaimReport> {
        self.require_plaintext_maintenance()?;
        self.ensure_write_healthy()?;
        let retired = {
            let mut state = self
                .state
                .write()
                .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
            std::mem::take(&mut state.retired)
        };
        let outcome = reclaim_records(
            &self.directory,
            retired,
            &self.config,
            &self.device_io,
            current_io_context(),
            &self.metadata_memory,
        );
        let mut state = self
            .state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "storage write lock poisoned"))?;
        state.retired.extend(outcome.pending);
        state.lease_skips_total = checked_add_u64(
            state.lease_skips_total,
            usize_to_u64(outcome.report.leased_skipped)?,
        )?;
        state.quarantined_files_total = checked_add_u64(
            state.quarantined_files_total,
            usize_to_u64(outcome.report.quarantined_files)?,
        )?;
        state.quarantined_bytes_total = checked_add_u64(
            state.quarantined_bytes_total,
            outcome.report.quarantined_bytes,
        )?;
        state.purged_files_total = checked_add_u64(
            state.purged_files_total,
            usize_to_u64(outcome.report.purged_files)?,
        )?;
        state.purged_bytes_total =
            checked_add_u64(state.purged_bytes_total, outcome.report.purged_bytes)?;
        let mut report = outcome.report;
        report.retired_pending = state.retired.len();
        if let Some(error) = outcome.error {
            state.last_error_code = Some(error.code.clone());
            return Err(error);
        }
        Ok(report)
    }

    pub(crate) fn best_effort_reclaim_locked(&self) {
        if !self.is_write_healthy() {
            return;
        }
        if let Err(error) = self.reclaim_locked() {
            let _ = self.record_maintenance_error(&error);
        }
    }
}

fn reclaim_records(
    directory: &Path,
    retired: Vec<RetiredFile>,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
) -> ReclaimOutcome {
    let mut report = StorageReclaimReport::default();
    let mut pending = Vec::new();
    let quarantine = match require_quarantine(directory, governor, context) {
        Ok(path) => path,
        Err(error) => {
            return ReclaimOutcome {
                report,
                pending: retired,
                error: Some(error),
            };
        }
    };
    let mut iterator = retired.into_iter();
    while let Some(record) = iterator.next() {
        if record.lease.is_live() {
            report.leased_skipped = match checked_add_usize(report.leased_skipped, 1) {
                Ok(value) => value,
                Err(error) => {
                    pending.push(record);
                    pending.extend(iterator);
                    return ReclaimOutcome {
                        report,
                        pending,
                        error: Some(error),
                    };
                }
            };
            pending.push(record);
            continue;
        }
        let source = directory.join(&record.name);
        match metadata_io::optional_symlink_metadata(&source, governor, context) {
            Ok(Some(_)) => {}
            Ok(None) => continue,
            Err(error) => {
                pending.push(record);
                pending.extend(iterator);
                return ReclaimOutcome {
                    report,
                    pending,
                    error: Some(error),
                };
            }
        }
        let bytes = match move_to_quarantine(
            directory,
            &quarantine,
            &source,
            &record.name,
            record.retired_generation,
            governor,
            context,
        ) {
            Ok(bytes) => bytes,
            Err(error) => {
                pending.push(record);
                pending.extend(iterator);
                return ReclaimOutcome {
                    report,
                    pending,
                    error: Some(error),
                };
            }
        };
        report.quarantined_files = match checked_add_usize(report.quarantined_files, 1) {
            Ok(value) => value,
            Err(error) => {
                return ReclaimOutcome {
                    report,
                    pending,
                    error: Some(error),
                };
            }
        };
        report.quarantined_bytes = match checked_add_u64(report.quarantined_bytes, bytes) {
            Ok(value) => value,
            Err(error) => {
                return ReclaimOutcome {
                    report,
                    pending,
                    error: Some(error),
                };
            }
        };
    }
    let purge = purge_quarantine(&quarantine, config, governor, context, memory);
    report.purged_files = purge.report.purged_files;
    report.purged_bytes = purge.report.purged_bytes;
    ReclaimOutcome {
        report,
        pending,
        error: purge.error,
    }
}

fn purge_quarantine(
    quarantine: &Path,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
) -> PurgeOutcome {
    let mut report = StorageReclaimReport::default();
    let mut entries = match read_entries_bounded(
        quarantine,
        config.max_directory_entries,
        governor,
        context,
        memory,
    ) {
        Ok(entries) => entries,
        Err(error) => {
            return PurgeOutcome {
                report,
                error: Some(error),
            };
        }
    };
    entries.sort_by_name();
    let grace = Duration::from_secs(config.quarantine_grace_seconds);
    let now = SystemTime::now();
    let purge_result = (|| {
        for entry in entries {
            if !entry.file_type.is_file() {
                return Err(corrupt("storage quarantine contains a non-regular entry"));
            }
            if report.purged_files >= config.max_purge_files {
                break;
            }
            let path = quarantine.join(&entry.name);
            let metadata = metadata_io::symlink_metadata(&path, governor, context)?;
            let age = metadata
                .modified()
                .ok()
                .and_then(|modified| now.duration_since(modified).ok());
            if age.is_none_or(|elapsed| elapsed < grace) {
                continue;
            }
            let next_bytes = report
                .purged_bytes
                .checked_add(metadata.len())
                .ok_or_else(|| limit("quarantine purge byte count overflow"))?;
            if next_bytes > config.max_purge_bytes {
                continue;
            }
            let next_files = checked_add_usize(report.purged_files, 1)?;
            metadata_io::remove_file(&path, governor, context)?;
            report.purged_files = next_files;
            report.purged_bytes = next_bytes;
        }
        Ok(())
    })();
    let sync_result = if report.purged_files > 0 {
        metadata_io::sync_directory(quarantine, governor, context)
    } else {
        Ok(())
    };
    let error = sync_result.err().or_else(|| purge_result.err());
    PurgeOutcome { report, error }
}

fn move_to_quarantine(
    directory: &Path,
    quarantine: &Path,
    source: &Path,
    original_name: &str,
    retired_generation: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<u64> {
    let metadata = metadata_io::symlink_metadata(source, governor, context)?;
    if !metadata.file_type().is_file() {
        return Err(corrupt("retired storage entry is not a regular file"));
    }
    let mut ordinal = 0u64;
    let target = loop {
        let name = format!("retired-{retired_generation:020}-{ordinal:020}-{original_name}");
        let candidate = quarantine.join(name);
        if metadata_io::optional_symlink_metadata(&candidate, governor, context)?.is_none() {
            break candidate;
        }
        ordinal = ordinal
            .checked_add(1)
            .ok_or_else(|| limit("quarantine name space exhausted"))?;
    };
    metadata_io::rename(source, &target, governor, context)?;
    let directory_sync = metadata_io::sync_directory(directory, governor, context);
    let quarantine_sync = metadata_io::sync_directory(quarantine, governor, context);
    directory_sync?;
    quarantine_sync?;
    Ok(metadata.len())
}

fn require_quarantine(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<PathBuf> {
    let path = directory.join(QUARANTINE_NAME);
    match metadata_io::optional_symlink_metadata(&path, governor, context)? {
        Some(metadata) if metadata.file_type().is_dir() => {}
        Some(_) => return Err(corrupt("storage quarantine is not a directory")),
        None => {
            metadata_io::create_dir(&path, governor, context)?;
            metadata_io::sync_directory(directory, governor, context)?;
        }
    }
    Ok(path)
}

fn read_entries_bounded(
    directory: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<metadata_io::MetadataEntries> {
    let raw =
        metadata_io::collect_directory_bounded(directory, maximum, governor, context, memory)?;
    if raw.iter().any(|entry| entry.name.to_str().is_none()) {
        return Err(corrupt("storage directory contains a non-UTF-8 name"));
    }
    Ok(raw)
}

fn validate_entries_streaming(
    directory: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &metadata_io::MetadataMemoryPool,
) -> Result<()> {
    metadata_io::try_fold_directory_bounded(
        directory,
        maximum,
        governor,
        context,
        memory,
        |entry| {
            if entry.name.to_str().is_none() {
                return Err(corrupt("storage directory contains a non-UTF-8 name"));
            }
            Ok(())
        },
    )
}

fn active_names(manifest: &Manifest) -> BTreeSet<&str> {
    let mut active = BTreeSet::new();
    active.extend(manifest.bases.iter().map(|base| base.file.name.as_str()));
    active.extend(manifest.runs.iter().map(|run| run.file.name.as_str()));
    active
}

fn is_managed_name(name: &str) -> bool {
    is_numbered(name, "BASE-", ".cvseg", 20)
        || is_segmented_base_name(name)
        || is_run_name(name)
        || name
            .strip_prefix("CHECKPOINT-")
            .and_then(|value| value.strip_suffix(".segment"))
            .is_some_and(|value| {
                !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit())
            })
}

fn is_segmented_base_name(name: &str) -> bool {
    let Some(body) = name
        .strip_prefix("BASE-")
        .and_then(|value| value.strip_suffix(".cvseg"))
    else {
        return false;
    };
    let Some((generation, ordinal)) = body.split_once('-') else {
        return false;
    };
    generation.len() == 20
        && ordinal.len() == 4
        && generation.bytes().all(|byte| byte.is_ascii_digit())
        && ordinal.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_run_name(name: &str) -> bool {
    let Some(body) = name
        .strip_prefix("RUN-")
        .and_then(|value| value.strip_suffix(".cvdelta"))
    else {
        return false;
    };
    let Some((generation, ordinal)) = body.split_once('-') else {
        return false;
    };
    generation.len() == 20
        && ordinal.len() == 4
        && generation.bytes().all(|byte| byte.is_ascii_digit())
        && ordinal.bytes().all(|byte| byte.is_ascii_digit())
}

fn is_numbered(name: &str, prefix: &str, suffix: &str, digits: usize) -> bool {
    name.strip_prefix(prefix)
        .and_then(|value| value.strip_suffix(suffix))
        .is_some_and(|value| {
            value.len() == digits && value.bytes().all(|byte| byte.is_ascii_digit())
        })
}

fn is_temporary_name(name: &str) -> bool {
    let Some((target, nonce)) = name
        .strip_prefix('.')
        .and_then(|value| value.split_once(".tmp-"))
    else {
        return false;
    };
    (target == MANIFEST_NAME || is_managed_name(target))
        && !nonce.is_empty()
        && nonce
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'-')
}

fn metadata_len(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<u64> {
    let metadata = metadata_io::symlink_metadata(path, governor, context)?;
    if !metadata.file_type().is_file() {
        return Err(corrupt(
            "storage byte accounting encountered a non-regular file",
        ));
    }
    Ok(metadata.len())
}

fn metadata_len_if_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<u64> {
    match metadata_io::optional_symlink_metadata(path, governor, context)? {
        Some(metadata) if metadata.file_type().is_file() => Ok(metadata.len()),
        Some(_) => Err(corrupt("storage manifest is not a regular file")),
        None => Ok(0),
    }
}

fn checked_add_usize(left: usize, right: usize) -> Result<usize> {
    left.checked_add(right)
        .ok_or_else(|| limit("storage count overflow"))
}

fn checked_add_u64(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("storage byte count overflow"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn backpressure() -> StableError {
    StableError {
        code: "STORAGE_BACKPRESSURE".into(),
        message: "storage directory byte or entry admission limit reached".into(),
        retryable: true,
    }
}

fn saturating_increment(counter: &AtomicU64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(1))
    });
}

#[cfg(test)]
mod inventory_bench;
#[cfg(test)]
mod inventory_tests;
