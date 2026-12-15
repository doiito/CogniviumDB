use std::{
    fs::{self, File, OpenOptions, ReadDir},
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoOutcome, IoRequest};
use serde::Serialize;

use crate::{
    WalConfig, WalManifest, WalReclaimReport,
    deadline_io::WalIo,
    faults::{FaultPoint, Hooks},
    files, model,
};

#[cfg(test)]
mod bench;

const DIRECTORY_ENTRY_QUANTUM: usize = 64;
const MAX_DIRECTORY_ENTRY_NAME_BYTES: usize = 255;

#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq, Eq)]
pub struct WalNamespaceSnapshot {
    pub inventory_scan_passes: u64,
    pub inventory_entries: u64,
    pub inventory_quanta: u64,
    pub verified_opens: u64,
    pub reconcile_validation_passes: u64,
    pub reconcile_mutation_passes: u64,
    pub reconcile_entries: u64,
    pub reconcile_quanta: u64,
    pub deleted_temporaries: u64,
    pub admission_failures: u64,
}

#[derive(Debug, Default)]
pub(crate) struct WalNamespaceCounters {
    inventory_scan_passes: AtomicU64,
    inventory_entries: AtomicU64,
    inventory_quanta: AtomicU64,
    verified_opens: AtomicU64,
    reconcile_validation_passes: AtomicU64,
    reconcile_mutation_passes: AtomicU64,
    reconcile_entries: AtomicU64,
    reconcile_quanta: AtomicU64,
    deleted_temporaries: AtomicU64,
    admission_failures: AtomicU64,
}

impl WalNamespaceCounters {
    pub(crate) fn snapshot(&self) -> WalNamespaceSnapshot {
        WalNamespaceSnapshot {
            inventory_scan_passes: load(&self.inventory_scan_passes),
            inventory_entries: load(&self.inventory_entries),
            inventory_quanta: load(&self.inventory_quanta),
            verified_opens: load(&self.verified_opens),
            reconcile_validation_passes: load(&self.reconcile_validation_passes),
            reconcile_mutation_passes: load(&self.reconcile_mutation_passes),
            reconcile_entries: load(&self.reconcile_entries),
            reconcile_quanta: load(&self.reconcile_quanta),
            deleted_temporaries: load(&self.deleted_temporaries),
            admission_failures: load(&self.admission_failures),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InventoryMode {
    Bootstrap,
    Strict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Inventory {
    pub(crate) entries: usize,
    pub(crate) segment_count: usize,
    pub(crate) maximum_segment_id: u64,
    pub(crate) initialization_only: bool,
}

impl Inventory {
    pub(crate) fn next_segment(self, active: u64) -> Result<u64> {
        self.maximum_segment_id
            .max(active)
            .checked_add(1)
            .ok_or_else(|| model::limit("WAL segment identifier exhausted"))
    }

    pub(crate) fn admit_outputs(self, count: usize, config: &WalConfig) -> Result<()> {
        if self
            .entries
            .checked_add(count)
            .is_none_or(|entries| entries > config.max_directory_entries)
        {
            return Err(model::limit(
                "WAL directory has no capacity for publication outputs",
            ));
        }
        Ok(())
    }
}

pub(crate) struct VerifiedRegularFile {
    pub(crate) file: File,
    pub(crate) bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryKind {
    Segment(u64),
    Manifest,
    Temporary,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EncryptedEntryKind {
    Segment(u64),
    Witness(u64),
    Manifest,
    Temporary,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EncryptedReclaimReport {
    pub deleted_segments: u64,
    pub deleted_witnesses: u64,
    pub deleted_temporaries: u64,
    pub deleted_bytes: u64,
    pub pending_files: u64,
    pub directory_sync_pending: bool,
}

pub(crate) fn inventory(
    directory: &Path,
    config: &WalConfig,
    mode: InventoryMode,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<Inventory> {
    scan_inventory(directory, config, mode, governor, context, counters, false)
}

/// Count a newer-format WAL directory without interpreting its owner-specific
/// filenames. Each quantum is charged to the same metadata governor as v1-v3.
pub(crate) fn count_regular_entries(
    directory: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<usize> {
    count_regular_entries_io(
        directory,
        maximum,
        WalIo::unbounded(governor, context),
        counters,
    )
}

pub(crate) fn count_regular_entries_io(
    directory: &Path,
    maximum: usize,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<usize> {
    ensure_directory_io(directory, io, counters)?;
    let mut iterator = open_directory_io(directory, io, counters)?;
    let mut entries = 0_usize;
    loop {
        let (chunk, finished) = metadata_io(io, counters, || {
            let mut chunk = 0;
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                    return Ok((chunk, true));
                };
                validate_regular_name(&entry)?;
                chunk += 1;
            }
            Ok((chunk, false))
        })?;
        entries = entries
            .checked_add(chunk)
            .ok_or_else(|| model::limit("WAL directory entry overflow"))?;
        if entries > maximum {
            return Err(model::limit("WAL directory entry budget exceeded"));
        }
        if finished {
            return Ok(entries);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EncryptedInventory {
    pub entries: usize,
    pub maximum_segment_id: u64,
}

/// V4 creation must step beyond every visible segment, including unpublished
/// orphan files. Reserved plaintext/malformed WAL names reject mixed roots.
pub(crate) fn encrypted_inventory(
    directory: &Path,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<EncryptedInventory> {
    encrypted_inventory_io(
        directory,
        maximum,
        WalIo::unbounded(governor, context),
        counters,
    )
}

pub(crate) fn encrypted_inventory_io(
    directory: &Path,
    maximum: usize,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<EncryptedInventory> {
    increment(&counters.inventory_scan_passes);
    ensure_directory_io(directory, io, counters)?;
    let mut iterator = open_directory_io(directory, io, counters)?;
    let mut found = EncryptedInventory {
        entries: 0,
        maximum_segment_id: 0,
    };
    loop {
        let (chunk, finished, maximum_id) = metadata_io(io, counters, || {
            let mut chunk = 0;
            let mut maximum_id = found.maximum_segment_id;
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                    return Ok((chunk, true, maximum_id));
                };
                validate_regular_name(&entry)?;
                let name = entry_name(&entry)?;
                if let Some(id) = files::parse_encrypted_segment(&name)? {
                    maximum_id = maximum_id.max(id);
                }
                if let Some(id) = files::parse_encrypted_witness(&name)? {
                    maximum_id = maximum_id.max(id);
                }
                chunk += 1;
            }
            Ok((chunk, false, maximum_id))
        })?;
        increment(&counters.inventory_quanta);
        add(&counters.inventory_entries, chunk as u64);
        found.entries = found
            .entries
            .checked_add(chunk)
            .ok_or_else(|| model::limit("encrypted WAL directory entry overflow"))?;
        if found.entries > maximum {
            return Err(model::limit(
                "encrypted WAL directory entry budget exceeded",
            ));
        }
        found.maximum_segment_id = maximum_id;
        if finished {
            return Ok(found);
        }
    }
}

/// The caller must hold the exclusive root lock and authenticate the supplied
/// manifest and every referenced segment before entering this namespace pass.
/// Keep the largest visible numeric ID as a durable high-water marker: failed
/// creation IDs must never become available for a later writer after cleanup.
pub(crate) struct EncryptedReconcileSelection<'a, P> {
    pub(crate) manifest: &'a crate::encrypted_manifest::EncryptedManifest,
    pub(crate) is_pinned: P,
}

pub(crate) fn encrypted_reconcile(
    directory: &Path,
    selected: EncryptedReconcileSelection<'_, impl Fn(u64) -> bool>,
    config: &WalConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
    hooks: &Hooks,
) -> Result<EncryptedReclaimReport> {
    let EncryptedReconcileSelection {
        manifest,
        is_pinned,
    } = selected;
    let inventory = encrypted_inventory(
        directory,
        config.max_directory_entries,
        governor,
        context,
        counters,
    )?;
    increment(&counters.reconcile_validation_passes);
    encrypted_reconcile_pass(
        directory,
        manifest,
        &is_pinned,
        config,
        inventory.maximum_segment_id,
        governor,
        context,
        counters,
        false,
        &mut EncryptedReclaimReport::default(),
        hooks,
    )?;
    increment(&counters.reconcile_mutation_passes);
    let mut report = EncryptedReclaimReport::default();
    let mutation = encrypted_reconcile_pass(
        directory,
        manifest,
        &is_pinned,
        config,
        inventory.maximum_segment_id,
        governor,
        context,
        counters,
        true,
        &mut report,
        hooks,
    );
    if report.deleted_segments > 0 || report.deleted_witnesses > 0 || report.deleted_temporaries > 0
    {
        if sync_directory(directory, governor, context, counters).is_err() {
            report.directory_sync_pending = true;
        } else if mutation.is_ok() {
            hooks.hit(FaultPoint::V4ReclaimDirectorySynced)?;
        }
    }
    mutation?;
    Ok(report)
}

/// Reclaim only the exact, publication-bound segment identities supplied by
/// the encrypted WAL owner. Unlike startup reconciliation, this path never
/// treats an unreferenced numeric ID or a temporary as deletion authority.
/// The validation pass must complete before the first mutation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn encrypted_reclaim_exact_io(
    directory: &Path,
    retired_count: usize,
    last_retired_id: Option<u64>,
    is_retired: impl Fn(u64) -> bool,
    is_pinned: impl Fn(u64) -> bool,
    successor_id: u64,
    config: &WalConfig,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
    hooks: &Hooks,
) -> Result<EncryptedReclaimReport> {
    if successor_id == 0
        || (retired_count == 0) != last_retired_id.is_none()
        || last_retired_id.is_some_and(|last| last == 0 || last >= successor_id)
    {
        return Err(model::corrupt(
            "encrypted WAL exact reclaim identity order is invalid",
        ));
    }

    increment(&counters.reconcile_validation_passes);
    let maximum_id = encrypted_exact_reclaim_pass(
        directory,
        &is_retired,
        &is_pinned,
        config,
        io,
        counters,
        false,
        &mut EncryptedReclaimReport::default(),
        hooks,
    )?;
    if maximum_id < successor_id {
        return Err(model::corrupt(
            "encrypted WAL exact reclaim high-water identity is absent",
        ));
    }

    increment(&counters.reconcile_mutation_passes);
    let mut report = EncryptedReclaimReport::default();
    let mutation = encrypted_exact_reclaim_pass(
        directory,
        &is_retired,
        &is_pinned,
        config,
        io,
        counters,
        true,
        &mut report,
        hooks,
    );
    // A previous attempt may have removed every exact file but failed the
    // directory sync. A non-empty capability must therefore reissue the
    // durability barrier even when this mutation pass finds nothing left.
    if retired_count > 0 {
        if hooks
            .hit(FaultPoint::V4ExactReclaimBeforeDirectorySync)
            .is_err()
            || sync_directory_io(directory, io, counters).is_err()
        {
            report.directory_sync_pending = true;
        } else if mutation.is_ok() {
            hooks.hit(FaultPoint::V4ReclaimDirectorySynced)?;
        }
    }
    mutation?;
    Ok(report)
}

#[allow(clippy::too_many_arguments)]
fn encrypted_exact_reclaim_pass(
    directory: &Path,
    is_retired: &impl Fn(u64) -> bool,
    is_pinned: &impl Fn(u64) -> bool,
    config: &WalConfig,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
    mutate: bool,
    report: &mut EncryptedReclaimReport,
    hooks: &Hooks,
) -> Result<u64> {
    let mut iterator = open_directory_io(directory, io, counters)?;
    let mut observed = 0_usize;
    let mut maximum_id = 0_u64;
    loop {
        let (chunk, finished, chunk_maximum) = metadata_io(io, counters, || {
            let mut chunk = 0_usize;
            let mut chunk_maximum = maximum_id;
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                    return Ok((chunk, true, chunk_maximum));
                };
                validate_regular_name(&entry)?;
                let kind = classify_encrypted(&entry_name(&entry)?)?;
                chunk += 1;
                let id = match kind {
                    EncryptedEntryKind::Segment(id) | EncryptedEntryKind::Witness(id) => {
                        chunk_maximum = chunk_maximum.max(id);
                        id
                    }
                    EncryptedEntryKind::Manifest | EncryptedEntryKind::Temporary => continue,
                };
                if !mutate || !is_retired(id) {
                    continue;
                }
                if is_pinned(id) {
                    report.pending_files = report.pending_files.saturating_add(1);
                    continue;
                }
                hooks.hit(FaultPoint::V4ReclaimBeforeDelete)?;
                match entry
                    .metadata()
                    .and_then(|metadata| fs::remove_file(entry.path()).map(|_| metadata.len()))
                {
                    Ok(bytes) => {
                        report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
                        match kind {
                            EncryptedEntryKind::Segment(_) => {
                                report.deleted_segments = report.deleted_segments.saturating_add(1);
                            }
                            EncryptedEntryKind::Witness(_) => {
                                report.deleted_witnesses =
                                    report.deleted_witnesses.saturating_add(1);
                            }
                            EncryptedEntryKind::Manifest | EncryptedEntryKind::Temporary => {
                                unreachable!()
                            }
                        }
                        hooks.hit(FaultPoint::V4ReclaimDeleted)?;
                    }
                    Err(_) => {
                        report.pending_files = report.pending_files.saturating_add(1);
                    }
                }
            }
            Ok((chunk, false, chunk_maximum))
        })?;
        increment(&counters.reconcile_quanta);
        add(&counters.reconcile_entries, chunk as u64);
        observed = observed
            .checked_add(chunk)
            .ok_or_else(|| model::limit("encrypted WAL directory entry overflow"))?;
        if observed > config.max_directory_entries {
            return Err(model::limit(
                "encrypted WAL directory entry budget exceeded",
            ));
        }
        maximum_id = chunk_maximum;
        if finished {
            return Ok(maximum_id);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn encrypted_reconcile_pass(
    directory: &Path,
    manifest: &crate::encrypted_manifest::EncryptedManifest,
    is_pinned: &impl Fn(u64) -> bool,
    config: &WalConfig,
    maximum_id: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
    mutate: bool,
    report: &mut EncryptedReclaimReport,
    hooks: &Hooks,
) -> Result<()> {
    let mut iterator = open_directory(directory, governor, context, counters)?;
    let mut observed = 0_usize;
    loop {
        let (chunk, finished) = metadata(governor, context, counters, || {
            let mut chunk = 0_usize;
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                    return Ok((chunk, true));
                };
                validate_regular_name(&entry)?;
                let kind = classify_encrypted(&entry_name(&entry)?)?;
                chunk += 1;
                if !mutate {
                    continue;
                }
                let delete = match kind {
                    EncryptedEntryKind::Segment(id) | EncryptedEntryKind::Witness(id) => {
                        id != maximum_id && !is_referenced_encrypted_segment(manifest, id)
                    }
                    EncryptedEntryKind::Temporary => true,
                    EncryptedEntryKind::Manifest => false,
                };
                if !delete {
                    continue;
                }
                if let EncryptedEntryKind::Segment(id) | EncryptedEntryKind::Witness(id) = kind
                    && is_pinned(id)
                {
                    report.pending_files = report.pending_files.saturating_add(1);
                    continue;
                }
                hooks.hit(FaultPoint::V4ReclaimBeforeDelete)?;
                match entry
                    .metadata()
                    .and_then(|metadata| fs::remove_file(entry.path()).map(|_| metadata.len()))
                {
                    Ok(bytes) => {
                        report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
                        match kind {
                            EncryptedEntryKind::Segment(_) => report.deleted_segments += 1,
                            EncryptedEntryKind::Witness(_) => report.deleted_witnesses += 1,
                            EncryptedEntryKind::Temporary => {
                                report.deleted_temporaries += 1;
                                increment(&counters.deleted_temporaries);
                            }
                            EncryptedEntryKind::Manifest => unreachable!(),
                        }
                        hooks.hit(FaultPoint::V4ReclaimDeleted)?;
                    }
                    Err(_) => report.pending_files = report.pending_files.saturating_add(1),
                }
            }
            Ok((chunk, false))
        })?;
        increment(&counters.reconcile_quanta);
        add(&counters.reconcile_entries, chunk as u64);
        observed = observed
            .checked_add(chunk)
            .ok_or_else(|| model::limit("encrypted WAL directory entry overflow"))?;
        if observed > config.max_directory_entries {
            return Err(model::limit(
                "encrypted WAL directory entry budget exceeded",
            ));
        }
        if finished {
            return Ok(());
        }
    }
}

fn is_referenced_encrypted_segment(
    manifest: &crate::encrypted_manifest::EncryptedManifest,
    id: u64,
) -> bool {
    id == manifest.current.id
        || manifest
            .sealed
            .binary_search_by_key(&id, |segment| segment.identity.id)
            .is_ok()
}

fn classify_encrypted(name: &str) -> Result<EncryptedEntryKind> {
    if let Some(id) = files::parse_encrypted_segment(name)? {
        return Ok(EncryptedEntryKind::Segment(id));
    }
    if let Some(id) = files::parse_encrypted_witness(name)? {
        return Ok(EncryptedEntryKind::Witness(id));
    }
    if matches!(name, "MANIFEST.head" | "MANIFEST-0.enc" | "MANIFEST-1.enc") {
        return Ok(EncryptedEntryKind::Manifest);
    }
    let temporary = [
        ".MANIFEST-0.tmp-",
        ".MANIFEST-1.tmp-",
        ".MANIFEST.head.tmp-",
    ]
    .iter()
    .any(|prefix| {
        name.strip_prefix(prefix).is_some_and(|suffix| {
            suffix.len() == 32
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
    });
    if temporary {
        return Ok(EncryptedEntryKind::Temporary);
    }
    Err(model::corrupt("unrecognized encrypted WAL directory entry"))
}

fn scan_inventory(
    directory: &Path,
    config: &WalConfig,
    mode: InventoryMode,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
    reconcile_validation: bool,
) -> Result<Inventory> {
    if !reconcile_validation {
        increment(&counters.inventory_scan_passes);
    }
    ensure_directory(directory, governor, context, counters)?;
    let mut iterator = open_directory(directory, governor, context, counters)?;
    let mut inventory = Inventory {
        entries: 0,
        segment_count: 0,
        maximum_segment_id: 0,
        initialization_only: true,
    };
    loop {
        let (chunk_entries, finished, maximum_id, segment_count, initialization_only) = metadata(
            governor,
            context,
            counters,
            || -> Result<(usize, bool, u64, usize, bool)> {
                let mut chunk_entries = 0_usize;
                let mut maximum_id = inventory.maximum_segment_id;
                let mut segment_count = inventory.segment_count;
                let mut initialization_only = inventory.initialization_only;
                while chunk_entries < DIRECTORY_ENTRY_QUANTUM {
                    let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                        return Ok((
                            chunk_entries,
                            true,
                            maximum_id,
                            segment_count,
                            initialization_only,
                        ));
                    };
                    validate_regular_name(&entry)?;
                    let name = entry_name(&entry)?;
                    match classify(&name)? {
                        EntryKind::Segment(id) => {
                            segment_count = segment_count
                                .checked_add(1)
                                .ok_or_else(|| model::limit("WAL segment count overflow"))?;
                            maximum_id = maximum_id.max(id);
                            if id != 1 || entry.metadata().map_err(model::io_error)?.len() != 0 {
                                initialization_only = false;
                            }
                        }
                        EntryKind::Manifest | EntryKind::Temporary => {}
                        EntryKind::Unknown if mode == InventoryMode::Bootstrap => {
                            initialization_only = false;
                        }
                        EntryKind::Unknown => {
                            return Err(model::corrupt("unrecognized WAL directory entry"));
                        }
                    }
                    chunk_entries += 1;
                }
                Ok((
                    chunk_entries,
                    false,
                    maximum_id,
                    segment_count,
                    initialization_only,
                ))
            },
        )?;
        if reconcile_validation {
            increment(&counters.reconcile_quanta);
            add(&counters.reconcile_entries, chunk_entries as u64);
        } else {
            increment(&counters.inventory_quanta);
            add(&counters.inventory_entries, chunk_entries as u64);
        }
        inventory.entries = inventory
            .entries
            .checked_add(chunk_entries)
            .ok_or_else(|| model::limit("WAL directory entry overflow"))?;
        if inventory.entries > config.max_directory_entries {
            return Err(model::limit("WAL directory entry budget exceeded"));
        }
        inventory.maximum_segment_id = maximum_id;
        inventory.segment_count = segment_count;
        inventory.initialization_only = initialization_only;
        if finished {
            return Ok(inventory);
        }
    }
}

pub(crate) fn path_exists(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<bool> {
    path_exists_io(path, WalIo::unbounded(governor, context), counters)
}

pub(crate) fn path_exists_io(
    path: &Path,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<bool> {
    metadata_io(io, counters, || path.try_exists().map_err(model::io_error))
}

pub(crate) fn ensure_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    ensure_directory_io(path, WalIo::unbounded(governor, context), counters)
}

pub(crate) fn ensure_directory_io(
    path: &Path,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    metadata_io(io, counters, || {
        let found = fs::symlink_metadata(path).map_err(model::io_error)?;
        if found.file_type().is_dir() {
            Ok(())
        } else {
            Err(model::corrupt("WAL directory is not a real directory"))
        }
    })
}

pub(crate) fn create_directories(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    metadata(governor, context, counters, || {
        fs::create_dir_all(path).map_err(model::io_error)
    })
}

pub(crate) fn create_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    metadata(governor, context, counters, || {
        fs::create_dir(path).map_err(model::io_error)
    })
}

pub(crate) fn create_new_file(
    path: &Path,
    read: bool,
    write: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<File> {
    create_new_file_io(
        path,
        read,
        write,
        WalIo::unbounded(governor, context),
        counters,
    )
}

pub(crate) fn create_new_file_io(
    path: &Path,
    read: bool,
    write: bool,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<File> {
    metadata_io(io, counters, || {
        OpenOptions::new()
            .create_new(true)
            .read(read)
            .write(write)
            .open(path)
            .map_err(model::io_error)
    })
}

pub(crate) fn verified_open(
    path: &Path,
    writable: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<VerifiedRegularFile> {
    verified_open_io(
        path,
        writable,
        WalIo::unbounded(governor, context),
        counters,
    )
}

pub(crate) fn verified_open_io(
    path: &Path,
    writable: bool,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<VerifiedRegularFile> {
    let verified = metadata_io(io, counters, || {
        let before = fs::symlink_metadata(path).map_err(model::io_error)?;
        if !before.file_type().is_file() {
            return Err(model::corrupt("WAL path is not a regular file"));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(writable)
            .open(path)
            .map_err(model::io_error)?;
        let after = file.metadata().map_err(model::io_error)?;
        if !after.file_type().is_file() {
            return Err(model::corrupt("opened WAL is not a regular file"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
                return Err(model::corrupt("WAL identity changed while opening"));
            }
        }
        Ok(VerifiedRegularFile {
            file,
            bytes: after.len(),
        })
    })?;
    increment(&counters.verified_opens);
    Ok(verified)
}

pub(crate) fn replace(
    source: &Path,
    destination: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    replace_io(
        source,
        destination,
        WalIo::unbounded(governor, context),
        counters,
    )
}

pub(crate) fn replace_io(
    source: &Path,
    destination: &Path,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    metadata_io(io, counters, || {
        fs::rename(source, destination).map_err(model::io_error)
    })
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    sync_directory_io(path, WalIo::unbounded(governor, context), counters)
}

pub(crate) fn sync_directory_io(
    path: &Path,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<()> {
    ensure_directory_io(path, io, counters)?;
    metadata_io(io, counters, || {
        File::open(path)
            .and_then(|directory| directory.sync_all())
            .map_err(model::io_error)
    })
}

pub(crate) fn reconcile(
    directory: &Path,
    manifest: &WalManifest,
    config: &WalConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<WalReclaimReport> {
    increment(&counters.reconcile_validation_passes);
    scan_inventory(
        directory,
        config,
        InventoryMode::Strict,
        governor,
        context,
        counters,
        true,
    )?;
    increment(&counters.reconcile_mutation_passes);
    let mut iterator = open_directory(directory, governor, context, counters)?;
    let mut observed = 0_usize;
    let mut report = WalReclaimReport::default();
    loop {
        let permit = governor
            .acquire_default(IoRequest::metadata(context.class, context.workload))
            .map_err(|error| record_admission(error, counters))?;
        let mut chunk = 0_usize;
        let mut finished = false;
        let mut operation_failed = false;
        let result = (|| -> Result<()> {
            while chunk < DIRECTORY_ENTRY_QUANTUM {
                let Some(entry) = iterator.next().transpose().map_err(model::io_error)? else {
                    finished = true;
                    break;
                };
                validate_regular_name(&entry)?;
                let name = entry_name(&entry)?;
                let kind = classify(&name)?;
                chunk += 1;
                let delete_temporary = kind == EntryKind::Temporary;
                let delete_segment = match kind {
                    EntryKind::Segment(id) => !is_active_segment(manifest, id),
                    EntryKind::Manifest | EntryKind::Temporary => false,
                    EntryKind::Unknown => {
                        return Err(model::corrupt("unrecognized WAL directory entry"));
                    }
                };
                if !delete_temporary && !delete_segment {
                    continue;
                }
                match entry
                    .metadata()
                    .and_then(|metadata| fs::remove_file(entry.path()).map(|_| metadata.len()))
                {
                    Ok(bytes) => {
                        report.deleted_bytes = report.deleted_bytes.saturating_add(bytes);
                        if delete_temporary {
                            report.deleted_temporaries =
                                report.deleted_temporaries.saturating_add(1);
                            increment(&counters.deleted_temporaries);
                        } else {
                            report.deleted_segments = report.deleted_segments.saturating_add(1);
                        }
                    }
                    Err(_) => {
                        operation_failed = true;
                        if delete_temporary {
                            report.pending_temporaries =
                                report.pending_temporaries.saturating_add(1);
                        } else {
                            report.pending_segments = report.pending_segments.saturating_add(1);
                        }
                        report.last_error_code = Some("WAL_RECLAIM_IO".into());
                    }
                }
            }
            Ok(())
        })();
        permit.finish(
            0,
            if result.is_ok() && !operation_failed {
                IoOutcome::Success
            } else {
                IoOutcome::Failed
            },
        )?;
        result?;
        increment(&counters.reconcile_quanta);
        add(&counters.reconcile_entries, chunk as u64);
        observed = observed
            .checked_add(chunk)
            .ok_or_else(|| model::limit("WAL directory entry overflow"))?;
        if observed > config.max_directory_entries {
            return Err(model::limit("WAL directory entry budget exceeded"));
        }
        if finished {
            return Ok(report);
        }
    }
}

fn is_active_segment(manifest: &WalManifest, id: u64) -> bool {
    id == manifest.current_segment_id
        || manifest
            .sealed
            .binary_search_by_key(&id, |segment| segment.id)
            .is_ok()
}

fn open_directory(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
) -> Result<ReadDir> {
    open_directory_io(directory, WalIo::unbounded(governor, context), counters)
}

fn open_directory_io(
    directory: &Path,
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
) -> Result<ReadDir> {
    metadata_io(io, counters, || {
        fs::read_dir(directory).map_err(model::io_error)
    })
}

fn validate_regular_name(entry: &fs::DirEntry) -> Result<()> {
    if !entry.file_type().map_err(model::io_error)?.is_file() {
        return Err(model::corrupt("WAL entries must be regular files"));
    }
    if entry.file_name().as_encoded_bytes().len() > MAX_DIRECTORY_ENTRY_NAME_BYTES {
        return Err(model::limit(
            "WAL directory entry name exceeds supported limit",
        ));
    }
    Ok(())
}

fn entry_name(entry: &fs::DirEntry) -> Result<String> {
    entry
        .file_name()
        .into_string()
        .map_err(|_| model::corrupt("non-UTF-8 WAL filename"))
}

fn classify(name: &str) -> Result<EntryKind> {
    if let Some(id) = files::parse_segment(name)? {
        Ok(EntryKind::Segment(id))
    } else if name == files::MANIFEST_NAME {
        Ok(EntryKind::Manifest)
    } else if files::is_manifest_temporary(name) {
        Ok(EntryKind::Temporary)
    } else {
        Ok(EntryKind::Unknown)
    }
}

fn metadata<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    counters: &WalNamespaceCounters,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    metadata_io(WalIo::unbounded(governor, context), counters, operation)
}

fn metadata_io<T>(
    io: WalIo<'_>,
    counters: &WalNamespaceCounters,
    operation: impl FnOnce() -> Result<T>,
) -> Result<T> {
    io.metadata_result(operation)
        .map_err(|error| record_admission(error, counters))
}

fn record_admission(error: StableError, counters: &WalNamespaceCounters) -> StableError {
    if matches!(
        error.code.as_str(),
        "IO_ADMISSION_TIMEOUT" | "IO_QUEUE_FULL" | "IO_REQUEST_LIMIT" | "IO_TICKET_EXHAUSTED"
    ) {
        increment(&counters.admission_failures);
    }
    error
}

fn increment(counter: &AtomicU64) {
    add(counter, 1);
}

fn add(counter: &AtomicU64, value: u64) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::IoGovernorConfig;

    fn governor(maximum_operations: usize, wait_millis: u64) -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: maximum_operations,
            default_wait_millis: wait_millis,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn inventory_is_constant_state_gap_safe_quantized_and_retryable() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        fs::write(root.path().join(files::MANIFEST_NAME), []).unwrap();
        for id in 1..=65_u64 {
            fs::write(files::segment_path(root.path(), id * 2), []).unwrap();
        }
        fs::write(root.path().join("MANIFEST.json.tmp"), []).unwrap();
        let config = WalConfig {
            max_directory_entries: 100,
            ..Default::default()
        };
        let governor = governor(1, 1);
        let counters = WalNamespaceCounters::default();
        let found = inventory(
            root.path(),
            &config,
            InventoryMode::Strict,
            &governor,
            IoContext::maintenance(),
            &counters,
        )
        .unwrap();
        assert_eq!(found.entries, 67);
        assert_eq!(found.segment_count, 65);
        assert_eq!(found.maximum_segment_id, 130);
        assert_eq!(found.next_segment(17).unwrap(), 131);
        assert!(!found.initialization_only);
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.inventory_scan_passes, 1);
        assert_eq!(snapshot.inventory_entries, 67);
        assert_eq!(snapshot.inventory_quanta, 2);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);

        let blocker = governor
            .acquire_default(IoRequest::metadata(
                IoContext::maintenance().class,
                IoContext::maintenance().workload,
            ))
            .unwrap();
        let error = inventory(
            root.path(),
            &config,
            InventoryMode::Strict,
            &governor,
            IoContext::maintenance(),
            &counters,
        )
        .unwrap_err();
        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(counters.snapshot().admission_failures, 1);
        drop(blocker);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    }

    #[test]
    fn reconcile_validates_every_entry_before_segment_or_temporary_deletion() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let active = files::segment_path(root.path(), 1);
        let orphan = files::segment_path(root.path(), 2);
        let temporary = root.path().join("MANIFEST.json.tmp");
        let unknown = root.path().join("unknown");
        fs::write(root.path().join(files::MANIFEST_NAME), b"manifest").unwrap();
        fs::write(&active, b"active").unwrap();
        fs::write(&orphan, b"orphan").unwrap();
        fs::write(&temporary, b"temporary").unwrap();
        fs::write(&unknown, b"unknown").unwrap();
        let governor = governor(1, 10);
        let counters = WalNamespaceCounters::default();
        let error = reconcile(
            root.path(),
            &WalManifest::empty(),
            &WalConfig::default(),
            &governor,
            IoContext::maintenance(),
            &counters,
        )
        .unwrap_err();
        assert_eq!(error.code, "WAL_CORRUPT");
        assert_eq!(fs::read(&active).unwrap(), b"active");
        assert_eq!(fs::read(&orphan).unwrap(), b"orphan");
        assert_eq!(fs::read(&temporary).unwrap(), b"temporary");
        assert_eq!(fs::read(&unknown).unwrap(), b"unknown");
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.reconcile_validation_passes, 1);
        assert_eq!(snapshot.reconcile_mutation_passes, 0);

        fs::remove_file(unknown).unwrap();
        let report = reconcile(
            root.path(),
            &WalManifest::empty(),
            &WalConfig::default(),
            &governor,
            IoContext::maintenance(),
            &counters,
        )
        .unwrap();
        assert_eq!(report.deleted_segments, 1);
        assert_eq!(report.deleted_temporaries, 1);
        assert_eq!(report.deleted_bytes, 15);
        assert_eq!(report.pending_segments, 0);
        assert_eq!(report.pending_temporaries, 0);
        assert!(active.exists());
        assert!(!orphan.exists());
        assert!(!temporary.exists());
        let snapshot = counters.snapshot();
        assert_eq!(snapshot.deleted_temporaries, 1);
        assert_eq!(snapshot.reconcile_mutation_passes, 1);
        assert!(snapshot.reconcile_entries >= 8);
        assert_eq!(governor.snapshot().unwrap().inflight_operations, 0);
    }
}
