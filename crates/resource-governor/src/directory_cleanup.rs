//! Restartable flat-namespace cleanup; the caller owns the directory and writer lock.
use std::ffi::OsStr;
use std::fs::{self, File};
use std::path::{Component, Path};

use cognivium_common::{Result, SharedMemoryBudget, StableError};

use crate::directory_io::{
    DIRECTORY_BATCH_MEMORY_BYTES, DIRECTORY_HANDLE_MEMORY_BYTES, GovernedDirectory,
    MAX_DIRECTORY_NAME_BYTES, MAX_DIRECTORY_PATH_BYTES,
};
use crate::stream_io::metadata_operation;
use crate::{DeviceIoGovernor, IoContext};

pub const FLAT_CLEANUP_MEMORY_BYTES: usize =
    DIRECTORY_HANDLE_MEMORY_BYTES + DIRECTORY_BATCH_MEMORY_BYTES + 2 * MAX_DIRECTORY_PATH_BYTES;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CleanupEvent {
    BeforeMemberRemove,
    MemberRemoved,
    MembersSynced,
    BeforeMarkerRemove,
    MarkerRemoved,
    EmptyDirectorySynced,
    DirectoryRemoved,
    ParentSynced,
}

#[derive(Debug, Clone, Copy)]
pub struct FlatCleanupPolicy<'a> {
    pub maximum_entries: usize,
    pub marker_last: Option<&'a OsStr>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FlatCleanupReport {
    pub removed_members: usize,
    pub removed_directory: bool,
}

/// The owner validates domain names/identity and excludes concurrent writers.
/// Only regular files are removed. No recursive fallback is permitted.
pub fn remove_flat_directory(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    memory: &SharedMemoryBudget,
    policy: FlatCleanupPolicy<'_>,
    mut event: impl FnMut(CleanupEvent) -> Result<()>,
) -> Result<FlatCleanupReport> {
    let parent = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    if parent.is_none()
        || !matches!(
            directory.components().next_back(),
            Some(Component::Normal(_))
        )
        || directory.as_os_str().as_encoded_bytes().len() > MAX_DIRECTORY_PATH_BYTES
        || directory.as_os_str().as_encoded_bytes().contains(&0)
        || policy.maximum_entries == 0
        || policy.maximum_entries > 1_000_000
        || policy.marker_last.is_some_and(|name| {
            name.as_encoded_bytes().len() > MAX_DIRECTORY_NAME_BYTES
                || name.as_encoded_bytes().contains(&0)
                || Path::new(name).components().count() != 1
                || !matches!(
                    Path::new(name).components().next(),
                    Some(Component::Normal(_))
                )
        })
    {
        return Err(invalid("flat cleanup path or policy is invalid"));
    }
    let parent = parent.expect("checked parent");
    let memory = memory
        .reserve(FLAT_CLEANUP_MEMORY_BYTES)?
        .into_prepaid_budget();
    let metadata = metadata_operation(governor, context, || {
        match fs::symlink_metadata(directory) {
            Ok(value) => Ok(Some(value)),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(value) => Err(value),
        }
    })?;
    let Some(metadata) = metadata else {
        // A previous attempt may have removed the child but failed parent sync.
        sync_directory(parent, governor, context)?;
        event(CleanupEvent::ParentSynced)?;
        return Ok(FlatCleanupReport::default());
    };
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(invalid("flat cleanup target is not a real directory"));
    }
    // Validate the complete shape before mutation, including late invalid entries.
    let mut marker_exists = false;
    let mut count = 0usize;
    let mut entries = GovernedDirectory::open(directory, governor, context, &memory)?;
    while let Some(batch) = entries.next_batch()? {
        for entry in batch.entries() {
            count += 1; // Validated hard cap prevents overflow.
            if count > policy.maximum_entries || !entry.file_type().is_file() {
                return Err(invalid("flat cleanup has excessive or non-regular members"));
            }
            marker_exists |= policy.marker_last == Some(entry.name());
        }
    }
    drop(entries);
    let mut report = FlatCleanupReport::default();
    let mut entries = GovernedDirectory::open(directory, governor, context, &memory)?;
    while let Some(batch) = entries.next_batch()? {
        for entry in batch.entries() {
            if policy.marker_last == Some(entry.name()) {
                continue;
            }
            event(CleanupEvent::BeforeMemberRemove)?;
            metadata_operation(governor, context, || {
                fs::remove_file(directory.join(entry.name()))
            })?;
            report.removed_members += 1;
            event(CleanupEvent::MemberRemoved)?;
        }
    }
    drop(entries);
    sync_directory(directory, governor, context)?;
    event(CleanupEvent::MembersSynced)?;
    if marker_exists {
        event(CleanupEvent::BeforeMarkerRemove)?;
        metadata_operation(governor, context, || {
            fs::remove_file(directory.join(policy.marker_last.expect("observed marker")))
        })?;
        report.removed_members += 1;
        event(CleanupEvent::MarkerRemoved)?;
        sync_directory(directory, governor, context)?;
    }
    event(CleanupEvent::EmptyDirectorySynced)?;
    metadata_operation(governor, context, || fs::remove_dir(directory))?;
    report.removed_directory = true;
    event(CleanupEvent::DirectoryRemoved)?;
    sync_directory(parent, governor, context)?;
    event(CleanupEvent::ParentSynced)?;
    Ok(report)
}

fn sync_directory(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    metadata_operation(governor, context, || File::open(path))
        .and_then(|directory| metadata_operation(governor, context, || directory.sync_all()))
}

fn invalid(message: &'static str) -> StableError {
    StableError::new("DIRECTORY_CLEANUP_INVALID", message)
}

#[cfg(test)]
mod tests;
