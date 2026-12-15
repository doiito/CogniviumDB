//! Physical byte accounting for an authenticated encrypted Storage view.

use std::path::Path;

use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, current_io_context};

use super::{corrupt, limit, reclaim};
use crate::BackupFiles;
use crate::config::LocalStorageConfig;
use crate::metadata_io::{self, MetadataMemoryPool};

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PhysicalUsage {
    pub active_bytes: u64,
    pub managed_bytes: u64,
}

pub(crate) fn directory_usage(
    directory: &Path,
    config: &LocalStorageConfig,
    governor: &DeviceIoGovernor,
    memory: &MetadataMemoryPool,
    active: &BackupFiles,
) -> Result<PhysicalUsage> {
    if active.files.len() != active.integrity.len()
        || active
            .files
            .iter()
            .any(|path| path.parent() != Some(directory) || !active.integrity.contains_key(path))
    {
        return Err(corrupt());
    }
    let context = current_io_context();
    let mut usage = PhysicalUsage {
        active_bytes: 0,
        managed_bytes: 0,
    };
    let mut seen_active = 0usize;
    metadata_io::try_fold_directory_bounded(
        directory,
        config.max_directory_entries,
        governor,
        context,
        memory,
        |entry| {
            let name = entry.name.to_str().ok_or_else(corrupt)?;
            if !entry.file_type.is_file() || !reclaim::recognized_name(name, &[]) {
                return Err(corrupt());
            }
            let path = directory.join(name);
            let metadata = metadata_io::symlink_metadata(&path, governor, context)?;
            if !metadata.file_type().is_file() {
                return Err(corrupt());
            }
            let bytes = metadata.len();
            usage.managed_bytes = usage.managed_bytes.checked_add(bytes).ok_or_else(limit)?;
            if let Some(proof) = active.integrity.get(&path) {
                if bytes != proof.bytes {
                    return Err(corrupt());
                }
                usage.active_bytes = usage.active_bytes.checked_add(bytes).ok_or_else(limit)?;
                seen_active = seen_active.checked_add(1).ok_or_else(limit)?;
            }
            Ok(())
        },
    )?;
    if seen_active != active.files.len() {
        return Err(corrupt());
    }
    Ok(usage)
}
