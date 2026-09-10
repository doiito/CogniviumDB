use crate::{
    RecoveryPackConfig,
    format::{corrupt, io_error, limit},
};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::metadata_operation};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
};

pub struct Inventory {
    pub next_id: u64,
}

pub fn prepare(
    directory: &Path,
    config: &RecoveryPackConfig,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(Inventory, bool)> {
    let created = if directory.try_exists().map_err(io_error)? {
        false
    } else {
        let parent = directory
            .parent()
            .ok_or_else(|| corrupt("recovery directory has no parent"))?;
        ensure_directory(parent)?;
        metadata_operation(governor, context, || fs::create_dir(directory))
            .map_err(crate::format::governed_io_error)?;
        sync_directory(parent, governor, context)?;
        true
    };
    ensure_directory(directory)?;
    let mut entries = 0usize;
    let mut ids = BTreeSet::new();
    for entry in fs::read_dir(directory).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        entries = entries
            .checked_add(1)
            .ok_or_else(|| limit("directory entry overflow"))?;
        if entries
            .checked_add(2)
            .is_none_or(|needed| needed > config.max_directory_entries)
        {
            return Err(limit("recovery directory lacks two publication entries"));
        }
        if !entry.file_type().map_err(io_error)?.is_file() {
            return Err(corrupt("recovery directory entries must be regular files"));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| corrupt("non-UTF-8 recovery filename"))?;
        if let Some(id) = parse_pack_name(&name) {
            ids.insert(id);
        } else if !is_temporary(&name) {
            return Err(corrupt("unrecognized recovery directory entry"));
        }
    }
    let next_id = ids
        .last()
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| limit("recovery pack id exhausted"))?;
    Ok((Inventory { next_id }, created))
}

pub fn pack_name(id: u64) -> String {
    format!("PACK-{id:020}.cvpack")
}
pub fn parse_pack_name(name: &str) -> Option<u64> {
    let value = name.strip_prefix("PACK-")?.strip_suffix(".cvpack")?;
    let id = value.parse().ok()?;
    (id > 0 && name == pack_name(id)).then_some(id)
}
pub fn temporary_name(id: u64) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |v| v.as_nanos());
    format!(".PACK-{id:020}.tmp-{}-{nanos}", std::process::id())
}
pub(crate) fn is_temporary(name: &str) -> bool {
    name.strip_prefix(".PACK-")
        .and_then(|v| v.split_once(".tmp-"))
        .is_some_and(|(id, tail)| {
            id.len() == 20
                && id.bytes().all(|b| b.is_ascii_digit())
                && !tail.is_empty()
                && tail.bytes().all(|b| b.is_ascii_digit() || b == b'-')
        })
}
pub fn descriptor_path(directory: &Path, name: &str) -> Result<PathBuf> {
    parse_pack_name(name).ok_or_else(|| corrupt("noncanonical recovery pack name"))?;
    Ok(directory.join(name))
}
pub fn open_regular(path: &Path, writable: bool) -> Result<File> {
    let before = fs::symlink_metadata(path).map_err(io_error)?;
    if !before.file_type().is_file() {
        return Err(corrupt("recovery pack is not a regular file"));
    }
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .open(path)
        .map_err(io_error)?;
    let after = file.metadata().map_err(io_error)?;
    if !after.file_type().is_file() {
        return Err(corrupt("opened recovery pack is not regular"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
            return Err(corrupt("recovery pack identity changed while opening"));
        }
    }
    Ok(file)
}
pub fn ensure_directory(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)
        .map_err(io_error)?
        .file_type()
        .is_dir()
    {
        return Err(corrupt("recovery path is not a real directory"));
    }
    Ok(())
}
pub fn sync_directory(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    ensure_directory(path)?;
    metadata_operation(governor, context, || File::open(path)?.sync_all())
        .map_err(crate::format::governed_io_error)
}
