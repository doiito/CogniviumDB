use crate::{
    WalConfig,
    model::{corrupt, io_error, limit},
};
use cognivium_common::Result;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, metadata_operation},
};
use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::Read,
    path::{Path, PathBuf},
};

pub(crate) const MANIFEST_NAME: &str = "MANIFEST.json";

#[derive(Debug)]
pub(crate) struct Inventory {
    pub entries: usize,
    pub(crate) segments: BTreeSet<u64>,
    pub initialization_only: bool,
}

impl Inventory {
    pub fn read(directory: &Path, config: &WalConfig) -> Result<Self> {
        ensure_directory(directory)?;
        let mut inventory = Self {
            entries: 0,
            segments: BTreeSet::new(),
            initialization_only: true,
        };
        for entry in fs::read_dir(directory).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            inventory.entries += 1;
            if inventory.entries > config.max_directory_entries {
                return Err(limit("WAL directory entry budget exceeded"));
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("non-UTF-8 WAL filename"))?;
            if !entry.file_type().map_err(io_error)?.is_file() {
                return Err(corrupt("WAL entries must be regular files"));
            }
            if let Some(id) = parse_segment(&name)? {
                inventory.segments.insert(id);
                if id != 1 || entry.metadata().map_err(io_error)?.len() != 0 {
                    inventory.initialization_only = false;
                }
            } else if name != MANIFEST_NAME && !is_manifest_temporary(&name) {
                inventory.initialization_only = false;
            }
        }
        Ok(inventory)
    }
    pub fn next_segment(&self, active: u64) -> Result<u64> {
        self.segments
            .last()
            .copied()
            .unwrap_or(0)
            .max(active)
            .checked_add(1)
            .ok_or_else(|| limit("WAL segment identifier exhausted"))
    }
    pub fn admit_outputs(&self, count: usize, config: &WalConfig) -> Result<()> {
        if self
            .entries
            .checked_add(count)
            .is_none_or(|entries| entries > config.max_directory_entries)
        {
            return Err(limit(
                "WAL directory has no capacity for publication outputs",
            ));
        }
        Ok(())
    }
}

fn parse_segment(name: &str) -> Result<Option<u64>> {
    if !name.starts_with("WAL-") {
        return Ok(None);
    }
    let id = name
        .strip_prefix("WAL-")
        .and_then(|value| value.strip_suffix(".log"))
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|id| *id > 0);
    match id {
        Some(id) if name == format!("WAL-{id:06}.log") => Ok(Some(id)),
        _ => Err(corrupt("invalid reserved WAL segment filename")),
    }
}

pub(crate) fn is_manifest_temporary(name: &str) -> bool {
    name == "MANIFEST.json.tmp"
        || name
            .strip_prefix(".MANIFEST.json.tmp-")
            .is_some_and(|tail| {
                !tail.is_empty()
                    && tail
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || byte == b'-')
            })
}

pub(crate) fn segment_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("WAL-{id:06}.log"))
}

pub(crate) fn ensure_directory(path: &Path) -> Result<()> {
    if !fs::symlink_metadata(path)
        .map_err(io_error)?
        .file_type()
        .is_dir()
    {
        return Err(corrupt("WAL directory is not a real directory"));
    }
    Ok(())
}

/// Reject symlinks and verify the opened handle against the inspected identity.
/// Callers still require exclusive database directory ownership.
pub(crate) fn open_regular(path: &Path, writable: bool) -> Result<File> {
    let before = fs::symlink_metadata(path).map_err(io_error)?;
    if !before.file_type().is_file() {
        return Err(corrupt("WAL path is not a regular file"));
    }
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .open(path)
        .map_err(io_error)?;
    let after = file.metadata().map_err(io_error)?;
    if !after.file_type().is_file() {
        return Err(corrupt("opened WAL is not a regular file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
            return Err(corrupt("WAL identity changed while opening"));
        }
    }
    Ok(file)
}

pub(crate) fn read_bounded(
    file: &mut File,
    maximum: usize,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Vec<u8>> {
    if file.metadata().map_err(io_error)?.len() > maximum as u64 {
        return Err(limit("WAL Manifest exceeds byte budget"));
    }
    let mut bytes = Vec::new();
    GovernedReader::new(file, governor.clone(), context)
        .take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() > maximum {
        return Err(limit("WAL Manifest grew beyond byte budget"));
    }
    Ok(bytes)
}

pub(crate) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    ensure_directory(path)?;
    metadata_operation(governor, context, || File::open(path)?.sync_all())
}

pub(crate) fn temporary_path(directory: &Path) -> PathBuf {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    directory.join(format!(".MANIFEST.json.tmp-{}-{nanos}", std::process::id()))
}
