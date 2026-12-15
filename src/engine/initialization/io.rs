use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, Write};
use std::path::Path;

use cognivium_common::StableError;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, GovernedWriter, metadata_operation},
};

use crate::error::{Error, Result};

pub(super) fn create_directory_all(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata(governor, context, || fs::create_dir_all(path))
}

#[cfg(not(unix))]
pub(super) fn open_lock_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata(governor, context, || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
    })
}

#[cfg(not(unix))]
pub(super) fn open_existing_lock_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata(governor, context, || {
        OpenOptions::new().read(true).open(path)
    })
}

pub(super) fn create_new(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata(governor, context, || {
        OpenOptions::new().write(true).create_new(true).open(path)
    })
}

/// Called with the stable inode exclusively locked and the fresh file cursor at zero.
pub(super) fn refresh_lock_marker(
    file: &mut File,
    file_len: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let marker = format!("{}\n", std::process::id());
    if file_len == marker.len() as u64 {
        // std::process::id() is u32. Never allocate or read based on the old file length.
        let mut buffer = [0_u8; b"4294967295\n".len()];
        let observed = &mut buffer[..marker.len()];
        GovernedReader::new(&mut *file, governor.clone(), context)
            .read_exact(observed)
            .map_err(stream_error)?;
        if observed == marker.as_bytes() {
            return sync_file(file, governor, context);
        }
        file.rewind()?;
    }
    metadata(governor, context, || file.set_len(0))?;
    write_all(file, marker.as_bytes(), governor, context)?;
    sync_file(file, governor, context)
}

pub(super) fn write_all(
    file: &mut File,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    GovernedWriter::new(file, governor.clone(), context)
        .write_all(bytes)
        .map_err(stream_error)
}

pub(super) fn sync_file(
    file: &File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata(governor, context, || file.sync_all())
}

pub(super) fn link(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata(governor, context, || fs::hard_link(source, target))
}

pub(super) fn remove_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata(governor, context, || fs::remove_file(path))
}

pub(super) fn sync_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata(governor, context, || {
        OpenOptions::new().read(true).open(path)?.sync_all()
    })
}

pub(super) fn validate_exact_file(
    path: &Path,
    expected: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let named = fs::symlink_metadata(path)?;
    if !named.file_type().is_file() || named.len() != expected.len() as u64 {
        return Err(incompatible(path));
    }
    let file = File::open(path)?;
    let opened = file.metadata()?;
    if !opened.is_file() || opened.len() != expected.len() as u64 {
        return Err(incompatible(path));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (named.dev(), named.ino()) != (opened.dev(), opened.ino()) {
            return Err(Error::Conflict(format!(
                "root metadata identity changed: {}",
                path.display()
            )));
        }
    }
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let mut observed = vec![0; expected.len()];
    reader.read_exact(&mut observed).map_err(stream_error)?;
    let mut trailing = [0; 1];
    if reader.read(&mut trailing).map_err(stream_error)? != 0 || observed != expected {
        return Err(incompatible(path));
    }
    Ok(())
}

/// Fixed wire metadata under the original I/O owner. Neither the allocation nor
/// the read length is selected by disk bytes; reject links and inode changes.
pub(super) fn read_fixed_file<const N: usize>(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<[u8; N]> {
    let named = metadata(governor, context, || fs::symlink_metadata(path))?;
    if !named.file_type().is_file() || named.len() != N as u64 {
        return Err(incompatible(path));
    }
    let file = metadata(governor, context, || File::open(path))?;
    let opened = metadata(governor, context, || file.metadata())?;
    if !opened.is_file() || opened.len() != N as u64 {
        return Err(incompatible(path));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if (named.dev(), named.ino()) != (opened.dev(), opened.ino()) {
            return Err(incompatible(path));
        }
    }
    let mut reader = GovernedReader::new(file, governor.clone(), context);
    let mut bytes = [0; N];
    reader.read_exact(&mut bytes).map_err(stream_error)?;
    let mut trailing = [0];
    if reader.read(&mut trailing).map_err(stream_error)? != 0 {
        return Err(incompatible(path));
    }
    Ok(bytes)
}

pub(super) fn metadata<T>(
    governor: &DeviceIoGovernor,
    context: IoContext,
    operation: impl FnOnce() -> std::io::Result<T>,
) -> Result<T> {
    metadata_operation(governor, context, operation).map_err(stable_error)
}

fn stream_error(value: std::io::Error) -> Error {
    if let Some(stable) = value
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        stable_error(stable.clone())
    } else {
        Error::Io(value)
    }
}

fn stable_error(value: StableError) -> Error {
    if value.retryable {
        Error::Backpressure {
            code: value.code,
            message: value.message,
        }
    } else if value.code == "IO_ERROR" {
        Error::Io(std::io::Error::other(value.message))
    } else {
        Error::Conflict(format!("{}: {}", value.code, value.message))
    }
}

fn incompatible(path: &Path) -> Error {
    Error::IncompatibleFormat(format!("invalid root metadata {}", path.display()))
}
