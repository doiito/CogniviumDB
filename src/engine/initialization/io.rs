use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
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

pub(super) fn truncate(file: &File, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    metadata(governor, context, || file.set_len(0))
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

fn metadata<T>(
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
