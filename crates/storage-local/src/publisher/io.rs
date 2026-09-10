//! Device-governed filesystem operations used by the storage publication state machine.
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::Path;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::stream_io::{
    metadata_operation, metadata_result_operation, write_all,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

pub(super) fn ensure_absent(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_result_operation(governor, context, || match fs::symlink_metadata(path) {
        Ok(_) => Err(conflict()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(error)),
    })
}

pub(super) fn create_staged(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    create_new(path, true, governor, context)
}

pub(super) fn create_manifest(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    create_new(path, false, governor, context)
}

fn create_new(
    path: &Path,
    readable: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<File> {
    metadata_result_operation(governor, context, || {
        OpenOptions::new()
            .read(readable)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(map_namespace_error)
    })
}

pub(super) fn write_complete(
    file: &mut File,
    bytes: &[u8],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    write_all(file, bytes, governor, context)
}

pub(super) fn flush_and_sync(
    file: &mut File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || {
        file.flush()?;
        file.sync_all()
    })
}

pub(super) fn sync_existing(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || {
        OpenOptions::new().read(true).open(path)?.sync_all()
    })
}

pub(super) fn link_no_replace(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_result_operation(governor, context, || {
        fs::hard_link(source, target).map_err(map_namespace_error)
    })
}

pub(super) fn rename(
    source: &Path,
    target: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::rename(source, target))
}

pub(super) fn remove_file(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || fs::remove_file(path))
}

pub(super) fn sync_directory(
    directory: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    metadata_operation(governor, context, || {
        OpenOptions::new().read(true).open(directory)?.sync_all()
    })
}

fn map_namespace_error(error: std::io::Error) -> StableError {
    if error.kind() == std::io::ErrorKind::AlreadyExists {
        conflict()
    } else {
        io_error(error)
    }
}

fn conflict() -> StableError {
    StableError::new(
        "STORAGE_CONFLICT",
        "immutable storage publication target already exists",
    )
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}
