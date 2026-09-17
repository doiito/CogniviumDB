use std::{fs, path::Path};

use cognivium_common::Result;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

use crate::{corrupt, io};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FileIdentity {
    bytes: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
    #[cfg(unix)]
    modified_seconds: i64,
    #[cfg(unix)]
    modified_nanoseconds: i64,
    #[cfg(unix)]
    changed_seconds: i64,
    #[cfg(unix)]
    changed_nanoseconds: i64,
    #[cfg(not(unix))]
    modified: std::time::SystemTime,
}

pub(super) fn open_frozen(
    path: &Path,
    expected_bytes: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(fs::File, FileIdentity)> {
    let named = named_identity(path, governor, context)?;
    if named.bytes != expected_bytes {
        return Err(corrupt(
            "generation source length differs from its frozen input",
        ));
    }
    let file = io::open_regular(path, governor, context)?;
    let opened = opened_identity(&file, governor, context)?;
    if opened != named {
        return Err(corrupt("generation source identity changed while opening"));
    }
    Ok((file, opened))
}

pub(super) fn verify_frozen(
    path: &Path,
    file: &fs::File,
    expected: FileIdentity,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if opened_identity(file, governor, context)? != expected
        || named_identity(path, governor, context)? != expected
    {
        return Err(corrupt("generation source identity changed while scanning"));
    }
    Ok(())
}

fn named_identity(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FileIdentity> {
    metadata_result_operation(governor, context, || {
        let metadata = fs::symlink_metadata(path).map_err(crate::io_error)?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(corrupt("generation source is not a real regular file"));
        }
        file_identity(&metadata)
    })
}

fn opened_identity(
    file: &fs::File,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<FileIdentity> {
    metadata_result_operation(governor, context, || {
        let metadata = file.metadata().map_err(crate::io_error)?;
        if !metadata.is_file() {
            return Err(corrupt("opened generation source is not a regular file"));
        }
        file_identity(&metadata)
    })
}

fn file_identity(metadata: &fs::Metadata) -> Result<FileIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(FileIdentity {
            bytes: metadata.len(),
            device: metadata.dev(),
            inode: metadata.ino(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
            changed_seconds: metadata.ctime(),
            changed_nanoseconds: metadata.ctime_nsec(),
        })
    }
    #[cfg(not(unix))]
    {
        Ok(FileIdentity {
            bytes: metadata.len(),
            modified: metadata.modified().map_err(crate::io_error)?,
        })
    }
}
