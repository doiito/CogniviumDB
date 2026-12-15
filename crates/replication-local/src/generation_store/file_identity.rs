use std::{fs, path::Path};

use cognivium_common::Result;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, stream_io::metadata_result_operation,
};

use crate::{corrupt, io};

/// Constant-space guard for reusing an attempt-local content proof.
///
/// This is deliberately not a content identity. It detects path replacement,
/// length changes and metadata-visible writes. A same-length in-place write
/// can retain identical timestamps inside one filesystem clock quantum, so
/// payload authenticity must continue to come from the content proof and the
/// repair namespace must remain under its exclusive store owner.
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

impl FileIdentity {
    pub(super) fn update_attempt_digest(&self, hasher: &mut blake3::Hasher) {
        hasher.update(&self.bytes.to_be_bytes());
        #[cfg(unix)]
        {
            hasher.update(&[1]);
            for value in [self.device, self.inode] {
                hasher.update(&value.to_be_bytes());
            }
            for value in [
                self.modified_seconds,
                self.modified_nanoseconds,
                self.changed_seconds,
                self.changed_nanoseconds,
            ] {
                hasher.update(&value.to_be_bytes());
            }
        }
        #[cfg(not(unix))]
        {
            hasher.update(&[2]);
            let (before_epoch, duration) = match self
                .modified
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
            {
                Ok(value) => (false, value),
                Err(value) => (true, value.duration()),
            };
            hasher.update(&[u8::from(before_epoch)]);
            hasher.update(&duration.as_secs().to_be_bytes());
            hasher.update(&duration.subsec_nanos().to_be_bytes());
        }
    }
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

pub(super) fn require_named_identity(
    path: &Path,
    expected: FileIdentity,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if named_identity(path, governor, context)? != expected {
        return Err(corrupt(
            "generation member identity changed after content proof",
        ));
    }
    Ok(())
}

pub(super) fn named_identity(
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
