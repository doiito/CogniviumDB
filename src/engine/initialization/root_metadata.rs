//! Bounded relative root metadata I/O under an already owned directory FD.
use crate::engine::{Error, Result};
use cognivium_common::{Deadline, StableError};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, metadata_operation_until},
};
use rustix::fs::{AtFlags, Mode, OFlags};
use std::{
    fs::{self, File, Metadata},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
};

pub(super) const TEMPORARY: &str = ".FORMAT.retention-v3.upgrade";

pub(super) struct RootMetadataIo<'a> {
    directory: &'a File,
    path: &'a Path,
    governor: &'a DeviceIoGovernor,
    deadline: Deadline,
}
impl<'a> RootMetadataIo<'a> {
    pub(super) fn new(
        directory: &'a File,
        path: &'a Path,
        governor: &'a DeviceIoGovernor,
        deadline: Deadline,
    ) -> Self {
        Self {
            directory,
            path,
            governor,
            deadline,
        }
    }
}
impl RootMetadataIo<'_> {
    pub(super) fn optional(&self, name: &str) -> Result<Option<rustix::fs::Stat>> {
        self.meta(
            || match rustix::fs::statat(self.directory, name, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(stat) => Ok(Some(stat)),
                Err(rustix::io::Errno::NOENT) => Ok(None),
                Err(error) => Err(error.into()),
            },
        )
    }

    pub(super) fn read_prefix<const N: usize>(
        &self,
        name: &str,
    ) -> Result<(File, Metadata, [u8; N], usize)> {
        let named = self.optional(name)?.ok_or_else(incompatible)?;
        if !rustix::fs::FileType::from_raw_mode(named.st_mode).is_file()
            || named.st_nlink != 1
            || named.st_size < 0
            || named.st_size as u64 > N as u64
        {
            return Err(incompatible());
        }
        let n = named.st_size as usize;
        let mut file = self.open(name, OFlags::RDONLY, Mode::empty())?;
        let opened = self.meta(|| file.metadata())?;
        if identity(&opened) != (named.st_dev, named.st_ino) || opened.len() != n as u64 {
            return Err(incompatible());
        }
        self.require_selected(name, &opened, n as u64)?;
        let mut reader = GovernedReader::with_deadline(
            &mut file,
            self.governor.clone(),
            IoContext::commit_recovery(),
            self.deadline,
        );
        let mut bytes = [0; N];
        reader.read_exact(&mut bytes[..n]).map_err(stream_error)?;
        let mut trailing = [0];
        if reader.read(&mut trailing).map_err(stream_error)? != 0 {
            return Err(incompatible());
        }
        self.require_selected(name, &opened, n as u64)?;
        Ok((file, opened, bytes, n))
    }

    pub(super) fn meta<T>(&self, operation: impl FnOnce() -> std::io::Result<T>) -> Result<T> {
        metadata_operation_until(
            self.governor,
            IoContext::commit_recovery(),
            self.deadline,
            operation,
        )
        .map_err(map_error)
    }

    pub(super) fn require_directory(&self) -> Result<()> {
        let original = self.meta(|| self.directory.metadata())?;
        let named = self.meta(|| fs::symlink_metadata(self.path))?;
        if !named.is_dir() || identity(&named) != identity(&original) {
            return Err(Error::CodedConflict {
                code: "ENCRYPTED_ROOT_UPGRADE_DIRECTORY".into(),
                message: "root directory no longer names its original capability".into(),
            });
        }
        Ok(())
    }

    pub(super) fn open(&self, name: &str, access: OFlags, mode: Mode) -> Result<File> {
        self.meta(|| {
            rustix::fs::openat(
                self.directory,
                name,
                access | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                mode,
            )
            .map(File::from)
            .map_err(std::io::Error::from)
        })
    }

    pub(super) fn require_selected(&self, name: &str, opened: &Metadata, len: u64) -> Result<()> {
        let named = self.regular_named(name, len)?;
        if !opened.is_file() || opened.nlink() != 1 || identity(opened) != named {
            return Err(incompatible());
        }
        Ok(())
    }

    pub(super) fn regular_named(&self, name: &str, len: u64) -> Result<(u64, u64)> {
        let named = self.meta(|| {
            rustix::fs::statat(self.directory, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(std::io::Error::from)
        })?;
        if !rustix::fs::FileType::from_raw_mode(named.st_mode).is_file()
            || named.st_nlink != 1
            || named.st_size != len as i64
        {
            return Err(incompatible());
        }
        Ok((named.st_dev, named.st_ino))
    }

    pub(super) fn read_fixed<const N: usize>(
        &self,
        name: &str,
    ) -> Result<(File, Metadata, [u8; N])> {
        // Refuse device/FIFO/link names before open, then independently bind
        // the opened descriptor. No-follow/nonblocking also close the race.
        let named = self.regular_named(name, N as u64)?;
        let mut file = self.open(name, OFlags::RDONLY, Mode::empty())?;
        let opened = self.meta(|| file.metadata())?;
        if opened.len() != N as u64 || identity(&opened) != named {
            return Err(incompatible());
        }
        self.require_selected(name, &opened, N as u64)?;
        let mut reader = GovernedReader::with_deadline(
            &mut file,
            self.governor.clone(),
            IoContext::commit_recovery(),
            self.deadline,
        );
        let mut bytes = [0; N];
        reader.read_exact(&mut bytes).map_err(stream_error)?;
        let mut trailing = [0];
        if reader.read(&mut trailing).map_err(stream_error)? != 0 {
            return Err(incompatible());
        }
        self.require_selected(name, &opened, N as u64)?;
        Ok((file, opened, bytes))
    }

    pub(super) fn require_database_id(&self, expected_id: [u8; 16]) -> Result<()> {
        let (_, _, bytes) = self.read_fixed::<24>("DATABASE_ID")?;
        if &bytes[..8] != b"CGVDBID1" || bytes[8..] != expected_id {
            return Err(incompatible());
        }
        Ok(())
    }

    pub(super) fn require_no_debt(&self) -> Result<()> {
        let pending = self.meta(|| {
            match rustix::fs::statat(self.directory, TEMPORARY, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(_) => Ok(true),
                Err(rustix::io::Errno::NOENT) => Ok(false),
                Err(error) => Err(error.into()),
            }
        })?;
        if pending {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_ROOT_UPGRADE_PENDING".into(),
                message: "root upgrade temporary requires authenticated startup recovery".into(),
            });
        }
        Ok(())
    }
}

pub(super) fn identity(metadata: &Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}
pub(super) fn incompatible() -> Error {
    Error::IncompatibleFormat("root upgrade metadata or original identity differs".into())
}
pub(super) fn stream_error(error: std::io::Error) -> Error {
    map_error(cognivium_common::io_errors::stable_io_error(
        "IO_ERROR", error,
    ))
}
pub(super) fn map_error(error: StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else if error.code == "IO_ERROR" {
        Error::Io(std::io::Error::other(error.message))
    } else {
        Error::CodedConflict {
            code: error.code,
            message: error.message,
        }
    }
}
