//! The original directory capability, acquired and inspected under root I/O.
use super::{DatabaseLockMode, Error, Result, io};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use std::{fs::File, path::Path};

pub(super) struct RootDirectory {
    #[cfg(unix)]
    file: File,
}

impl RootDirectory {
    pub(super) fn open(
        path: &Path,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<Self> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            let file = io::metadata(governor, context, || {
                rustix::fs::open(
                    path,
                    OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                    Mode::empty(),
                )
                .map(File::from)
                .map_err(std::io::Error::from)
            })?;
            let directory = Self { file };
            directory.require_named(path, governor, context)?;
            Ok(directory)
        }
        #[cfg(not(unix))]
        {
            let _ = (path, governor, context);
            Ok(Self {})
        }
    }

    pub(super) fn open_lock(
        &self,
        _path: &Path,
        mode: DatabaseLockMode,
        governor: &DeviceIoGovernor,
        context: IoContext,
    ) -> Result<File> {
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags};
            let access = match mode {
                DatabaseLockMode::WritableOwner => OFlags::RDWR | OFlags::CREATE,
                DatabaseLockMode::ExistingReadOnly => OFlags::RDONLY,
            };
            let file = io::metadata(governor, context, || {
                rustix::fs::openat(
                    &self.file,
                    "LOCK",
                    access | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
                    Mode::from_raw_mode(0o666),
                )
                .map(File::from)
                .map_err(std::io::Error::from)
            })?;
            if !io::metadata(governor, context, || file.metadata())?.is_file() {
                return Err(Error::InvalidInput(
                    "database lock must be a regular file".into(),
                ));
            }
            Ok(file)
        }
        #[cfg(not(unix))]
        {
            match mode {
                DatabaseLockMode::WritableOwner => io::open_lock_file(_path, governor, context),
                DatabaseLockMode::ExistingReadOnly => {
                    io::open_existing_lock_file(_path, governor, context)
                }
            }
        }
    }

    pub(super) fn require_lock(
        &self,
        _lock: &File,
        _governor: &DeviceIoGovernor,
        _context: IoContext,
    ) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let opened = io::metadata(_governor, _context, || _lock.metadata())?;
            let named = io::metadata(_governor, _context, || {
                rustix::fs::statat(&self.file, "LOCK", rustix::fs::AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(std::io::Error::from)
            })?;
            if (opened.dev(), opened.ino()) != (named.st_dev, named.st_ino) {
                return Err(identity_changed());
            }
        }
        Ok(())
    }

    pub(super) fn require_named(
        &self,
        _path: &Path,
        _governor: &DeviceIoGovernor,
        _context: IoContext,
    ) -> Result<()> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let named = io::metadata(_governor, _context, || std::fs::symlink_metadata(_path))?;
            let opened = io::metadata(_governor, _context, || self.file.metadata())?;
            if !named.file_type().is_dir()
                || (opened.dev(), opened.ino()) != (named.dev(), named.ino())
            {
                return Err(identity_changed());
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) fn as_file(&self) -> &File {
        &self.file
    }
}

#[cfg(unix)]
fn identity_changed() -> Error {
    Error::Conflict("database root or lock identity changed".into())
}
