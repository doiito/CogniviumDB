use std::fs::{File, Metadata};
use std::path::Path;

use cognivium_common::Result;

use super::invalid;

#[derive(Debug, Clone, Copy)]
pub(super) struct Identity {
    device: u64,
    inode: u64,
    directory: bool,
    bytes: u64,
}

impl Identity {
    #[cfg(unix)]
    pub(super) fn capture(metadata: &Metadata) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        if metadata.file_type().is_symlink() || (!metadata.is_dir() && !metadata.is_file()) {
            return Err(invalid("tree contains a symbolic link or special member"));
        }
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            directory: metadata.is_dir(),
            bytes: metadata.len(),
        })
    }

    #[cfg(not(unix))]
    pub(super) fn capture(_metadata: &Metadata) -> Result<Self> {
        Err(invalid(
            "tree identity checks require supported native filesystem identities",
        ))
    }

    pub(super) fn matches(self, metadata: &Metadata) -> bool {
        Self::capture(metadata).is_ok_and(|value| {
            self.device == value.device
                && self.inode == value.inode
                && self.directory == value.directory
                && (self.directory || self.bytes == value.bytes)
        })
    }
}

#[cfg(unix)]
pub(super) fn open_directory(path: &Path) -> std::io::Result<File> {
    rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::DIRECTORY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC,
        rustix::fs::Mode::empty(),
    )
    .map(File::from)
    .map_err(std::io::Error::from)
}

#[cfg(not(unix))]
pub(super) fn open_directory(_path: &Path) -> std::io::Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "nofollow directory open unsupported",
    ))
}
