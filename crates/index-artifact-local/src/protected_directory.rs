//! Shared nofollow directory primitives; callers govern and charge every use.
use std::{
    fs::{File, Metadata},
    path::Path,
};

#[cfg(unix)]
pub(crate) fn open(path: &Path) -> std::io::Result<File> {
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
pub(crate) fn open(_path: &Path) -> std::io::Result<File> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "nofollow directory protection is unsupported",
    ))
}

#[cfg(unix)]
pub(crate) fn same(opened: &Metadata, named: &Metadata) -> bool {
    DirectoryIdentity::from_opened(opened).is_some_and(|identity| identity.matches(named))
}

#[cfg(not(unix))]
pub(crate) fn same(_opened: &Metadata, _named: &Metadata) -> bool {
    false
}

/// An immutable private directory FD retains its identity for its lifetime.
/// Named metadata still needs fresh governance/validation before every use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DirectoryIdentity {
    device: u64,
    inode: u64,
}

impl DirectoryIdentity {
    #[cfg(unix)]
    pub(crate) fn from_opened(opened: &Metadata) -> Option<Self> {
        use std::os::unix::fs::MetadataExt;
        opened.is_dir().then(|| Self {
            device: opened.dev(),
            inode: opened.ino(),
        })
    }

    #[cfg(not(unix))]
    pub(crate) fn from_opened(_opened: &Metadata) -> Option<Self> {
        None
    }

    #[cfg(unix)]
    pub(crate) fn matches(self, named: &Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;
        named.is_dir()
            && !named.file_type().is_symlink()
            && named.dev() == self.device
            && named.ino() == self.inode
    }

    #[cfg(not(unix))]
    pub(crate) fn matches(self, _named: &Metadata) -> bool {
        false
    }
}
