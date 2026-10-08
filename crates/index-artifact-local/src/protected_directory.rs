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
    use std::os::unix::fs::MetadataExt;
    opened.is_dir()
        && named.is_dir()
        && !named.file_type().is_symlink()
        && opened.dev() == named.dev()
        && opened.ino() == named.ino()
}

#[cfg(not(unix))]
pub(crate) fn same(_opened: &Metadata, _named: &Metadata) -> bool {
    false
}
