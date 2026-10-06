//! Stable, bounded configuration reads. No model or database access.

use std::fs::{File, Metadata};
use std::io::Read;
use std::path::{Component, Path};

use cognivium_common::{Result, StableError};

const MAX_PATH_BYTES: usize = 4096;

pub(super) fn read(path: &Path, maximum_bytes: usize) -> Result<Vec<u8>> {
    let text = path.to_str().ok_or_else(path_error)?;
    if !path.is_absolute() || text.len() > MAX_PATH_BYTES || maximum_bytes == 0 {
        return Err(path_error());
    }
    let file = open_regular(path)?;
    read_snapshot(file, maximum_bytes, |_| {})
}

#[cfg(unix)]
fn open_regular(path: &Path) -> Result<File> {
    use rustix::fs::{Mode, OFlags, open, openat};
    let directory_flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    let mut directory =
        File::from(open("/", directory_flags, Mode::empty()).map_err(|_| io_error())?);
    let mut components = path.components().peekable();
    if components.next() != Some(Component::RootDir) {
        return Err(path_error());
    }
    while let Some(component) = components.next() {
        let Component::Normal(name) = component else {
            return Err(path_error());
        };
        let final_component = components.peek().is_none();
        let flags = if final_component {
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOFOLLOW
        } else {
            directory_flags
        };
        let opened =
            File::from(openat(&directory, name, flags, Mode::empty()).map_err(|_| io_error())?);
        if final_component {
            return Ok(opened);
        }
        directory = opened;
    }
    Err(path_error())
}

#[cfg(not(unix))]
fn open_regular(_path: &Path) -> Result<File> {
    Err(StableError::new(
        "CONFIG_FILE_PLATFORM",
        "descriptor-relative configuration loading is unavailable",
    ))
}

// The private callback provides deterministic in-place-change tests. Production
// instantiates this with a no-op; no runtime hook is exposed to callers.
fn read_snapshot(
    mut file: File,
    maximum_bytes: usize,
    after_read: impl FnOnce(&File),
) -> Result<Vec<u8>> {
    let before = file.metadata().map_err(|_| io_error())?;
    if !before.is_file() || before.len() == 0 || before.len() > maximum_bytes as u64 {
        return Err(StableError::new(
            "CONFIG_FILE_SHAPE",
            "configuration must be a nonempty bounded regular file",
        ));
    }
    let cap = maximum_bytes.checked_add(1).ok_or_else(path_error)?;
    let mut bytes = Vec::with_capacity(usize::try_from(before.len()).map_err(|_| path_error())?);
    (&mut file)
        .take(cap as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| io_error())?;
    after_read(&file);
    let after = file.metadata().map_err(|_| io_error())?;
    if bytes.len() > maximum_bytes
        || bytes.len() as u64 != before.len()
        || !same_snapshot(&before, &after)
    {
        return Err(StableError::new(
            "CONFIG_FILE_CHANGED",
            "configuration changed while being read",
        ));
    }
    Ok(bytes)
}

#[cfg(unix)]
fn same_snapshot(before: &Metadata, after: &Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    let stamp = |m: &Metadata| {
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mode(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    stamp(before) == stamp(after)
}

#[cfg(not(unix))]
fn same_snapshot(before: &Metadata, after: &Metadata) -> bool {
    before.len() == after.len() && before.modified().ok() == after.modified().ok()
}

fn path_error() -> StableError {
    StableError::new(
        "CONFIG_FILE_PATH",
        "configuration requires a bounded absolute UTF-8 file path",
    )
}

fn io_error() -> StableError {
    StableError::new(
        "CONFIG_FILE_IO",
        "configuration path cannot be opened or read without symbolic links",
    )
}

#[cfg(test)]
mod tests;
