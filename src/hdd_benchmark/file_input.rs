//! Shared fail-closed helpers for bounded operational input files.

use std::fs::{self, File};
use std::io::{Read, Take};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use crate::{Error, Result};

pub(crate) fn canonical_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_dir() {
        return Err(invalid(&format!("{name} is not a regular directory")));
    }
    Ok(fs::canonicalize(path)?)
}

pub(crate) fn canonical_member_directory(root: &Path, path: &Path, name: &str) -> Result<PathBuf> {
    let canonical = canonical_directory(path, name)?;
    if canonical == root || !canonical.starts_with(root) {
        return Err(invalid(&format!("{name} escapes its root")));
    }
    Ok(canonical)
}

pub(crate) fn canonical_member_file(root: &Path, path: &Path, name: &str) -> Result<PathBuf> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return Err(invalid(&format!("{name} is not a regular file")));
    }
    let canonical = fs::canonicalize(path)?;
    if !canonical.starts_with(root) {
        return Err(invalid(&format!("{name} escapes its root")));
    }
    Ok(canonical)
}

pub(crate) fn bounded_relative_path(value: &str, name: &str) -> Result<PathBuf> {
    let path = Path::new(value);
    if value.is_empty()
        || value.len() > 256
        || path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
    {
        return Err(invalid(&format!("{name} is not a bounded relative path")));
    }
    Ok(path.to_owned())
}

pub(crate) fn read_bounded_json<T: serde::de::DeserializeOwned>(
    path: &Path,
    maximum: u64,
    name: &str,
) -> Result<T> {
    let before = fs::symlink_metadata(path)?;
    if before.file_type().is_symlink()
        || !before.file_type().is_file()
        || before.len() == 0
        || before.len() > maximum
    {
        return Err(invalid(&format!("{name} is not a valid regular file")));
    }
    let file = File::open(path)?;
    require_same_file(&before, &file.metadata()?, name)?;
    let capacity = usize::try_from(before.len())
        .map_err(|_| invalid(&format!("{name} exceeds this platform")))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(capacity)
        .map_err(|_| invalid(&format!("{name} allocation failed")))?;
    let mut reader: Take<File> = file.take(maximum.saturating_add(1));
    reader.read_to_end(&mut bytes)?;
    if bytes.len() != capacity {
        return Err(invalid(&format!("{name} changed while it was read")));
    }
    serde_json::from_slice(&bytes).map_err(Error::from)
}

#[cfg(target_os = "linux")]
fn require_same_file(before: &fs::Metadata, opened: &fs::Metadata, name: &str) -> Result<()> {
    if before.dev() != opened.dev() || before.ino() != opened.ino() {
        return Err(invalid(&format!("{name} changed while it was opened")));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn require_same_file(_before: &fs::Metadata, _opened: &fs::Metadata, name: &str) -> Result<()> {
    Err(invalid(&format!("{name} requires Linux")))
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}
