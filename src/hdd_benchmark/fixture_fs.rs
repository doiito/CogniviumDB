//! Shared fail-closed filesystem primitives for persistent HDD fixtures.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use cognivium_testkit::benchmark::command;
use rustix::fs::RenameFlags;
use serde::Serialize;

use super::file_input::canonical_directory;
use crate::{Error, Result};

pub(super) fn persistent_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let path = canonical_directory(path, name)?;
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return Err(invalid(&format!("{name} is on volatile storage")));
    }
    let text = path
        .to_str()
        .ok_or_else(|| invalid(&format!("{name} is not UTF-8")))?;
    let filesystem = command("findmnt", &["-T", text, "-n", "-o", "FSTYPE"])?;
    if filesystem.is_empty() || matches!(filesystem.as_str(), "tmpfs" | "ramfs") {
        return Err(invalid(&format!("{name} filesystem is not persistent")));
    }
    Ok(path)
}

pub(super) fn require_same_mount(left: &Path, right: &Path) -> Result<()> {
    let identity = |path: &Path| -> Result<String> {
        let text = path
            .to_str()
            .ok_or_else(|| invalid("fixture mount path is not UTF-8"))?;
        Ok(command("findmnt", &["-T", text, "-n", "-o", "MAJ:MIN"])?)
    };
    if identity(left)? != identity(right)? {
        return Err(invalid(
            "fixture workspace and output are on different mounts",
        ));
    }
    Ok(())
}

pub(super) fn require_absent(path: &Path, name: &str) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(invalid(&format!("{name} already exists"))),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn write_json_create_new(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    serde_json::to_writer(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

pub(super) fn publish_directory(parent: &Path, staging: &Path, output: &Path) -> Result<()> {
    let staging_name = staging
        .file_name()
        .ok_or_else(|| invalid("fixture staging directory has no filename"))?;
    let output_name = output
        .file_name()
        .ok_or_else(|| invalid("fixture output directory has no filename"))?;
    let directory = File::open(parent)?;
    #[cfg(target_os = "linux")]
    rustix::fs::renameat_with(
        &directory,
        staging_name,
        &directory,
        output_name,
        RenameFlags::NOREPLACE,
    )
    .map_err(io::Error::from)?;
    #[cfg(not(target_os = "linux"))]
    return Err(invalid("fixture publication requires Linux"));
    directory.sync_all()?;
    Ok(())
}

pub(super) fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

pub(super) fn regular_file_bytes(root: &Path, maximum_entries: usize) -> Result<u64> {
    let mut pending = vec![root.to_path_buf()];
    let mut entries = 0_usize;
    let mut bytes = 0_u64;
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory)? {
            entries = entries
                .checked_add(1)
                .ok_or_else(|| invalid("fixture inventory entry count overflows"))?;
            if entries > maximum_entries {
                return Err(invalid("fixture inventory exceeds its entry bound"));
            }
            let entry = entry?;
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_symlink() {
                return Err(invalid("fixture inventory contains a symbolic link"));
            }
            if metadata.is_dir() {
                pending.push(entry.path());
            } else if metadata.is_file() {
                bytes = bytes
                    .checked_add(metadata.len())
                    .ok_or_else(|| invalid("fixture inventory byte count overflows"))?;
            } else {
                return Err(invalid("fixture inventory contains a special file"));
            }
        }
    }
    Ok(bytes)
}

#[derive(Debug)]
pub(super) struct DirectoryGuard {
    path: PathBuf,
    armed: bool,
}

impl DirectoryGuard {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for DirectoryGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput(message.into())
}
