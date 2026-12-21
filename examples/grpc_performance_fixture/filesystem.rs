use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{FixtureError, FixtureResult};

const MAXIMUM_FILES: usize = 16_384;
const MAXIMUM_FILE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Serialize)]
pub(crate) struct DirectoryEntry {
    pub(crate) path: String,
    pub(crate) mode: u32,
}

#[derive(Debug, Serialize)]
pub(crate) struct FileEntry {
    pub(crate) path: String,
    pub(crate) bytes: u64,
    pub(crate) mode: u32,
    pub(crate) sha256: String,
}

pub(crate) fn create_private_directory(path: &Path) -> FixtureResult<()> {
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    builder
        .create(path)
        .map_err(|_| FixtureError::new("fixture-directory"))?;
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|_| FixtureError::new("fixture-sync"))
}

pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> FixtureResult<()> {
    write_file(path, bytes, 0o600)
}

pub(crate) fn write_readonly(path: &Path, bytes: &[u8]) -> FixtureResult<()> {
    write_file(path, bytes, 0o400)
}

fn write_file(path: &Path, bytes: &[u8], mode: u32) -> FixtureResult<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)
        .map_err(|_| FixtureError::new("fixture-file"))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|_| FixtureError::new("fixture-file"))?;
    sync_parent(path)
}

pub(crate) fn copy_tree(source: &Path, destination: &Path) -> FixtureResult<()> {
    let metadata = fs::symlink_metadata(source).map_err(|_| FixtureError::new("fixture-copy"))?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(FixtureError::new("fixture-copy"));
    }
    let mut builder = fs::DirBuilder::new();
    builder.mode(metadata.permissions().mode() & 0o777);
    builder
        .create(destination)
        .map_err(|_| FixtureError::new("fixture-copy"))?;
    let mut entries = fs::read_dir(source)
        .map_err(|_| FixtureError::new("fixture-copy"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| FixtureError::new("fixture-copy"))?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let source_path = entry.path();
        let destination_path = destination.join(entry.file_name());
        let metadata =
            fs::symlink_metadata(&source_path).map_err(|_| FixtureError::new("fixture-copy"))?;
        if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
            copy_tree(&source_path, &destination_path)?;
        } else if metadata.file_type().is_file()
            && !metadata.file_type().is_symlink()
            && metadata.nlink() == 1
        {
            copy_file(&source_path, &destination_path, &metadata)?;
        } else {
            return Err(FixtureError::new("fixture-copy-type"));
        }
    }
    File::open(destination)
        .and_then(|file| file.sync_all())
        .map_err(|_| FixtureError::new("fixture-sync"))?;
    sync_parent(destination)
}

fn copy_file(source: &Path, destination: &Path, metadata: &fs::Metadata) -> FixtureResult<()> {
    if metadata.len() > MAXIMUM_FILE_BYTES {
        return Err(FixtureError::new("fixture-copy-size"));
    }
    let mut source = File::open(source).map_err(|_| FixtureError::new("fixture-copy"))?;
    let mut destination = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(metadata.permissions().mode() & 0o777)
        .open(destination)
        .map_err(|_| FixtureError::new("fixture-copy"))?;
    let copied = std::io::copy(&mut source, &mut destination)
        .map_err(|_| FixtureError::new("fixture-copy"))?;
    if copied != metadata.len() {
        return Err(FixtureError::new("fixture-copy-size"));
    }
    destination
        .sync_all()
        .map_err(|_| FixtureError::new("fixture-sync"))
}

pub(crate) fn remove_owned_tree(path: &Path) -> FixtureResult<()> {
    let metadata = fs::symlink_metadata(path).map_err(|_| FixtureError::new("fixture-cleanup"))?;
    if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
        return Err(FixtureError::new("fixture-cleanup"));
    }
    fs::remove_dir_all(path).map_err(|_| FixtureError::new("fixture-cleanup"))?;
    sync_parent(path)
}

pub(crate) fn inventory(
    root: &Path,
    excluded: &Path,
) -> FixtureResult<(Vec<DirectoryEntry>, Vec<FileEntry>)> {
    let mut directories = Vec::new();
    let mut files = Vec::new();
    visit(root, root, excluded, &mut directories, &mut files)?;
    directories.sort_by(|left, right| left.path.cmp(&right.path));
    files.sort_by(|left, right| left.path.cmp(&right.path));
    if directories.len() + files.len() > MAXIMUM_FILES {
        return Err(FixtureError::new("fixture-inventory-count"));
    }
    Ok((directories, files))
}

fn visit(
    root: &Path,
    directory: &Path,
    excluded: &Path,
    directories: &mut Vec<DirectoryEntry>,
    files: &mut Vec<FileEntry>,
) -> FixtureResult<()> {
    let mut entries = fs::read_dir(directory)
        .map_err(|_| FixtureError::new("fixture-inventory"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| FixtureError::new("fixture-inventory"))?;
    entries.sort_by_key(fs::DirEntry::file_name);
    for entry in entries {
        let path = entry.path();
        if path == excluded {
            continue;
        }
        let metadata =
            fs::symlink_metadata(&path).map_err(|_| FixtureError::new("fixture-inventory"))?;
        let relative = relative(root, &path)?;
        if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() {
            directories.push(DirectoryEntry {
                path: relative,
                mode: metadata.permissions().mode() & 0o777,
            });
            visit(root, &path, excluded, directories, files)?;
        } else if metadata.file_type().is_file()
            && !metadata.file_type().is_symlink()
            && metadata.nlink() == 1
            && metadata.len() <= MAXIMUM_FILE_BYTES
        {
            files.push(FileEntry {
                path: relative,
                bytes: metadata.len(),
                mode: metadata.permissions().mode() & 0o777,
                sha256: digest_file(&path, metadata.len())?,
            });
        } else {
            return Err(FixtureError::new("fixture-inventory-type"));
        }
    }
    Ok(())
}

fn digest_file(path: &Path, expected: u64) -> FixtureResult<String> {
    let mut file = File::open(path).map_err(|_| FixtureError::new("fixture-inventory"))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut bytes = 0_u64;
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|_| FixtureError::new("fixture-inventory"))?;
        if read == 0 {
            break;
        }
        bytes = bytes
            .checked_add(u64::try_from(read).map_err(|_| FixtureError::new("fixture-size"))?)
            .ok_or_else(|| FixtureError::new("fixture-size"))?;
        if bytes > MAXIMUM_FILE_BYTES {
            return Err(FixtureError::new("fixture-size"));
        }
        hasher.update(&buffer[..read]);
    }
    if bytes != expected {
        return Err(FixtureError::new("fixture-inventory-race"));
    }
    Ok(hexadecimal(&hasher.finalize()))
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> String {
    hexadecimal(&Sha256::digest(bytes))
}

fn hexadecimal(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len() * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in bytes {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    encoded
}

fn relative(root: &Path, path: &Path) -> FixtureResult<String> {
    path.strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .filter(|value| !value.is_empty() && !value.starts_with('/') && !value.contains(".."))
        .map(str::to_owned)
        .ok_or_else(|| FixtureError::new("fixture-path"))
}

fn sync_parent(path: &Path) -> FixtureResult<()> {
    let parent = path
        .parent()
        .ok_or_else(|| FixtureError::new("fixture-path"))?;
    File::open(parent)
        .and_then(|file| file.sync_all())
        .map_err(|_| FixtureError::new("fixture-sync"))
}

pub(crate) fn shared_relative(name: &str) -> PathBuf {
    PathBuf::from("shared").join(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_and_inventory_reject_links_and_preserve_bytes() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let destination = root.path().join("destination");
        create_private_directory(&source).unwrap();
        write_private(&source.join("value"), b"deterministic").unwrap();
        copy_tree(&source, &destination).unwrap();
        assert_eq!(
            fs::read(destination.join("value")).unwrap(),
            b"deterministic"
        );
        let (_, files) = inventory(root.path(), &root.path().join("missing")).unwrap();
        assert_eq!(files.len(), 2);
        assert_eq!(files[0].sha256, files[1].sha256);
    }
}
