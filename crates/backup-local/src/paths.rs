use crate::{BackupLimits, corrupt, governed_io_error, io_error, limit};
use cognivium_common::Result;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::metadata_operation};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    path::{Component, Path, PathBuf},
};

pub(crate) fn check_prefix_conflict<V>(files: &BTreeMap<String, V>, name: &str) -> Result<()> {
    for (index, _) in name.match_indices('/') {
        if files.contains_key(&name[..index]) {
            return Err(corrupt("backup file/directory prefix conflict"));
        }
    }
    let prefix = format!("{name}/");
    if files
        .range(prefix.clone()..)
        .next()
        .is_some_and(|(key, _)| key.starts_with(&prefix))
    {
        return Err(corrupt("backup file/directory prefix conflict"));
    }
    Ok(())
}

pub(crate) fn directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_dir() || metadata.file_type().is_symlink() {
        return Err(corrupt("backup path is not a regular directory"));
    }
    Ok(())
}

pub(crate) fn create_directory(path: &Path) -> std::io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

pub(crate) fn create_file(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}
pub(crate) fn directory_chain(path: &Path) -> Result<()> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().map_err(io_error)?.join(path)
    };
    let mut current = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::ParentDir => {
                return Err(corrupt("parent traversal in backup filesystem path"));
            }
            Component::CurDir => continue,
            _ => current.push(component.as_os_str()),
        }
        directory(&current)?;
    }
    Ok(())
}
pub(crate) fn regular(path: &Path) -> Result<File> {
    directory_chain(
        path.parent()
            .ok_or_else(|| corrupt("missing file parent"))?,
    )?;
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt("backup entry is not a regular file"));
    }
    let file = File::open(path).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(corrupt("backup file changed type"));
    }
    Ok(file)
}
pub(crate) fn sync(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    directory(path)?;
    metadata_operation(governor, context, || {
        OpenOptions::new().read(true).open(path)?.sync_all()
    })
    .map_err(governed_io_error)
}
pub(crate) fn parent(path: &Path) -> Result<&Path> {
    let parent = path
        .parent()
        .ok_or_else(|| corrupt("backup root has no parent"))?;
    Ok(if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    })
}

pub(crate) fn directories<'a>(
    names: impl Iterator<Item = &'a String>,
    limits: &BackupLimits,
) -> Result<BTreeSet<String>> {
    let mut directories = BTreeSet::new();
    let mut files = 0_usize;
    for name in names {
        files += 1;
        for (index, _) in name.match_indices('/') {
            directories.insert(name[..index].to_owned());
        }
        if files + directories.len() + 2 > limits.max_directory_entries {
            return Err(limit("backup directory entry limit"));
        }
    }
    Ok(directories)
}
