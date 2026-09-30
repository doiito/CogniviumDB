use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::cli::RuntimeRootsArgs;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeRoots {
    pub control: PathBuf,
    pub database: PathBuf,
    pub backups: PathBuf,
    pub restores: PathBuf,
    pub volatile_test_only: bool,
}

impl RuntimeRoots {
    pub fn for_init(args: &RuntimeRootsArgs) -> Result<Self> {
        let control = canonical_new_member(&args.control_root, "control root")?;
        let database = canonical_empty_directory(&args.database_root, "database root")?;
        let backups = canonical_empty_directory(&args.backup_root, "backup root")?;
        let restores = canonical_empty_directory(&args.restore_root, "restore root")?;
        Self::finish(control, database, backups, restores)
    }

    pub fn existing(args: &RuntimeRootsArgs) -> Result<Self> {
        Self::finish(
            canonical_directory(&args.control_root, "control root")?,
            canonical_directory(&args.database_root, "database root")?,
            canonical_directory(&args.backup_root, "backup root")?,
            canonical_directory(&args.restore_root, "restore root")?,
        )
    }

    fn finish(
        control: PathBuf,
        database: PathBuf,
        backups: PathBuf,
        restores: PathBuf,
    ) -> Result<Self> {
        let values = [
            ("control root", &control),
            ("database root", &database),
            ("backup root", &backups),
            ("restore root", &restores),
        ];
        for left in 0..values.len() {
            for right in left + 1..values.len() {
                if overlaps(values[left].1, values[right].1) {
                    return Err(AppError::invalid(format!(
                        "{} and {} overlap",
                        values[left].0, values[right].0
                    )));
                }
            }
        }
        let volatile_test_only = values.iter().try_fold(false, |found, (_, path)| {
            is_volatile(path).map(|v| found || v)
        })?;
        Ok(Self {
            control,
            database,
            backups,
            restores,
            volatile_test_only,
        })
    }

    pub fn reject_volatile(&self) -> Result<()> {
        if self.volatile_test_only {
            return Err(AppError::invalid(
                "non-smoke soak roots must not use /tmp, /dev/shm, tmpfs, or ramfs",
            ));
        }
        Ok(())
    }
}

pub fn canonical_directory(path: &Path, name: &str) -> Result<PathBuf> {
    require_canonical_components(path, name)?;
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("inspect {name}: {error}")))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(AppError::invalid(format!("{name} is not a real directory")));
    }
    let canonical = fs::canonicalize(path)
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("resolve {name}: {error}")))?;
    if canonical != path {
        return Err(AppError::invalid(format!(
            "{name} must be canonical and contain no symbolic link"
        )));
    }
    Ok(canonical)
}

fn canonical_empty_directory(path: &Path, name: &str) -> Result<PathBuf> {
    let canonical = canonical_directory(path, name)?;
    if fs::read_dir(&canonical)
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("read {name}: {error}")))?
        .next()
        .transpose()
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("read {name}: {error}")))?
        .is_some()
    {
        return Err(AppError::invalid(format!(
            "{name} must be empty for a new soak run"
        )));
    }
    Ok(canonical)
}

fn canonical_new_member(path: &Path, name: &str) -> Result<PathBuf> {
    require_canonical_components(path, name)?;
    match fs::symlink_metadata(path) {
        Ok(_) => return Err(AppError::invalid(format!("{name} already exists"))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(AppError::new(
                "SOAK_COMMAND_IO",
                format!("inspect {name}: {error}"),
            ));
        }
    }
    let parent = path
        .parent()
        .filter(|value| !value.as_os_str().is_empty())
        .ok_or_else(|| AppError::invalid(format!("{name} has no parent")))?;
    let parent = canonical_directory(parent, &format!("{name} parent"))?;
    let file_name = path
        .file_name()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| AppError::invalid(format!("{name} has no final component")))?;
    let canonical = parent.join(file_name);
    if canonical != path {
        return Err(AppError::invalid(format!(
            "{name} must have a canonical parent"
        )));
    }
    Ok(canonical)
}

fn require_canonical_components(path: &Path, name: &str) -> Result<()> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| !matches!(component, Component::RootDir | Component::Normal(_)))
    {
        return Err(AppError::invalid(format!(
            "{name} must be an absolute normalized path"
        )));
    }
    Ok(())
}

fn overlaps(left: &Path, right: &Path) -> bool {
    left == right || left.starts_with(right) || right.starts_with(left)
}

fn is_volatile(path: &Path) -> Result<bool> {
    if path.starts_with("/tmp") || path.starts_with("/dev/shm") {
        return Ok(true);
    }
    let mountinfo = fs::read_to_string("/proc/self/mountinfo")
        .map_err(|error| AppError::new("SOAK_COMMAND_IO", format!("read mountinfo: {error}")))?;
    let mut selected: Option<(usize, &str)> = None;
    for line in mountinfo.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            return Err(AppError::corrupt("mountinfo line has no separator"));
        };
        let mut fields = left.split_ascii_whitespace();
        let mount = fields
            .nth(4)
            .ok_or_else(|| AppError::corrupt("mountinfo line has no mount point"))?;
        let mount = decode_mount_path(mount)?;
        if path.starts_with(&mount) {
            let fstype = right
                .split_ascii_whitespace()
                .next()
                .ok_or_else(|| AppError::corrupt("mountinfo line has no filesystem type"))?;
            let length = mount.as_os_str().len();
            if selected.is_none_or(|(current, _)| length > current) {
                selected = Some((length, fstype));
            }
        }
    }
    let (_, fstype) = selected.ok_or_else(|| AppError::corrupt("path has no mountinfo entry"))?;
    Ok(matches!(fstype, "tmpfs" | "ramfs"))
}

fn decode_mount_path(value: &str) -> Result<PathBuf> {
    let bytes = value.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'\\' {
            if index + 3 >= bytes.len()
                || !bytes[index + 1..=index + 3]
                    .iter()
                    .all(|value| matches!(value, b'0'..=b'7'))
            {
                return Err(AppError::corrupt("mountinfo path escape is invalid"));
            }
            let decoded = (bytes[index + 1] - b'0') * 64
                + (bytes[index + 2] - b'0') * 8
                + (bytes[index + 3] - b'0');
            output.push(decoded);
            index += 4;
        } else {
            output.push(bytes[index]);
            index += 1;
        }
    }
    use std::os::unix::ffi::OsStringExt;
    Ok(PathBuf::from(std::ffi::OsString::from_vec(output)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_path_decoder_handles_kernel_octal_escapes() {
        use std::os::unix::ffi::OsStrExt;
        assert_eq!(
            decode_mount_path("/data\\040disk\\134root")
                .unwrap()
                .as_os_str()
                .as_bytes(),
            b"/data disk\\root"
        );
        assert!(decode_mount_path("/bad\\09x").is_err());
    }

    #[test]
    fn overlap_is_symmetric_and_component_aware() {
        assert!(overlaps(Path::new("/a/b"), Path::new("/a/b/c")));
        assert!(overlaps(Path::new("/a/b/c"), Path::new("/a/b")));
        assert!(!overlaps(Path::new("/a/b"), Path::new("/a/bc")));
    }
}
