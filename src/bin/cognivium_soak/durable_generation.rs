use std::fs::{self, File};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;

use cognivium_backup_local::BackupLimits;
use rustix::fs::RenameFlags;

use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationFaultPoint {
    StagingRemoved,
    RemovalParentSynced,
    StagingBuilt,
    StagingVerified,
    FinalRenamed,
    ParentSynced,
    FinalVerified,
}

impl GenerationFaultPoint {
    #[cfg(any(test, feature = "fault-injection"))]
    pub const ALL: [Self; 7] = [
        Self::StagingRemoved,
        Self::RemovalParentSynced,
        Self::StagingBuilt,
        Self::StagingVerified,
        Self::FinalRenamed,
        Self::ParentSynced,
        Self::FinalVerified,
    ];
}

#[cfg(any(test, feature = "fault-injection"))]
pub type GenerationFaultController =
    cognivium_testkit::fault::FaultController<GenerationFaultPoint>;

#[derive(Debug, Clone, Default)]
pub struct GenerationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    controller: GenerationFaultController,
}

impl GenerationHooks {
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn new(controller: GenerationFaultController) -> Self {
        Self { controller }
    }

    fn hit(&self, point: GenerationFaultPoint) -> Result<()> {
        #[cfg(any(test, feature = "fault-injection"))]
        self.controller.hit(point)?;
        #[cfg(not(any(test, feature = "fault-injection")))]
        let _ = point;
        Ok(())
    }
}

pub fn staging_name(final_name: &str) -> Result<String> {
    if final_name.is_empty()
        || final_name.len() > 128
        || !final_name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(AppError::invalid("invalid durable generation name"));
    }
    Ok(format!(".{final_name}.staging"))
}

pub fn ensure<T, B, V>(
    root: &Path,
    final_name: &str,
    limits: &BackupLimits,
    hooks: &GenerationHooks,
    build: B,
    verify: V,
) -> Result<T>
where
    B: Fn(&Path) -> Result<()>,
    V: Fn(&Path) -> Result<T>,
{
    limits.validate()?;
    require_real_directory(root, "durable generation root")?;
    let final_path = root.join(final_name);
    let staging_path = root.join(staging_name(final_name)?);

    if exists(&final_path)? {
        require_real_directory(&final_path, "durable final generation")?;
        let verified = verify(&final_path)?;
        if exists(&staging_path)? {
            remove_staging(&staging_path, root, limits, hooks)?;
        }
        return Ok(verified);
    }

    let mut staging_verified = false;
    if exists(&staging_path)? {
        require_real_directory(&staging_path, "durable staging generation")?;
        match verify(&staging_path) {
            Ok(_) => staging_verified = true,
            Err(_) => remove_staging(&staging_path, root, limits, hooks)?,
        }
    }
    if !exists(&staging_path)? {
        build(&staging_path)?;
        hooks.hit(GenerationFaultPoint::StagingBuilt)?;
    }
    require_real_directory(&staging_path, "durable staging generation")?;
    if !staging_verified {
        drop(verify(&staging_path)?);
    }
    hooks.hit(GenerationFaultPoint::StagingVerified)?;

    rename_no_replace(root, &staging_path, &final_path)?;
    hooks.hit(GenerationFaultPoint::FinalRenamed)?;
    sync_directory(root)?;
    hooks.hit(GenerationFaultPoint::ParentSynced)?;
    let verified = verify(&final_path)?;
    hooks.hit(GenerationFaultPoint::FinalVerified)?;
    Ok(verified)
}

fn remove_staging(
    staging: &Path,
    root: &Path,
    limits: &BackupLimits,
    hooks: &GenerationHooks,
) -> Result<()> {
    validate_removable_tree(staging, limits)?;
    fs::remove_dir_all(staging)?;
    hooks.hit(GenerationFaultPoint::StagingRemoved)?;
    sync_directory(root)?;
    hooks.hit(GenerationFaultPoint::RemovalParentSynced)
}

fn validate_removable_tree(root: &Path, limits: &BackupLimits) -> Result<()> {
    require_real_directory(root, "durable staging generation")?;
    let mut pending = vec![(root.to_path_buf(), 0_usize)];
    let mut entries = 0_usize;
    let mut files = 0_usize;
    while let Some((directory, depth)) = pending.pop() {
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            entries = entries
                .checked_add(1)
                .ok_or_else(|| AppError::limit("staging entry count overflows"))?;
            if entries > limits.max_directory_entries || depth + 1 > limits.max_depth {
                return Err(AppError::limit("staging tree exceeds its cleanup bound"));
            }
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)?;
            let relative = path
                .strip_prefix(root)
                .map_err(|_| AppError::corrupt("staging member escapes its root"))?;
            if relative.as_os_str().as_bytes().len() > limits.max_path_bytes {
                return Err(AppError::limit("staging path exceeds its cleanup bound"));
            }
            if metadata.file_type().is_symlink() {
                return Err(AppError::corrupt(
                    "symbolic link in durable staging generation",
                ));
            }
            if metadata.is_dir() {
                pending.push((path, depth + 1));
            } else if metadata.is_file() {
                files = files
                    .checked_add(1)
                    .ok_or_else(|| AppError::limit("staging file count overflows"))?;
                if files > limits.max_files.saturating_add(2) {
                    return Err(AppError::limit("staging file cleanup bound exceeded"));
                }
            } else {
                return Err(AppError::corrupt(
                    "special file in durable staging generation",
                ));
            }
        }
    }
    Ok(())
}

fn rename_no_replace(parent: &Path, source: &Path, target: &Path) -> Result<()> {
    let source_name = source
        .file_name()
        .ok_or_else(|| AppError::invalid("staging generation has no file name"))?;
    let target_name = target
        .file_name()
        .ok_or_else(|| AppError::invalid("final generation has no file name"))?;
    let directory = File::open(parent)?;
    #[cfg(target_os = "linux")]
    rustix::fs::renameat_with(
        &directory,
        source_name,
        &directory,
        target_name,
        RenameFlags::NOREPLACE,
    )
    .map_err(|error| {
        if matches!(
            error,
            rustix::io::Errno::EXIST | rustix::io::Errno::NOTEMPTY
        ) {
            AppError::corrupt("durable final generation appeared during publication")
        } else {
            AppError::from(io::Error::from_raw_os_error(error.raw_os_error()))
        }
    })?;
    #[cfg(not(target_os = "linux"))]
    return Err(AppError::invalid(
        "durable generation publication requires Linux renameat2",
    ));
    Ok(())
}

fn sync_directory(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn require_real_directory(path: &Path, name: &str) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(AppError::corrupt(format!("{name} is not a real directory")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_testkit::fault::FaultAction;
    use std::cell::Cell;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    fn build(path: &Path) -> Result<()> {
        fs::create_dir(path)?;
        fs::create_dir(path.join("nested"))?;
        fs::write(path.join("nested/payload"), b"payload")?;
        fs::write(path.join("COMPLETE"), b"complete")?;
        sync_directory(&path.join("nested"))?;
        sync_directory(path)
    }

    fn verify(path: &Path) -> Result<Vec<u8>> {
        require_real_directory(path, "fixture generation")?;
        if fs::read(path.join("COMPLETE"))? != b"complete"
            || fs::read(path.join("nested/payload"))? != b"payload"
        {
            return Err(AppError::corrupt("fixture generation is incomplete"));
        }
        Ok(b"verified".to_vec())
    }

    fn prepare(root: &Path, point: GenerationFaultPoint) -> PathBuf {
        let staging = root.join(staging_name("window-00000000000000000000").unwrap());
        if matches!(
            point,
            GenerationFaultPoint::StagingRemoved | GenerationFaultPoint::RemovalParentSynced
        ) {
            fs::create_dir(&staging).unwrap();
            fs::write(staging.join("partial"), b"partial").unwrap();
        }
        staging
    }

    #[test]
    fn every_generation_error_or_unwind_recovers_to_one_verified_final() {
        for action in [FaultAction::Error, FaultAction::Panic] {
            for point in GenerationFaultPoint::ALL {
                let temporary = tempfile::tempdir().unwrap();
                let root = temporary.path();
                let staging = prepare(root, point);
                let controller = GenerationFaultController::default();
                controller.arm(point, 1, action).unwrap();
                let hooks = GenerationHooks::new(controller.clone());
                let attempted = catch_unwind(AssertUnwindSafe(|| {
                    ensure(
                        root,
                        "window-00000000000000000000",
                        &BackupLimits::default(),
                        &hooks,
                        build,
                        verify,
                    )
                }));
                match action {
                    FaultAction::Error => assert!(attempted.unwrap().is_err(), "{point:?}"),
                    FaultAction::Panic => assert!(attempted.is_err(), "{point:?}"),
                    FaultAction::Exit => unreachable!(),
                }
                assert!(controller.was_triggered(), "{point:?}");
                let value = ensure(
                    root,
                    "window-00000000000000000000",
                    &BackupLimits::default(),
                    &GenerationHooks::default(),
                    build,
                    verify,
                )
                .unwrap();
                assert_eq!(value, b"verified");
                assert!(!staging.exists(), "{point:?}");
                assert!(root.join("window-00000000000000000000").is_dir());
            }
        }
    }

    #[test]
    fn corrupt_final_is_never_removed_or_replaced() {
        let temporary = tempfile::tempdir().unwrap();
        let final_path = temporary.path().join("window-00000000000000000000");
        fs::create_dir(&final_path).unwrap();
        fs::write(final_path.join("foreign"), b"preserve").unwrap();
        assert!(
            ensure(
                temporary.path(),
                "window-00000000000000000000",
                &BackupLimits::default(),
                &GenerationHooks::default(),
                build,
                verify,
            )
            .is_err()
        );
        assert_eq!(fs::read(final_path.join("foreign")).unwrap(), b"preserve");
    }

    #[test]
    fn staging_symlink_is_rejected_and_preserved() {
        use std::os::unix::fs::symlink;

        let temporary = tempfile::tempdir().unwrap();
        let external = tempfile::tempdir().unwrap();
        let staging = temporary
            .path()
            .join(staging_name("window-00000000000000000000").unwrap());
        fs::create_dir(&staging).unwrap();
        symlink(external.path(), staging.join("escape")).unwrap();
        assert!(
            ensure(
                temporary.path(),
                "window-00000000000000000000",
                &BackupLimits::default(),
                &GenerationHooks::default(),
                build,
                verify,
            )
            .is_err()
        );
        assert!(staging.join("escape").exists());
        assert!(external.path().exists());
    }

    #[test]
    fn complete_staging_is_verified_once_before_publication() {
        let temporary = tempfile::tempdir().unwrap();
        let staging = temporary
            .path()
            .join(staging_name("window-00000000000000000000").unwrap());
        build(&staging).unwrap();
        let calls = Cell::new(0_usize);
        let result = ensure(
            temporary.path(),
            "window-00000000000000000000",
            &BackupLimits::default(),
            &GenerationHooks::default(),
            |_| panic!("complete staging must not be rebuilt"),
            |path| {
                calls.set(calls.get() + 1);
                verify(path)
            },
        )
        .unwrap();
        assert_eq!(result, b"verified");
        assert_eq!(calls.get(), 2, "staging once and final once");
        assert!(!staging.exists());
    }
}
