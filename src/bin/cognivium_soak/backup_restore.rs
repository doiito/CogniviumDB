use std::fs;
use std::path::{Path, PathBuf};

use cognivium_backup_local::{BackupLimits, seed_verified_snapshot, verify};
use cogniviumdb::{Database, DatabaseAccessMode};

use crate::error::{AppError, Result};
use crate::identity::generation_name;
use crate::runtime_config::RuntimeConfig;

#[derive(Debug, Clone)]
pub struct BackupEvidence {
    pub path: PathBuf,
    pub files: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Copy)]
pub struct RestoreEvidence {
    pub files: u64,
    pub bytes: u64,
}

pub fn ensure_backup(
    database: &Database,
    runtime: &RuntimeConfig,
    sequence: u64,
    expected_head: u64,
) -> Result<BackupEvidence> {
    let path = runtime.backup_root().join(generation_name(sequence));
    match fs::symlink_metadata(&path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(AppError::corrupt(
                    "stable backup generation is not a real directory",
                ));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let manifest = database.backup(&path)?;
            if manifest.commit_seq != expected_head {
                return Err(AppError::corrupt(
                    "new backup commit sequence differs from the database head",
                ));
            }
        }
        Err(error) => return Err(error.into()),
    }
    let verification = verify(&path, &BackupLimits::default())?;
    if !verification.valid || verification.commit_seq != expected_head {
        return Err(AppError::corrupt(
            "stable backup generation does not match the expected database head",
        ));
    }
    Ok(BackupEvidence {
        path,
        files: u64::try_from(verification.files)
            .map_err(|_| AppError::limit("backup file count exceeds u64"))?,
        bytes: verification.bytes,
    })
}

pub fn ensure_restore<F>(
    runtime: &RuntimeConfig,
    backup: &Path,
    sequence: u64,
    expected_head: u64,
    validate: F,
) -> Result<RestoreEvidence>
where
    F: Fn(&Database) -> Result<()>,
{
    let limits = BackupLimits::default();
    let source = verify(backup, &limits)?;
    if !source.valid || source.commit_seq != expected_head {
        return Err(AppError::corrupt(
            "restore source is not the expected verified backup",
        ));
    }
    let target = runtime.restore_root().join(generation_name(sequence));
    match fs::symlink_metadata(&target) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(AppError::corrupt(
                    "stable restore generation is not a real directory",
                ));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            seed_verified_snapshot(backup, &target, &limits)?;
        }
        Err(error) => return Err(error.into()),
    }
    let restored = verify(&target, &limits)?;
    if !restored.valid
        || restored.commit_seq != expected_head
        || restored.manifest_digest != source.manifest_digest
        || restored.files != source.files
        || restored.bytes != source.bytes
    {
        return Err(AppError::corrupt(
            "restored generation differs from its verified source",
        ));
    }

    let exclusive = Database::open(runtime.restored_database_config(&target)?)?;
    validate_open(&exclusive, expected_head, &validate)?;
    drop(exclusive);

    let mut read_only_config = runtime.restored_database_config(&target)?;
    read_only_config.access_mode = DatabaseAccessMode::ReadOnlyReplica;
    let read_only = Database::open(read_only_config)?;
    if read_only.is_writable() {
        return Err(AppError::corrupt(
            "read-only restored database unexpectedly reports writable",
        ));
    }
    validate_open(&read_only, expected_head, &validate)?;
    drop(read_only);

    Ok(RestoreEvidence {
        files: u64::try_from(restored.files)
            .map_err(|_| AppError::limit("restore file count exceeds u64"))?,
        bytes: restored.bytes,
    })
}

fn validate_open<F>(database: &Database, expected_head: u64, validate: &F) -> Result<()>
where
    F: Fn(&Database) -> Result<()>,
{
    let verification = database.verify()?;
    if !verification.valid || verification.commit_seq != expected_head {
        return Err(AppError::corrupt(
            "restored database verification differs from the expected head",
        ));
    }
    if database.metrics()?.commit_seq != expected_head {
        return Err(AppError::corrupt(
            "restored database metrics differ from the expected head",
        ));
    }
    validate(database)
}
