//! Engine validation is deliberately completed on a private copy.
use super::*;
use cognivium_backup_local::StagedRestore;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupInstallMode {
    Restore,
    Migrate,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct BackupInstallReceipt {
    pub mode: BackupInstallMode,
    pub commit_seq: u64,
    pub source_format: u16,
    pub source_manifest_digest: Digest,
    pub source_bytes: u64,
    pub checkpointed: bool,
}

impl Database {
    /// Install a verified ordinary backup into a new directory. Migration
    /// also checkpoints the opened format and verifies a fresh reopen.
    pub fn install_backup(
        mut config: DatabaseConfig,
        source: &Path,
        mode: BackupInstallMode,
        expected_commit_seq: Option<u64>,
    ) -> Result<BackupInstallReceipt> {
        if config.encryption.is_some() || config.access_mode != DatabaseAccessMode::ReadWrite {
            return Err(Error::InvalidInput(
                "backup installation requires an ordinary writable database".into(),
            ));
        }
        let runtime = DatabaseRuntime::default();
        let parent = config
            .data_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let source_io = runtime.acquire_existing_directory(source, &config.resources.io)?;
        let destination_io = runtime.acquire_existing_directory(parent, &config.resources.io)?;
        let io = BackupIo::new(source_io, destination_io, IoContext::bulk())
            .with_capacity_emergency_reserve_bytes(config.backup_capacity_emergency_reserve_bytes)
            .map_err(backup_error)?;
        let stage = StagedRestore::copy(source, &config.data_dir, &BackupLimits::default(), &io)
            .map_err(backup_error)?;
        let manifest = stage.manifest();
        validate_hook_trust_snapshot(manifest, &config)?;
        let head = manifest.commit_seq;
        if expected_commit_seq.is_some_and(|expected| expected != head) {
            return Err(Error::Conflict(
                "backup head differs from requested commit".into(),
            ));
        }
        let checkpointed = mode == BackupInstallMode::Migrate;
        config.data_dir = stage.path().to_owned();
        let verify = |db: &Database| -> Result<()> {
            if db.verify()?.commit_seq != head {
                return Err(corrupt_message(
                    "installed backup head differs from its manifest",
                ));
            }
            Ok(())
        };
        {
            let db = Database::open_with_runtime(config.clone(), runtime.clone())?;
            verify(&db)?;
            if checkpointed && db.checkpoint()?.commit_seq != head {
                return Err(corrupt_message("migration checkpoint head changed"));
            }
        }
        if checkpointed {
            let db = Database::open_with_runtime(config, runtime)?;
            verify(&db)?;
        }
        let receipt = BackupInstallReceipt {
            mode,
            commit_seq: head,
            source_format: manifest.format_version,
            source_bytes: stage.verification().bytes,
            source_manifest_digest: stage.verification().manifest_digest.clone(),
            checkpointed,
        };
        stage.publish(&io).map_err(|error| {
            if error.code == "RESTORE_SYNC_UNCERTAIN" {
                Error::RecoveryRequired {
                    code: error.code,
                    message: error.message,
                }
            } else {
                backup_error(error)
            }
        })?;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::tests::input;
    use std::fs;

    #[test]
    fn ordinary_restore_and_migration_keep_the_source_and_verify_wal_tail() {
        let root = tempfile::tempdir().unwrap();
        let backup = root.path().join("source");
        let db = Database::open(DatabaseConfig::new(root.path().join("db"))).unwrap();
        db.ingest("tenant-a", "one", input()).unwrap();
        db.checkpoint().unwrap();
        db.ingest("tenant-a", "two", input()).unwrap();
        let original = db.backup(&backup).unwrap();
        drop(db);
        assert_eq!(original.commit_seq, 2);
        let source = cognivium_backup_local::verify(&backup, &Default::default()).unwrap();
        for mode in [BackupInstallMode::Restore, BackupInstallMode::Migrate] {
            let output = root.path().join(format!("{mode:?}"));
            let receipt =
                Database::install_backup(DatabaseConfig::new(&output), &backup, mode, Some(2))
                    .unwrap();
            assert_eq!(receipt.commit_seq, 2);
            assert_eq!(receipt.source_manifest_digest, source.manifest_digest);
            assert_eq!(receipt.checkpointed, mode == BackupInstallMode::Migrate);
            assert!(!output.join(cognivium_backup_local::MANIFEST).exists());
            let db = Database::open(DatabaseConfig::new(&output)).unwrap();
            assert_eq!(db.current_claims("tenant-a", 1, None, 10).unwrap().len(), 2);
            assert_eq!(
                db.ingest("tenant-a", "three", input()).unwrap().commit_seq,
                3
            );
            drop(db);
            assert!(
                Database::install_backup(DatabaseConfig::new(&output), &backup, mode, None)
                    .is_err()
            );
            let reopened = Database::open(DatabaseConfig::new(&output)).unwrap();
            assert_eq!(reopened.verify().unwrap().commit_seq, 3);
        }
        let again = cognivium_backup_local::verify(&backup, &Default::default()).unwrap();
        assert_eq!(again.manifest_digest, source.manifest_digest);
        assert_eq!(again.commit_seq, 2);
    }

    #[test]
    fn invalid_restore_never_publishes_and_does_not_replace_existing_data() {
        let root = tempfile::tempdir().unwrap();
        let backup = root.path().join("source");
        let output = root.path().join("target");
        let db = Database::open(DatabaseConfig::new(root.path().join("db"))).unwrap();
        db.ingest("tenant-a", "one", input()).unwrap();
        db.backup(&backup).unwrap();
        drop(db);
        let install = |path: &Path, head| {
            Database::install_backup(
                DatabaseConfig::new(path),
                &backup,
                BackupInstallMode::Restore,
                head,
            )
        };
        assert!(install(&output, Some(2)).is_err());
        assert!(!output.exists());
        assert!(install(&backup.join("nested"), None).is_err());
        assert!(!backup.join("nested").exists());
        let existing = root.path().join("existing");
        fs::write(&existing, b"untouched").unwrap();
        assert!(install(&existing, None).is_err());
        assert_eq!(fs::read(&existing).unwrap(), b"untouched");
        #[cfg(unix)]
        {
            let alias = root.path().join("alias");
            std::os::unix::fs::symlink(&existing, &alias).unwrap();
            assert!(install(&alias, None).is_err());
            assert!(alias.is_symlink());
        }
        fs::write(backup.join(cognivium_backup_local::MANIFEST), b"{}").unwrap();
        assert!(install(&output, None).is_err());
        assert!(!output.exists());
        assert!(fs::read_dir(root.path()).unwrap().all(|e| {
            !e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".cognivium-restore-")
        }));
    }
}
