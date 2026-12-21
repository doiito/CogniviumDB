//! Private working copy of a physical backup. Publication is explicit,
//! exclusive and in the destination filesystem.
use crate::{
    BackupIo, BackupLimits, BackupManifest, BackupVerification, MANIFEST, corrupt,
    governed_io_error, io_error, paths, seed,
};
use cognivium_common::{Result, StableError};
use cognivium_resource_governor::stream_io::metadata_operation;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct StagedRestore {
    directory: tempfile::TempDir,
    database: PathBuf,
    output: PathBuf,
    manifest: BackupManifest,
    verification: BackupVerification,
}

impl StagedRestore {
    /// Copy to an isolated directory. The caller checks operator constraints
    /// and validates the reopened engine before publishing.
    pub fn copy(
        source: &Path,
        output: &Path,
        limits: &BackupLimits,
        io: &BackupIo,
    ) -> Result<Self> {
        seed::validate_disjoint_roots(source, output)?;
        let parent = paths::parent(output)?;
        let name = output
            .file_name()
            .ok_or_else(|| corrupt("missing restore target"))?;
        let output = fs::canonicalize(parent).map_err(io_error)?.join(name);
        match fs::symlink_metadata(&output) {
            Ok(_) => {
                return Err(StableError::new(
                    "BACKUP_EXISTS",
                    "restore target must be absent",
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io_error(e)),
        }
        let directory = metadata_operation(io.destination(), io.context(), || {
            tempfile::Builder::new()
                .prefix(".cognivium-restore-")
                .tempdir_in(parent)
        })
        .map_err(governed_io_error)?;
        let database = directory.path().join("db");
        let (manifest, verification) =
            seed::seed_verified_snapshot_inner(source, &database, limits, io, None)?;
        if manifest.encrypted_replication.is_some() {
            return Err(corrupt(
                "ordinary restore does not accept an encrypted backup",
            ));
        }
        // Do not leave a physical backup manifest on a writable database.
        // The original manifest stays in the read-only source.
        metadata_operation(io.destination(), io.context(), || {
            fs::rename(database.join(MANIFEST), directory.path().join(MANIFEST))
        })
        .map_err(governed_io_error)?;
        paths::sync(&database, io.destination(), io.context())?;
        Ok(Self {
            directory,
            database,
            output,
            manifest,
            verification,
        })
    }

    pub fn path(&self) -> &Path {
        &self.database
    }
    pub fn manifest(&self) -> &BackupManifest {
        &self.manifest
    }
    pub fn verification(&self) -> &BackupVerification {
        &self.verification
    }

    /// Never replace a target even if it appeared during verification.
    pub fn publish(self, io: &BackupIo) -> Result<()> {
        let parent = paths::parent(&self.output)?;
        paths::sync(&self.database, io.destination(), io.context())?;
        let from = File::open(self.directory.path()).map_err(io_error)?;
        let to = File::open(parent).map_err(io_error)?;
        let name = self
            .output
            .file_name()
            .ok_or_else(|| corrupt("missing restore target"))?;
        metadata_operation(io.destination(), io.context(), || {
            #[cfg(target_os = "linux")]
            {
                rustix::fs::renameat_with(
                    &from,
                    "db",
                    &to,
                    name,
                    rustix::fs::RenameFlags::NOREPLACE,
                )
                .map_err(std::io::Error::from)
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (&from, &to, name);
                Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "exclusive restore requires Linux",
                ))
            }
        })
        .map_err(governed_io_error)?;
        metadata_operation(io.destination(), io.context(), || {
            to.sync_all()?;
            from.sync_all()
        })
        .map_err(|_| {
            StableError::new(
                "RESTORE_SYNC_UNCERTAIN",
                "database published but directory sync failed; verify the existing output",
            )
        })?;
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{BackupPlan, BackupSource, publish, verify};
    use cognivium_common::Digest;
    use cognivium_resource_governor::IoContext;
    #[test]
    fn restore_publication_never_replaces_a_racing_empty_directory() {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source");
        let target = root.path().join("target");
        let limits = BackupLimits::default();
        let io = BackupIo::shared(crate::default_governor().unwrap(), IoContext::bulk());
        let mut plan = BackupPlan::new(limits.clone()).unwrap();
        for (key, file) in [("FORMAT", "input"), ("wal/CURRENT", "input-wal")] {
            let path = root.path().join(file);
            fs::write(&path, b"payload").unwrap();
            plan.add(
                key.into(),
                BackupSource {
                    source: path,
                    bytes: 7,
                    expected_digest: Some(Digest::blake3(b"payload")),
                },
            )
            .unwrap();
        }
        publish(plan, &source, 41, 1234, |_| Ok(())).unwrap();
        let stage = StagedRestore::copy(&source, &target, &limits, &io).unwrap();
        assert!(!target.exists());
        assert!(!stage.path().join(MANIFEST).exists());
        let scratch = stage.path().parent().unwrap().to_owned();
        fs::create_dir(&target).unwrap();
        assert!(stage.publish(&io).is_err());
        assert_eq!(fs::read_dir(&target).unwrap().count(), 0);
        assert!(!scratch.exists());
        assert_eq!(verify(&source, &limits).unwrap().commit_seq, 41);
    }
}
