//! Independent Rust preflight: no model loading and no directory mutations.
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use cognivium_backup_local::{BackupLimits, BackupManifest, MANIFEST};
use serde::Serialize;

use super::evidence_io::{self, Result};
use super::provenance::Roots;

pub(super) const MINIMUM_FREE: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Debug, Serialize)]
pub(super) struct RootEvidence {
    role: &'static str,
    path: std::path::PathBuf,
    device: u64,
    inode: u64,
    filesystem: String,
    available_start_bytes: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct RootAdmission {
    roots: Vec<RootEvidence>,
}

impl RootAdmission {
    pub fn new(roots: &Roots, run_root: &Path) -> Result<Self> {
        if run_root.parent() != Some(roots.reports.as_path()) {
            return Err("SPARSE_PAIR_REPORT_ROOT");
        }
        let mut admitted = Vec::new();
        for (role, path, persistent) in [
            ("assets", roots.assets.as_path(), true),
            ("data", &roots.data, true),
            ("backup", &roots.backup, true),
            ("reports", &roots.reports, true),
            ("target", &roots.target, false),
            ("temporary", &roots.temporary, false),
            ("run", run_root, true),
        ] {
            canonical_directory(path)?;
            if persistent && crate::mounts::is_volatile(path).map_err(|_| "SPARSE_PAIR_ROOT")? {
                return Err("SPARSE_PAIR_VOLATILE");
            }
            let metadata = fs::metadata(path).map_err(|_| "SPARSE_PAIR_ROOT")?;
            let capacity = cognivium_resource_governor::filesystem_available_bytes(path)
                .map_err(|_| "SPARSE_PAIR_CAPACITY")?;
            if capacity < MINIMUM_FREE {
                return Err("SPARSE_PAIR_CAPACITY");
            }
            admitted.push(RootEvidence {
                role,
                path: path.to_owned(),
                device: metadata.dev(),
                inode: metadata.ino(),
                filesystem: crate::mounts::for_path(path)
                    .map_err(|_| "SPARSE_PAIR_ROOT")?
                    .filesystem,
                available_start_bytes: capacity,
            });
        }
        Ok(Self { roots: admitted })
    }

    pub fn check(&self) -> Result<()> {
        for root in &self.roots {
            canonical_directory(&root.path)?;
            let current = fs::metadata(&root.path).map_err(|_| "SPARSE_PAIR_ROOT")?;
            if current.dev() != root.device || current.ino() != root.inode {
                return Err("SPARSE_PAIR_ROOT_IDENTITY");
            }
            if cognivium_resource_governor::filesystem_available_bytes(&root.path)
                .map_err(|_| "SPARSE_PAIR_CAPACITY")?
                < MINIMUM_FREE
            {
                return Err("SPARSE_PAIR_CAPACITY");
            }
        }
        Ok(())
    }
}

pub(super) fn canonical_directory(path: &Path) -> Result<()> {
    let text = path.to_str().ok_or("SPARSE_PAIR_ROOT")?;
    if !path.is_absolute()
        || text.len() > 4096
        || text.bytes().any(|byte| byte.is_ascii_control())
        || fs::canonicalize(path).map_err(|_| "SPARSE_PAIR_ROOT")? != path
        || !path.is_dir()
    {
        return Err("SPARSE_PAIR_ROOT");
    }
    Ok(())
}

#[derive(Debug, Serialize)]
pub(super) struct FrozenBackup {
    #[serde(skip)]
    pub manifest: BackupManifest,
    pub canonical_manifest_digest: [u8; 32],
    pub declared_bytes: u64,
    pub files: usize,
    pub commit_seq: u64,
    pub content_integrity_verified_by_freeze: bool,
}

impl FrozenBackup {
    pub fn read(root: &Path) -> Result<Self> {
        canonical_directory(root)?;
        let limits = BackupLimits::default();
        let bytes = evidence_io::read(&root.join(MANIFEST), limits.max_manifest_bytes)?;
        let (manifest, declared_bytes) = BackupManifest::parse_metadata(&bytes, &limits)
            .map_err(|_| "SPARSE_PAIR_SOURCE_METADATA")?;
        if manifest.commit_seq != 1495 {
            return Err("SPARSE_PAIR_SOURCE_HEAD");
        }
        let canonical = serde_json::to_vec(&manifest).map_err(|_| "SPARSE_PAIR_SOURCE_METADATA")?;
        Ok(Self {
            canonical_manifest_digest: *blake3::hash(&canonical).as_bytes(),
            files: manifest.files.len(),
            commit_seq: manifest.commit_seq,
            manifest,
            declared_bytes,
            content_integrity_verified_by_freeze: false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_observer_rejects_identity_drift_before_capacity_or_model_access() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path();
        let metadata = fs::metadata(path).unwrap();
        let proof = RootAdmission {
            roots: vec![RootEvidence {
                role: "test",
                path: path.to_owned(),
                device: metadata.dev(),
                inode: metadata.ino().wrapping_add(1),
                filesystem: "test".into(),
                available_start_bytes: MINIMUM_FREE,
            }],
        };
        assert_eq!(proof.check().unwrap_err(), "SPARSE_PAIR_ROOT_IDENTITY");
    }

    #[test]
    fn real_entry_never_admits_tmpfs_or_alias_roots() {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path();
        let run = path.join("run");
        fs::create_dir(&run).unwrap();
        let roots = Roots {
            assets: path.into(),
            data: path.into(),
            backup: path.into(),
            reports: path.into(),
            target: path.into(),
            temporary: path.into(),
        };
        assert_eq!(
            RootAdmission::new(&roots, &run).unwrap_err(),
            "SPARSE_PAIR_VOLATILE"
        );
        let alias = path.join("alias");
        std::os::unix::fs::symlink(path, &alias).unwrap();
        assert!(canonical_directory(&alias).is_err());
    }

    #[test]
    fn frozen_source_is_metadata_only_and_has_stable_canonical_identity() {
        let root = tempfile::tempdir().unwrap();
        let manifest = serde_json::json!({"format_version":1,"commit_seq":1495,"created_at":1,
            "files":{"not-created.wal":{"bytes":17,"blake3":"ab".repeat(32)}}});
        fs::write(
            root.path().join(MANIFEST),
            serde_json::to_vec_pretty(&manifest).unwrap(),
        )
        .unwrap();
        let first = FrozenBackup::read(root.path()).unwrap();
        assert!(!first.content_integrity_verified_by_freeze);
        assert_eq!(first.declared_bytes, 17);
        fs::write(
            root.path().join(MANIFEST),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        assert_eq!(
            FrozenBackup::read(root.path())
                .unwrap()
                .canonical_manifest_digest,
            first.canonical_manifest_digest
        );
        // No payload is present: freezing metadata must not pretend to verify it.
        assert!(cognivium_backup_local::verify(root.path(), &BackupLimits::default()).is_err());
        let mut wrong = manifest;
        wrong["commit_seq"] = 1494.into();
        fs::write(
            root.path().join(MANIFEST),
            serde_json::to_vec(&wrong).unwrap(),
        )
        .unwrap();
        assert_eq!(
            FrozenBackup::read(root.path()).unwrap_err(),
            "SPARSE_PAIR_SOURCE_HEAD"
        );
    }
}
