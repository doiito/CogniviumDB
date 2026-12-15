use crate::{
    BackupLimits, BackupManifest, EncryptedReplicationBackup, MANIFEST, corrupt, io_error, limit,
    paths,
};
use cognivium_common::{Digest, Result, stream_io::blake3_read_exact};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, stream_io::GovernedReader};
use serde::Serialize;
use std::{collections::BTreeSet, fs, io::Read, path::Path};

#[derive(Debug, Serialize)]
pub struct BackupVerification {
    pub valid: bool,
    pub scope: &'static str,
    pub commit_seq: u64,
    pub files: usize,
    pub bytes: u64,
    pub manifest_digest: Digest,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hook_trust_snapshot_digest: Option<Digest>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encrypted_replication: Option<EncryptedReplicationBackup>,
}

/// File integrity only; never opens, repairs, syncs or writes the database.
pub fn verify(directory: &Path, limits: &BackupLimits) -> Result<BackupVerification> {
    verify_with_governor(
        directory,
        limits,
        &crate::default_governor()?,
        IoContext::maintenance(),
    )
}

pub fn verify_with_governor(
    directory: &Path,
    limits: &BackupLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<BackupVerification> {
    verify_with_manifest_and_governor(directory, limits, governor, context)
        .map(|(_, verification)| verification)
}

pub fn verify_with_manifest_and_governor(
    directory: &Path,
    limits: &BackupLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<(BackupManifest, BackupVerification)> {
    limits.validate()?;
    paths::directory_chain(directory)?;
    let file = paths::regular(&directory.join(MANIFEST))?;
    let length = file.metadata().map_err(io_error)?.len();
    if length == 0 || length > limits.max_manifest_bytes as u64 {
        return Err(limit("backup manifest byte limit"));
    }
    let mut bytes = Vec::with_capacity(length as usize);
    GovernedReader::new(file, governor.clone(), context)
        .take(limits.max_manifest_bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() != length as usize {
        return Err(corrupt("backup manifest length changed"));
    }
    let manifest_digest = Digest::blake3(&bytes);
    let (manifest, total) = BackupManifest::parse_metadata(&bytes, limits)?;
    verify_files(directory, &manifest, limits, governor, context, true)?;
    let verification = BackupVerification {
        valid: true,
        scope: "file-integrity",
        commit_seq: manifest.commit_seq,
        files: manifest.files.len(),
        bytes: total,
        manifest_digest,
        hook_trust_snapshot_digest: manifest.hook_trust_snapshot_digest.clone(),
        encrypted_replication: manifest.encrypted_replication.clone(),
    };
    Ok((manifest, verification))
}

/// Verify an unpublished database staging tree against a separately trusted
/// backup manifest. Rejects both a backup manifest and any lock file in the
/// staging tree; no file is created or modified.
pub fn verify_files_without_manifest_with_governor(
    directory: &Path,
    manifest: &BackupManifest,
    limits: &BackupLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    manifest.validate(limits)?;
    paths::directory_chain(directory)?;
    verify_files(directory, manifest, limits, governor, context, false)
}

fn verify_files(
    directory: &Path,
    manifest: &BackupManifest,
    limits: &BackupLimits,
    governor: &DeviceIoGovernor,
    context: IoContext,
    on_disk_manifest: bool,
) -> Result<()> {
    let mut pending = vec![(directory.to_path_buf(), 0_usize)];
    let mut actual = BTreeSet::new();
    let mut entries = 0_usize;
    while let Some((parent, depth)) = pending.pop() {
        for entry in fs::read_dir(parent).map_err(io_error)? {
            let entry = entry.map_err(io_error)?;
            entries += 1;
            if entries > limits.max_directory_entries || depth + 1 > limits.max_depth {
                return Err(limit("backup tree budget"));
            }
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path).map_err(io_error)?;
            if metadata.file_type().is_symlink() {
                return Err(corrupt("symbolic link in backup"));
            }
            let relative = path
                .strip_prefix(directory)
                .map_err(|e| corrupt(e.to_string()))?
                .to_str()
                .ok_or_else(|| corrupt("non UTF-8 backup path"))?
                .to_owned();
            if relative.len() > limits.max_path_bytes {
                return Err(limit("backup path limit"));
            }
            if metadata.is_dir() {
                pending.push((path, depth + 1));
            } else if metadata.is_file() {
                if relative == MANIFEST {
                    if on_disk_manifest {
                        continue;
                    }
                    return Err(corrupt("backup manifest in unpublished staging"));
                }
                if on_disk_manifest && relative == "LOCK" && metadata.len() <= 32 {
                    let mut lock = Vec::new();
                    GovernedReader::new(paths::regular(&path)?, governor.clone(), context)
                        .take(33)
                        .read_to_end(&mut lock)
                        .map_err(io_error)?;
                    if lock.len() <= 32 && lock.iter().all(|b| b.is_ascii_digit() || *b == b'\n') {
                        continue;
                    }
                }
                if !manifest.files.contains_key(&relative) {
                    return Err(corrupt("unlisted backup file"));
                }
                actual.insert(relative);
            } else {
                return Err(corrupt("special file in backup"));
            }
        }
    }
    if actual.len() != manifest.files.len() {
        return Err(corrupt("backup files are missing"));
    }
    for (name, expected) in &manifest.files {
        let mut file = paths::regular(&directory.join(name))?;
        if file.metadata().map_err(io_error)?.len() != expected.bytes {
            return Err(corrupt("backup file length mismatch"));
        }
        let mut reader = GovernedReader::new(&mut file, governor.clone(), context);
        if blake3_read_exact(&mut reader, expected.bytes)
            .map_err(io_error)?
            .value
            != expected.blake3
        {
            return Err(corrupt("backup file digest mismatch"));
        }
    }
    Ok(())
}
