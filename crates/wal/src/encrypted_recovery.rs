//! Authenticated WAL v4 recovery handoff. The caller holds the database root
//! lock and only stages callback records until this entire visit succeeds.

use std::{fs, path::Path};

use cognivium_common::{Deadline, Result, StableError};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{
    RecoveredFrame, WalCommitRange, WalConfig, WalRecoveryMemory,
    deadline_io::WalIo,
    encrypted_manifest::EncryptedManifest,
    encrypted_manifest_files::EncryptedManifestFiles,
    encrypted_root_policy::TrustedEncryptedRoot,
    encrypted_segment_files::{
        CurrentSegmentWriter, EncryptedRangeVisitSummary, EncryptedSegmentFiles,
        RecoveryVisitSummary, RestartCoverage,
    },
    faults::Hooks,
};

pub(crate) struct VerifiedEncryptedRecovery {
    pub manifest: EncryptedManifest,
    pub summary: RecoveryVisitSummary,
}

pub(crate) struct RestartedEncryptedWal {
    pub current: CurrentSegmentWriter,
    pub manifest: EncryptedManifest,
    pub coverage: RestartCoverage,
}

#[derive(Clone, Copy)]
pub(crate) struct EncryptedRecoveryResources<'a> {
    pub config: &'a WalConfig,
    pub governor: &'a DeviceIoGovernor,
    pub memory: &'a WalRecoveryMemory,
    pub provider: &'a dyn KeyProvider,
    pub root: TrustedEncryptedRoot<'a>,
}

/// The returned summary is valid only after every selected manifest, segment,
/// record, and witness has been checked. A failing visit invalidates all staged
/// callback state; it must not be published or exposed to readers.
pub(crate) fn visit_writable(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'_>,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<VerifiedEncryptedRecovery> {
    let (_, segments, manifest) = open_owners(database_dir, resources)?;
    let summary = segments.visit_recovered_writable(&manifest, &mut visitor)?;
    Ok(VerifiedEncryptedRecovery { manifest, summary })
}

/// Strict second pass after writable restart: no incomplete current tail is
/// accepted. The caller must discard staged callback state on any error.
pub(crate) fn visit_strict(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'_>,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<VerifiedEncryptedRecovery> {
    let (_, segments, manifest) = open_owners(database_dir, resources)?;
    let summary = segments.visit_recovered(&manifest, &mut visitor)?;
    Ok(VerifiedEncryptedRecovery { manifest, summary })
}

/// Authenticate the selected on-disk manifest and only the segments needed
/// for one exact post-retention range. The caller keeps its runtime owner
/// frozen and must discard callback state on every failure.
pub(crate) fn visit_range_strict(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'_>,
    expected_manifest: &EncryptedManifest,
    expected_head: u64,
    range: WalCommitRange,
    deadline: Deadline,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<EncryptedRangeVisitSummary> {
    let (_, segments, manifest) =
        open_owners_with_deadline(database_dir, resources, Some(deadline))?;
    if manifest != *expected_manifest {
        return Err(crate::model::corrupt(
            "encrypted WAL range manifest changed during frozen read",
        ));
    }
    segments.visit_range(&manifest, expected_head, range, &mut visitor)
}

/// Strict physical backup validation also binds every sealed witness prefix.
pub(crate) fn visit_backup_strict(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'_>,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<VerifiedEncryptedRecovery> {
    let (_, segments, manifest) = open_owners(database_dir, resources)?;
    let summary = segments.visit_backup_recovered(&manifest, &mut visitor)?;
    Ok(VerifiedEncryptedRecovery { manifest, summary })
}

/// A successful return has retired the old sealer and durably published a new
/// current segment. Callback state remains private to the caller until then.
pub(crate) fn restart_writable(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'_>,
    hooks: &Hooks,
    mut visitor: impl FnMut(RecoveredFrame) -> Result<()>,
) -> Result<RestartedEncryptedWal> {
    let (mut manifests, segments, manifest) = open_owners(database_dir, resources)?;
    let staged = segments.visit_recovered_writable(&manifest, &mut visitor)?;
    let (current, manifest, coverage) =
        segments.restart_writable(&manifest, &mut manifests, staged, hooks)?;
    Ok(RestartedEncryptedWal {
        current,
        manifest,
        coverage,
    })
}

fn open_owners<'a>(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'a>,
) -> Result<(
    EncryptedManifestFiles<'a>,
    EncryptedSegmentFiles<'a>,
    EncryptedManifest,
)> {
    open_owners_with_deadline(database_dir, resources, None)
}

fn open_owners_with_deadline<'a>(
    database_dir: &Path,
    resources: EncryptedRecoveryResources<'a>,
    deadline: Option<Deadline>,
) -> Result<(
    EncryptedManifestFiles<'a>,
    EncryptedSegmentFiles<'a>,
    EncryptedManifest,
)> {
    let EncryptedRecoveryResources {
        config,
        governor,
        memory,
        provider,
        root,
    } = resources;
    match deadline {
        Some(deadline) => root.validate_disk_until(database_dir, governor, deadline)?,
        None => root.validate_disk(database_dir, governor)?,
    }
    let directory = database_dir.join("wal");
    let io = WalIo::with_optional_deadline(governor, IoContext::commit_recovery(), deadline);
    let metadata = io.metadata_result(|| {
        fs::symlink_metadata(&directory).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                missing_wal_directory()
            } else {
                crate::model::io_error(error)
            }
        })
    })?;
    if !metadata.file_type().is_dir() {
        return Err(missing_wal_directory());
    }
    let (manifests, manifest) = EncryptedManifestFiles::reopen_with_deadline(
        &directory, config, governor, memory, provider, root, deadline,
    )?;
    let segments = EncryptedSegmentFiles::new_with_deadline(
        &directory, config, governor, memory, provider, root, deadline,
    )?;
    Ok((manifests, segments, manifest))
}

fn missing_wal_directory() -> StableError {
    StableError::new(
        "INCOMPATIBLE_FORMAT",
        "encrypted WAL directory is missing or invalid",
    )
}
