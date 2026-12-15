//! Root format, identity and private capabilities checked before owner handoff.
use super::*;
use cognivium_common::database_format::{CURRENT_ENCRYPTED_ROOT, EncryptedRootFormat};

// WAL manifest v3 is already used by plaintext retention anchors. Reserve v4
// for encrypted WAL; an old writer rejects it before touching segment data.
const ENCRYPTED_FORMAT: &[u8] = CURRENT_ENCRYPTED_ROOT;
const DATABASE_ID_FILE: &str = "DATABASE_ID";
const DATABASE_ID_MAGIC: &[u8; 8] = b"CGVDBID1";

fn identity_bytes(expected_id: [u8; 16]) -> Result<[u8; 24]> {
    if expected_id == [0; 16] {
        return Err(Error::InvalidInput(
            "encrypted database ID must be nonzero".into(),
        ));
    }
    let mut bytes = [0_u8; 24];
    bytes[..8].copy_from_slice(DATABASE_ID_MAGIC);
    bytes[8..].copy_from_slice(&expected_id);
    Ok(bytes)
}

/// Publish the incompatible format marker before the identity, and before an
/// encrypted WAL object can be created. The caller holds the database root lock
/// and has proved the directory contains no WAL or other database state.
pub(super) fn provision_before_wal(
    path: &Path,
    expected_id: [u8; 16],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let expected = identity_bytes(expected_id)?;
    let has_format = format_present(path)?;
    for entry in fs::read_dir(path)? {
        let name = entry?.file_name();
        if name != "LOCK" && name != "FORMAT" && (name != DATABASE_ID_FILE || !has_format) {
            return Err(Error::IncompatibleFormat(
                "encrypted root contains state before WAL initialization".into(),
            ));
        }
    }
    if has_format {
        read_format(path, governor, context)?;
    } else {
        publish_root_file(path, "FORMAT", ENCRYPTED_FORMAT, governor, context)?;
    }
    publish_root_file(path, DATABASE_ID_FILE, &expected, governor, context)?;
    Ok(())
}

/// Compare a persisted identity with an independently trusted deployment ID
/// before any envelope header or KMS unwrap is accepted.
pub(super) fn validate(
    path: &Path,
    expected_id: [u8; 16],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    checked_format(path, expected_id, governor, context).map(|_| ())
}

/// Constructed only by validating the real root marker and independently
/// trusted database identity. It is not a writer lease or an upgrade ticket.
pub(super) struct CheckedEncryptedRootFormat {
    format: EncryptedRootFormat,
}

impl CheckedEncryptedRootFormat {
    pub(super) fn supports_encrypted_retention(&self) -> bool {
        self.format.supports_encrypted_retention()
    }

    pub(super) fn require_record(&self, record: &crate::model::DurableRecord) -> Result<()> {
        if !self.supports_encrypted_retention() {
            require_legacy_record(record)?;
        }
        Ok(())
    }
}

/// Legacy and rootless semantic readers must not silently erase a physical
/// encryption selector. Register and publish are both persistent record owners.
pub(super) fn require_legacy_record(record: &crate::model::DurableRecord) -> Result<()> {
    use crate::model::DurableRecord;
    if let DurableRecord::Integration(integration) = record
        && integration
            .operation
            .requires_encrypted_retention_record_format()
    {
        return Err(Error::IncompatibleFormat(
            "encrypted Retention record requires database root format 3".into(),
        ));
    }
    Ok(())
}

fn read_format(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<EncryptedRootFormat> {
    let bytes = io::read_fixed_file::<50>(&path.join("FORMAT"), governor, context)?;
    EncryptedRootFormat::decode(&bytes).map_err(|error| Error::IncompatibleFormat(error.message))
}

pub(super) fn checked_format(
    path: &Path,
    expected_id: [u8; 16],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<CheckedEncryptedRootFormat> {
    let expected = identity_bytes(expected_id)?;
    let format = read_format(path, governor, context)?;
    io::validate_exact_file(&path.join(DATABASE_ID_FILE), &expected, governor, context)?;
    Ok(CheckedEncryptedRootFormat { format })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BootstrapState {
    /// The WAL directory is absent or empty; the WAL owner still checks it.
    InitializeWal,
    /// Authenticate the selected WAL head and its records before Storage init.
    InitializeStorage,
    /// Authenticate both selected heads and every required persistent owner.
    OpenExisting,
}

/// A head file is only a stage marker. The selected encrypted owner must
/// authenticate it before any subsequent publication or replay.
pub(super) fn classify_after_markers(
    path: &Path,
    expected_id: [u8; 16],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<BootstrapState> {
    validate(path, expected_id, governor, context)?;
    let wal = path.join("wal");
    let base = path.join("base");
    let wal_metadata = optional_metadata(&wal, governor, context)?;
    let base_metadata = optional_metadata(&base, governor, context)?;
    if wal_metadata.is_none() {
        if base_metadata.is_some() {
            return Err(incompatible_bootstrap());
        }
        require_only_root_entries(
            path,
            &["LOCK", "FORMAT", DATABASE_ID_FILE],
            governor,
            context,
        )?;
        return Ok(BootstrapState::InitializeWal);
    }
    if !wal_metadata.is_some_and(|metadata| metadata.file_type().is_dir()) {
        return Err(incompatible_bootstrap());
    }
    let wal_head = optional_metadata(&wal.join("MANIFEST.head"), governor, context)?;
    if wal_head.is_none() {
        if base_metadata.is_some() || !directory_empty(&wal, governor, context)? {
            return Err(incompatible_bootstrap());
        }
        require_only_root_entries(
            path,
            &["LOCK", "FORMAT", DATABASE_ID_FILE, "wal"],
            governor,
            context,
        )?;
        return Ok(BootstrapState::InitializeWal);
    }
    if !wal_head.is_some_and(|metadata| metadata.file_type().is_file()) {
        return Err(incompatible_bootstrap());
    }
    if optional_metadata(&path.join("recovery-encrypted"), governor, context)?
        .is_some_and(|metadata| !metadata.file_type().is_dir())
    {
        return Err(incompatible_bootstrap());
    }
    if base_metadata.is_none() {
        require_only_root_entries(
            path,
            &[
                "LOCK",
                "FORMAT",
                DATABASE_ID_FILE,
                "wal",
                "recovery-encrypted",
                "index-artifacts",
            ],
            governor,
            context,
        )?;
        return Ok(BootstrapState::InitializeStorage);
    }
    if !base_metadata.is_some_and(|metadata| metadata.file_type().is_dir()) {
        return Err(incompatible_bootstrap());
    }
    let base_head = optional_metadata(&base.join("MANIFEST.head"), governor, context)?;
    if base_head.is_none() {
        if !directory_empty(&base, governor, context)? {
            return Err(incompatible_bootstrap());
        }
        require_only_root_entries(
            path,
            &[
                "LOCK",
                "FORMAT",
                DATABASE_ID_FILE,
                "wal",
                "base",
                "recovery-encrypted",
                "index-artifacts",
            ],
            governor,
            context,
        )?;
        return Ok(BootstrapState::InitializeStorage);
    }
    if !base_head.is_some_and(|metadata| metadata.file_type().is_file()) {
        return Err(incompatible_bootstrap());
    }
    Ok(BootstrapState::OpenExisting)
}

fn optional_metadata(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Option<fs::Metadata>> {
    io::metadata(governor, context, || match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    })
}

fn directory_empty(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<bool> {
    io::metadata(governor, context, || {
        Ok(fs::read_dir(path)?.next().transpose()?.is_none())
    })
}

pub(super) fn require_only_root_entries(
    path: &Path,
    allowed: &[&str],
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let unknown = io::metadata(governor, context, || {
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let name = entry.file_name();
            if !allowed.iter().any(|candidate| name == *candidate) {
                return Ok(true);
            }
            if name == crate::engine::projection_migration::SCRATCH_DIRECTORY
                && !entry.file_type()?.is_dir()
            {
                return Ok(true);
            }
        }
        Ok(false)
    })?;
    if unknown {
        return Err(incompatible_bootstrap());
    }
    Ok(())
}

fn incompatible_bootstrap() -> Error {
    Error::IncompatibleFormat("encrypted database bootstrap state is incomplete".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::test_tempdir as tempfile;
    use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }

    fn prepared_root() -> (tempfile::TempDir, DeviceIoGovernor) {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("LOCK"), b"").unwrap();
        let governor = governor();
        provision_before_wal(
            root.path(),
            [7; 16],
            &governor,
            IoContext::commit_recovery(),
        )
        .unwrap();
        (root, governor)
    }

    #[test]
    fn bootstrap_classifies_empty_wal_storage_and_existing_without_publishing() {
        let (root, governor) = prepared_root();
        let context = IoContext::commit_recovery();
        let classify = || classify_after_markers(root.path(), [7; 16], &governor, context);
        assert_eq!(classify().unwrap(), BootstrapState::InitializeWal);
        fs::create_dir(root.path().join("wal")).unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::InitializeWal);
        fs::write(root.path().join("wal/MANIFEST.head"), b"unverified").unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::InitializeStorage);
        fs::create_dir(root.path().join("index-artifacts")).unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::InitializeStorage);
        fs::create_dir(root.path().join("recovery-encrypted")).unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::InitializeStorage);
        fs::remove_dir(root.path().join("recovery-encrypted")).unwrap();
        fs::write(root.path().join("recovery-encrypted"), b"not-a-directory").unwrap();
        assert!(classify().is_err());
        fs::remove_file(root.path().join("recovery-encrypted")).unwrap();
        fs::create_dir(root.path().join("base")).unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::InitializeStorage);
        fs::write(root.path().join("base/MANIFEST.head"), b"unverified").unwrap();
        assert_eq!(classify().unwrap(), BootstrapState::OpenExisting);
    }

    #[test]
    fn bootstrap_rejects_partial_or_out_of_order_namespaces() {
        let context = IoContext::commit_recovery();
        let (root, governor) = prepared_root();
        fs::create_dir(root.path().join("index-artifacts")).unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());

        let (root, governor) = prepared_root();
        fs::create_dir(root.path().join("base")).unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());

        let (root, governor) = prepared_root();
        fs::create_dir(root.path().join("wal")).unwrap();
        fs::write(root.path().join("wal/unfinished"), b"partial").unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());

        let (root, governor) = prepared_root();
        fs::create_dir(root.path().join("wal")).unwrap();
        fs::create_dir(root.path().join("wal/MANIFEST.head")).unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());

        let (root, governor) = prepared_root();
        fs::create_dir(root.path().join("wal")).unwrap();
        fs::write(root.path().join("wal/MANIFEST.head"), b"unverified").unwrap();
        fs::create_dir(root.path().join("base")).unwrap();
        fs::write(root.path().join("base/unfinished"), b"partial").unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());

        let (root, governor) = prepared_root();
        fs::write(root.path().join("foreign"), b"state").unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn bootstrap_rejects_linked_heads_and_wrong_trusted_identity() {
        use std::os::unix::fs::symlink;

        let (root, governor) = prepared_root();
        let context = IoContext::commit_recovery();
        assert!(classify_after_markers(root.path(), [8; 16], &governor, context).is_err());
        fs::create_dir(root.path().join("wal")).unwrap();
        symlink(
            root.path().join("FORMAT"),
            root.path().join("wal/MANIFEST.head"),
        )
        .unwrap();
        assert!(classify_after_markers(root.path(), [7; 16], &governor, context).is_err());
        assert_eq!(
            fs::read(root.path().join("FORMAT")).unwrap(),
            ENCRYPTED_FORMAT
        );
    }

    #[test]
    fn marker_is_first_and_old_writer_refuses_it_before_wal_open() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("LOCK"), b"").unwrap();
        let governor = governor();
        let context = IoContext::commit_recovery();
        let expected = [7; 16];
        provision_before_wal(root.path(), expected, &governor, context).unwrap();
        validate(root.path(), expected, &governor, context).unwrap();
        assert_eq!(
            fs::read(root.path().join("FORMAT")).unwrap(),
            b"cogniviumdb\nformat=3\nwal=4\nencryption=aes-256-gcm\n"
        );
        assert!(!root.path().join("wal").exists());
        assert!(matches!(
            validate_format(root.path(), &governor, context),
            Err(Error::IncompatibleFormat(_))
        ));
        assert!(Database::open(DatabaseConfig::new(root.path())).is_err());
        assert!(!root.path().join("wal").exists());
        assert!(matches!(
            validate(root.path(), [8; 16], &governor, context),
            Err(Error::IncompatibleFormat(_))
        ));
    }

    #[test]
    fn marker_only_crash_retries_without_changing_identity() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("LOCK"), b"").unwrap();
        fs::write(root.path().join("FORMAT"), ENCRYPTED_FORMAT).unwrap();
        let governor = governor();
        let context = IoContext::commit_recovery();
        assert!(validate(root.path(), [7; 16], &governor, context).is_err());
        provision_before_wal(root.path(), [7; 16], &governor, context).unwrap();
        provision_before_wal(root.path(), [7; 16], &governor, context).unwrap();
        assert!(matches!(
            provision_before_wal(root.path(), [8; 16], &governor, context),
            Err(Error::IncompatibleFormat(_))
        ));
        validate(root.path(), [7; 16], &governor, context).unwrap();
    }

    #[test]
    fn foreign_state_and_orphan_identity_do_not_publish_format() {
        let governor = governor();
        let context = IoContext::commit_recovery();
        for name in ["CURRENT", "DATABASE_ID", "wal"] {
            let root = tempfile::tempdir().unwrap();
            fs::write(root.path().join(name), b"foreign").unwrap();
            assert!(matches!(
                provision_before_wal(root.path(), [7; 16], &governor, context),
                Err(Error::IncompatibleFormat(_))
            ));
            assert!(!root.path().join("FORMAT").exists());
        }
        let root = tempfile::tempdir().unwrap();
        assert!(matches!(
            provision_before_wal(root.path(), [0; 16], &governor, context),
            Err(Error::InvalidInput(_))
        ));
        assert!(!root.path().join("FORMAT").exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_identity_is_rejected_without_following_it() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().join("identity");
        fs::write(&target, identity_bytes([7; 16]).unwrap()).unwrap();
        fs::write(root.path().join("FORMAT"), ENCRYPTED_FORMAT).unwrap();
        symlink(&target, root.path().join(DATABASE_ID_FILE)).unwrap();
        let governor = governor();
        let context = IoContext::commit_recovery();
        assert!(matches!(
            validate(root.path(), [7; 16], &governor, context),
            Err(Error::IncompatibleFormat(_))
        ));
        assert!(matches!(
            provision_before_wal(root.path(), [7; 16], &governor, context),
            Err(Error::IncompatibleFormat(_))
        ));
        assert_eq!(fs::read(target).unwrap(), identity_bytes([7; 16]).unwrap());
    }
}
