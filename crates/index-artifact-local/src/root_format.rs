//! Namespace format fence between plaintext and envelope-encrypted artifacts.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{error, io};

pub(crate) const FILE: &str = "FORMAT";
pub(crate) const ENCRYPTED_BYTES: &[u8] =
    b"cognivium-index-artifacts\nformat=1\nencryption=aes-256-gcm\n";

#[derive(Clone, Copy)]
pub(crate) enum NamespaceFormat {
    Plaintext,
    Encrypted,
}

pub(crate) fn validate(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    expected: NamespaceFormat,
) -> Result<()> {
    let marker = optional_metadata(&root.join(FILE), governor, context)?;
    match (expected, marker) {
        (NamespaceFormat::Plaintext, None) => Ok(()),
        (NamespaceFormat::Plaintext, Some(_)) => Err(incompatible(
            "plaintext artifact owner cannot open an encrypted namespace",
        )),
        (NamespaceFormat::Encrypted, None) => Err(incompatible(
            "encrypted artifact namespace marker is missing",
        )),
        (NamespaceFormat::Encrypted, Some(observed)) => {
            if observed.file_type().is_symlink()
                || !observed.file_type().is_file()
                || observed.len() != ENCRYPTED_BYTES.len() as u64
            {
                return Err(incompatible(
                    "encrypted artifact namespace marker type or length differs",
                ));
            }
            let mut bytes = [0_u8; ENCRYPTED_BYTES.len()];
            io::read_exact_regular(&root.join(FILE), &observed, &mut bytes, governor, context)
                .map_err(|value| {
                    if value.retryable || value.code == "ARTIFACT_IO" {
                        value
                    } else {
                        incompatible("encrypted artifact namespace marker identity differs")
                    }
                })?;
            if bytes != ENCRYPTED_BYTES {
                return Err(incompatible(
                    "encrypted artifact namespace marker bytes differ",
                ));
            }
            Ok(())
        }
    }
}

pub(crate) fn initialize_encrypted(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let root_metadata = optional_metadata(root, governor, context)?;
    match root_metadata {
        None => {
            io::metadata(governor, context, || fs::create_dir(root))?;
            let parent = root.parent().ok_or_else(|| {
                error(
                    "INVALID_ARTIFACT_PATH",
                    "encrypted artifact root has no parent directory",
                )
            })?;
            io::sync_directory(parent, governor, context)?;
        }
        Some(metadata) if metadata.file_type().is_dir() && !metadata.file_type().is_symlink() => {}
        Some(_) => {
            return Err(incompatible(
                "encrypted artifact namespace root is not a real directory",
            ));
        }
    }
    if optional_metadata(&root.join(FILE), governor, context)?.is_some() {
        return validate(root, governor, context, NamespaceFormat::Encrypted);
    }
    let empty = io::metadata_result(governor, context, || {
        let mut entries = fs::read_dir(root).map_err(crate::io_error)?;
        match entries.next() {
            None => Ok(true),
            Some(Ok(_)) => Ok(false),
            Some(Err(value)) => Err(crate::io_error(value)),
        }
    })?;
    if !empty {
        return Err(incompatible(
            "unmarked artifact namespace is not empty and cannot become encrypted",
        ));
    }
    io::write_new_synced(&root.join(FILE), ENCRYPTED_BYTES, governor, context)?;
    io::sync_directory(root, governor, context)?;
    validate(root, governor, context, NamespaceFormat::Encrypted)
}

fn optional_metadata(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Option<fs::Metadata>> {
    io::metadata(governor, context, || match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(value) if value.kind() == ErrorKind::NotFound => Ok(None),
        Err(value) => Err(value),
    })
}

fn incompatible(message: &'static str) -> StableError {
    error("INCOMPATIBLE_FORMAT", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_resource_governor::IoGovernorConfig;

    fn governor() -> DeviceIoGovernor {
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
    }

    #[test]
    fn encrypted_marker_precedes_members_and_fences_plaintext_owner() {
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("index-artifacts");
        let governor = governor();
        initialize_encrypted(&root, &governor, IoContext::maintenance()).unwrap();
        assert_eq!(fs::read(root.join(FILE)).unwrap(), ENCRYPTED_BYTES);
        validate(
            &root,
            &governor,
            IoContext::maintenance(),
            NamespaceFormat::Encrypted,
        )
        .unwrap();
        assert_eq!(
            validate(
                &root,
                &governor,
                IoContext::maintenance(),
                NamespaceFormat::Plaintext,
            )
            .unwrap_err()
            .code,
            "INCOMPATIBLE_FORMAT"
        );

        let precreated_empty = parent.path().join("precreated-empty");
        fs::create_dir(&precreated_empty).unwrap();
        initialize_encrypted(&precreated_empty, &governor, IoContext::maintenance()).unwrap();
        assert_eq!(
            fs::read(precreated_empty.join(FILE)).unwrap(),
            ENCRYPTED_BYTES
        );
    }

    #[test]
    fn encrypted_initialization_rejects_nonempty_plaintext_and_bad_marker() {
        let parent = tempfile::tempdir().unwrap();
        let plaintext = parent.path().join("plaintext");
        fs::create_dir(&plaintext).unwrap();
        fs::create_dir(plaintext.join("generations")).unwrap();
        assert_eq!(
            initialize_encrypted(&plaintext, &governor(), IoContext::maintenance())
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert!(!plaintext.join(FILE).exists());

        let damaged = parent.path().join("damaged");
        fs::create_dir(&damaged).unwrap();
        fs::write(damaged.join(FILE), b"partial").unwrap();
        let original = fs::read(damaged.join(FILE)).unwrap();
        assert_eq!(
            initialize_encrypted(&damaged, &governor(), IoContext::maintenance())
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert_eq!(fs::read(damaged.join(FILE)).unwrap(), original);
    }

    #[cfg(unix)]
    #[test]
    fn encrypted_initialization_rejects_marker_symlink_without_touching_target() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("linked");
        let target = parent.path().join("target");
        fs::create_dir(&root).unwrap();
        fs::write(&target, ENCRYPTED_BYTES).unwrap();
        symlink(&target, root.join(FILE)).unwrap();
        assert_eq!(
            initialize_encrypted(&root, &governor(), IoContext::maintenance())
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert_eq!(fs::read(target).unwrap(), ENCRYPTED_BYTES);
    }
}
