//! Stop the plaintext Storage owner before it can write into an encrypted root.
//! The encrypted profile will have its own checked-root constructor.

use std::io::ErrorKind;
use std::path::Path;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::{DeviceIoGovernor, current_io_context};
use cognivium_storage_columnar::ByteSource;

use crate::{file_source::FileByteSource, metadata_io};

const PLAIN_FORMAT: &[u8] = b"cogniviumdb\nformat=1\nwal=1\n";

pub(crate) fn require_plaintext_root(
    database_dir: &Path,
    governor: &DeviceIoGovernor,
) -> Result<()> {
    let context = current_io_context();
    let format = database_dir.join("FORMAT");
    if let Some(metadata) = metadata_io::optional_symlink_metadata(&format, governor, context)? {
        if !metadata.file_type().is_file() || metadata.len() != PLAIN_FORMAT.len() as u64 {
            return Err(incompatible());
        }
        let source = FileByteSource::open(&format, governor.clone())?;
        if source.len() != PLAIN_FORMAT.len() as u64 {
            return Err(incompatible());
        }
        let mut bytes = [0_u8; PLAIN_FORMAT.len()];
        source.read_exact_at(0, &mut bytes).map_err(read_error)?;
        if bytes.as_slice() != PLAIN_FORMAT {
            return Err(incompatible());
        }
    }
    // A crash between encrypted identity and format publication must not
    // silently turn the directory into a plaintext Storage root.
    for name in [
        "DATABASE_ID",
        "MANIFEST.head",
        "MANIFEST-0.enc",
        "MANIFEST-1.enc",
    ] {
        if metadata_io::optional_symlink_metadata(&database_dir.join(name), governor, context)?
            .is_some()
        {
            return Err(incompatible());
        }
    }
    let base = database_dir.join("base");
    if metadata_io::optional_symlink_metadata(&base, governor, context)?
        .is_some_and(|metadata| metadata.file_type().is_dir())
    {
        for name in ["MANIFEST.head", "MANIFEST-0.enc", "MANIFEST-1.enc"] {
            if metadata_io::optional_symlink_metadata(&base.join(name), governor, context)?
                .is_some()
            {
                return Err(incompatible());
            }
        }
    }
    Ok(())
}

fn incompatible() -> StableError {
    StableError::new(
        "INCOMPATIBLE_FORMAT",
        "plaintext storage cannot open encrypted database state",
    )
}

fn read_error(error: std::io::Error) -> StableError {
    match error.kind() {
        ErrorKind::TimedOut | ErrorKind::WouldBlock => StableError {
            code: "IO_ADMISSION_TIMEOUT".into(),
            message: "storage root format read was not admitted".into(),
            retryable: true,
        },
        ErrorKind::UnexpectedEof => incompatible(),
        _ => StableError::new("IO_ERROR", "storage root format read failed"),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::{LocalStorage, LocalStorageConfig};

    #[test]
    fn plaintext_storage_rejects_encrypted_root_before_creating_base() {
        for marker in ["FORMAT", "DATABASE_ID", "MANIFEST.head", "MANIFEST-0.enc"] {
            let root = tempfile::tempdir().unwrap();
            let bytes = if marker == "FORMAT" {
                b"cogniviumdb\nformat=2\nwal=4\nencryption=aes-256-gcm\n".as_slice()
            } else {
                b"marker".as_slice()
            };
            fs::write(root.path().join(marker), bytes).unwrap();
            let error = LocalStorage::open(root.path()).unwrap_err();
            assert_eq!(error.code, "INCOMPATIBLE_FORMAT", "{marker}");
            assert!(!root.path().join("base").exists(), "{marker}");
        }
    }

    #[test]
    fn plaintext_storage_rejects_encrypted_base_manifest_without_rewriting_it() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("base")).unwrap();
        let head = root.path().join("base/MANIFEST.head");
        fs::write(&head, b"encrypted").unwrap();
        let error = LocalStorage::open(root.path()).unwrap_err();
        assert_eq!(error.code, "INCOMPATIBLE_FORMAT");
        assert_eq!(fs::read(head).unwrap(), b"encrypted");
    }

    #[test]
    fn plaintext_root_format_is_accepted() {
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("FORMAT"), PLAIN_FORMAT).unwrap();
        let storage = LocalStorage::open_with_config(root.path(), LocalStorageConfig::default());
        assert!(storage.is_ok());
    }
}
