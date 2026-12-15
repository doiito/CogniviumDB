//! Independently trusted Storage encryption root and bounded KMS key policy.
//! The caller also holds the database root lock for the owner lifetime.

use std::io::ErrorKind;
use std::path::Path;

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{
    Header, KeyError, KeyProvider, KeyProviderError, MAX_KEY_ID_BYTES, ObjectIdentity, Opener,
    new_opener_for,
};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_columnar::ByteSource;

use crate::{file_source::FileByteSource, metadata_io};

const DATABASE_ID_MAGIC: &[u8; 8] = b"CGVDBID1";
pub(crate) const MAX_HISTORICAL_KEY_IDS: usize = 16;

#[derive(Clone, Copy)]
pub struct TrustedEncryptedRoot<'a> {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub active_key_id: &'a str,
    pub historical_key_ids: &'a [&'a str],
}

impl std::fmt::Debug for TrustedEncryptedRoot<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TrustedEncryptedRoot")
            .finish_non_exhaustive()
    }
}

impl<'a> TrustedEncryptedRoot<'a> {
    pub(crate) fn validate(self) -> Result<()> {
        if self.database_id == [0; 16]
            || !valid_key(self.active_key_id)
            || self.historical_key_ids.len() > MAX_HISTORICAL_KEY_IDS
        {
            return Err(corrupt());
        }
        for (index, key) in self.historical_key_ids.iter().enumerate() {
            if !valid_key(key)
                || *key == self.active_key_id
                || self.historical_key_ids[..index].contains(key)
            {
                return Err(corrupt());
            }
        }
        Ok(())
    }

    pub(crate) fn allowed_keys(self) -> Result<Vec<&'a str>> {
        self.validate()?;
        let mut keys = Vec::new();
        keys.try_reserve_exact(1 + self.historical_key_ids.len())
            .map_err(|_| {
                StableError::new("MEMORY_ALLOCATION_FAILED", "key policy allocation failed")
            })?;
        keys.push(self.active_key_id);
        keys.extend_from_slice(self.historical_key_ids);
        Ok(keys)
    }

    pub(crate) fn allows_key(self, key: &str) -> bool {
        key == self.active_key_id || self.historical_key_ids.contains(&key)
    }

    pub(crate) fn validate_disk(
        self,
        database_dir: &Path,
        governor: &DeviceIoGovernor,
    ) -> Result<()> {
        self.validate()?;
        let format = read_exact_root_file::<50>(&database_dir.join("FORMAT"), governor)?;
        cognivium_common::database_format::EncryptedRootFormat::decode(&format)?;
        let mut expected = [0_u8; 24];
        expected[..8].copy_from_slice(DATABASE_ID_MAGIC);
        expected[8..].copy_from_slice(&self.database_id);
        if read_exact_root_file::<24>(&database_dir.join("DATABASE_ID"), governor)? != expected {
            return Err(incompatible());
        }
        Ok(())
    }

    /// Compare identity and policy before invoking the KMS decrypt operation.
    pub(crate) fn opener_for_header(
        self,
        provider: &dyn KeyProvider,
        expected: ObjectIdentity,
        header: &[u8],
    ) -> Result<Opener> {
        self.validate()?;
        let parsed = Header::decode_for(header, expected).map_err(|_| corrupt())?;
        if !self.allows_key(parsed.key_id()) {
            return Err(corrupt());
        }
        new_opener_for(provider, parsed.key_id(), expected, header).map_err(key_error)
    }
}

fn read_exact_root_file<const N: usize>(
    path: &Path,
    governor: &DeviceIoGovernor,
) -> Result<[u8; N]> {
    let context = cognivium_resource_governor::current_io_context();
    let metadata = metadata_io::optional_symlink_metadata(path, governor, context)?
        .ok_or_else(incompatible)?;
    if !metadata.file_type().is_file() || metadata.len() != N as u64 {
        return Err(incompatible());
    }
    let source = FileByteSource::open(path, governor.clone())?;
    if source.len() != N as u64 {
        return Err(incompatible());
    }
    let mut bytes = [0_u8; N];
    source
        .read_exact_at(0, &mut bytes)
        .map_err(|error| match error.kind() {
            ErrorKind::WouldBlock | ErrorKind::TimedOut => StableError {
                code: "IO_ADMISSION_TIMEOUT".into(),
                message: "encrypted Storage root read not admitted".into(),
                retryable: true,
            },
            ErrorKind::UnexpectedEof => incompatible(),
            _ => StableError::new("IO_ERROR", "encrypted Storage root read failed"),
        })?;
    Ok(bytes)
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY_ID_BYTES
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn key_error(error: KeyError) -> StableError {
    match error {
        KeyError::Provider(KeyProviderError::Unavailable) => StableError {
            code: "STORAGE_ENCRYPTION_RETRY".into(),
            message: "encrypted Storage key provider unavailable".into(),
            retryable: true,
        },
        KeyError::Provider(KeyProviderError::AccessDenied) => {
            StableError::new("STORAGE_KEY_DENIED", "encrypted Storage key access denied")
        }
        _ => StableError::new(
            "STORAGE_ENCRYPTION_ERROR",
            "encrypted Storage key operation failed",
        ),
    }
}

fn corrupt() -> StableError {
    StableError::new(
        "STORAGE_CORRUPT",
        "encrypted Storage root key policy is invalid",
    )
}

fn incompatible() -> StableError {
    StableError::new(
        "INCOMPATIBLE_FORMAT",
        "encrypted Storage root marker differs",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::database_format::{ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3};
    use cognivium_resource_governor::IoGovernorConfig;

    #[test]
    fn both_root_versions_require_original_database_identity() {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        for format in [ENCRYPTED_ROOT_V2, ENCRYPTED_ROOT_V3] {
            let root = tempfile::tempdir().unwrap();
            std::fs::write(root.path().join("FORMAT"), format).unwrap();
            let mut identity = [0; 24];
            identity[..8].copy_from_slice(DATABASE_ID_MAGIC);
            identity[8..].copy_from_slice(&[7; 16]);
            std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
            let trusted = TrustedEncryptedRoot {
                database_id: [7; 16],
                security_domain: [8; 16],
                active_key_id: "key",
                historical_key_ids: &[],
            };
            trusted.validate_disk(root.path(), &governor).unwrap();
            identity[23] ^= 1;
            std::fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
            assert_eq!(
                trusted
                    .validate_disk(root.path(), &governor)
                    .unwrap_err()
                    .code,
                "INCOMPATIBLE_FORMAT"
            );
        }
    }
}
