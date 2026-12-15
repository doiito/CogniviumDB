//! Deployment-trusted identity and KMS key policy shared by encrypted WAL owners.
//! Disk headers can select only a key explicitly present in this bounded policy.

use std::{fs, io::Read, path::Path};

use cognivium_common::{Deadline, Result, StableError, database_format::EncryptedRootFormat};
use cognivium_envelope_crypto::{
    Header, KeyError, KeyProvider, KeyProviderError, MAX_KEY_ID_BYTES, ObjectIdentity, Opener,
    new_opener_for,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};

use crate::{deadline_io::WalIo, model::corrupt};

pub(crate) const MAX_HISTORICAL_KEY_IDS: usize = 16;
const DATABASE_ID_MAGIC: &[u8; 8] = b"CGVDBID1";

#[derive(Clone, Copy)]
pub(crate) struct TrustedEncryptedRoot<'a> {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    /// Deployment-selected key for every newly written encrypted WAL object.
    pub key_id: &'a str,
    /// Explicit historical decrypt rights, never inferred from disk.
    pub historical_key_ids: &'a [&'a str],
}

impl TrustedEncryptedRoot<'_> {
    pub(crate) fn validate(self) -> Result<()> {
        if self.database_id == [0; 16]
            || !valid_key(self.key_id)
            || self.historical_key_ids.len() > MAX_HISTORICAL_KEY_IDS
        {
            return Err(corrupt("encrypted WAL root or key policy is invalid"));
        }
        for (index, key) in self.historical_key_ids.iter().enumerate() {
            if !valid_key(key)
                || *key == self.key_id
                || self.historical_key_ids[..index].contains(key)
            {
                return Err(corrupt("encrypted WAL historical key policy is invalid"));
            }
        }
        Ok(())
    }

    pub(crate) fn allows_key(self, key: &str) -> bool {
        key == self.key_id || self.historical_key_ids.contains(&key)
    }

    /// Validate the independently trusted root before any v4 KMS operation.
    pub(crate) fn validate_disk(
        self,
        database_dir: &Path,
        governor: &DeviceIoGovernor,
    ) -> Result<()> {
        self.validate_disk_with_io(
            database_dir,
            WalIo::unbounded(governor, IoContext::commit_recovery()),
        )
    }

    pub(crate) fn validate_disk_until(
        self,
        database_dir: &Path,
        governor: &DeviceIoGovernor,
        deadline: Deadline,
    ) -> Result<()> {
        self.validate_disk_with_io(
            database_dir,
            WalIo::until(governor, IoContext::commit_recovery(), deadline),
        )
    }

    fn validate_disk_with_io(self, database_dir: &Path, io: WalIo<'_>) -> Result<()> {
        self.validate()?;
        let format = read_root_file::<50>(&database_dir.join("FORMAT"), io)?;
        EncryptedRootFormat::decode(&format)?;
        let mut identity = [0_u8; 24];
        identity[..8].copy_from_slice(DATABASE_ID_MAGIC);
        identity[8..].copy_from_slice(&self.database_id);
        if read_root_file::<24>(&database_dir.join("DATABASE_ID"), io)? != identity {
            return Err(incompatible_root());
        }
        Ok(())
    }

    /// Parse exact object identity and select a trusted key before KMS unwrap.
    pub(crate) fn opener_for_header(
        self,
        provider: &dyn KeyProvider,
        expected: ObjectIdentity,
        header: &[u8],
    ) -> Result<Opener> {
        self.validate()?;
        let parsed = Header::decode_for(header, expected)
            .map_err(|_| corrupt("encrypted WAL envelope identity differs"))?;
        self.opener_for_expected(provider, expected, parsed.key_id(), header)
    }

    /// An authenticated parent object may supply the expected child's key ID.
    pub(crate) fn opener_for_expected(
        self,
        provider: &dyn KeyProvider,
        expected: ObjectIdentity,
        expected_key_id: &str,
        header: &[u8],
    ) -> Result<Opener> {
        self.validate()?;
        if !self.allows_key(expected_key_id) {
            return Err(corrupt(
                "encrypted WAL object key is outside trusted policy",
            ));
        }
        new_opener_for(provider, expected_key_id, expected, header).map_err(key_error)
    }
}

fn read_root_file<const N: usize>(path: &Path, io: WalIo<'_>) -> Result<[u8; N]> {
    let mut file = io.metadata_result(|| {
        let before = fs::symlink_metadata(path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                incompatible_root()
            } else {
                crate::model::io_error(error)
            }
        })?;
        if !before.file_type().is_file() || before.len() != N as u64 {
            return Err(incompatible_root());
        }
        let file = fs::File::open(path).map_err(crate::model::io_error)?;
        let after = file.metadata().map_err(crate::model::io_error)?;
        if !after.file_type().is_file() || after.len() != N as u64 {
            return Err(incompatible_root());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if (before.dev(), before.ino()) != (after.dev(), after.ino()) {
                return Err(incompatible_root());
            }
        }
        Ok(file)
    })?;
    let mut bytes = [0_u8; N];
    io.reader(&mut file)
        .read_exact(&mut bytes)
        .map_err(crate::model::io_error)?;
    Ok(bytes)
}

fn incompatible_root() -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", "encrypted WAL root marker differs")
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= MAX_KEY_ID_BYTES
        && key.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn key_error(error: KeyError) -> StableError {
    match error {
        KeyError::Provider(KeyProviderError::Unavailable) => StableError {
            code: "KEY_PROVIDER_UNAVAILABLE".into(),
            message: "encrypted WAL key provider unavailable".into(),
            retryable: true,
        },
        KeyError::Provider(KeyProviderError::AccessDenied) => {
            StableError::new("KEY_ACCESS_DENIED", "encrypted WAL key access denied")
        }
        _ => StableError::new("WAL_ENCRYPTION_ERROR", "encrypted WAL key operation failed"),
    }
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
            fs::write(root.path().join("FORMAT"), format).unwrap();
            let mut identity = [0; 24];
            identity[..8].copy_from_slice(DATABASE_ID_MAGIC);
            identity[8..].copy_from_slice(&[7; 16]);
            fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
            let trusted = TrustedEncryptedRoot {
                database_id: [7; 16],
                security_domain: [8; 16],
                key_id: "key",
                historical_key_ids: &[],
            };
            trusted.validate_disk(root.path(), &governor).unwrap();
            identity[23] ^= 1;
            fs::write(root.path().join("DATABASE_ID"), identity).unwrap();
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
