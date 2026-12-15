//! Decrypted v7 Storage manifest model. Authentication and publication belong
//! to a separate Control owner; parsing these bytes alone grants no trust.

use std::collections::HashSet;

use cognivium_common::{Result, StableError};
use cognivium_envelope_crypto::{MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{CHUNK_BYTES, ImmutableBinding, maximum_physical_bytes};
use serde::{Deserialize, Serialize};

use crate::config::LocalStorageConfig;
use crate::manifest::{self, FileBinding, FileFormat, FileRole, Manifest};

const FORMAT_VERSION: u16 = 7;
const RETIREMENT_FORMAT_VERSION: u16 = 8;

/// Logical v6 rules remain in force inside the independently encrypted v7
/// Control payload. Every logical file has exactly one physical ciphertext.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedManifest {
    pub format_version: u16,
    pub generation: u64,
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub logical: Manifest,
    pub physical: Vec<EncryptedFileBinding>,
    #[serde(default, skip_serializing_if = "retired::RetirementCatalog::is_empty")]
    pub retired: retired::RetirementCatalog,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EncryptedFileBinding {
    pub file_id: String,
    pub object_id: [u8; 16],
    pub generation: u64,
    pub key_id: String,
    pub logical_bytes: u64,
    pub logical_digest: [u8; 32],
    pub physical_bytes: u64,
    pub physical_digest: [u8; 32],
    pub header_digest: [u8; 32],
    pub terminal_digest: [u8; 32],
    pub data_frames: u32,
}

impl EncryptedFileBinding {
    pub(crate) fn immutable_binding(&self) -> ImmutableBinding {
        ImmutableBinding {
            logical_bytes: self.logical_bytes,
            logical_digest: self.logical_digest,
            physical_bytes: self.physical_bytes,
            physical_digest: self.physical_digest,
            header_digest: self.header_digest,
            terminal_digest: self.terminal_digest,
            data_frames: self.data_frames,
        }
    }

    pub(crate) fn expected_identity(
        &self,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        role: FileRole,
    ) -> ObjectIdentity {
        ObjectIdentity {
            database_id,
            security_domain,
            object_id: self.object_id,
            generation: self.generation,
            kind: match role {
                FileRole::Base => ObjectKind::Storage,
                FileRole::DeltaRun => ObjectKind::Delta,
            },
        }
    }

    fn validate(
        &self,
        logical: &FileBinding,
        maximum_generation: u64,
        config: &LocalStorageConfig,
        allowed_key_ids: &[&str],
    ) -> Result<()> {
        let Some((created, ordinal)) = self.file_id.split_once('-') else {
            return Err(corrupt("encrypted Storage file ID is invalid"));
        };
        let canonical_id = created.len() == 20
            && ordinal.len() == 4
            && created.bytes().all(|byte| byte.is_ascii_digit())
            && ordinal.bytes().all(|byte| byte.is_ascii_digit())
            && created.parse::<u64>().ok() == Some(self.generation);
        let expected_name = match logical.role {
            FileRole::Base => format!("BASE-{}.cvseg.enc", self.file_id),
            FileRole::DeltaRun => format!("RUN-{}.cvdelta.enc", self.file_id),
        };
        let expected_format = match logical.role {
            FileRole::Base => FileFormat::ColumnarV2,
            FileRole::DeltaRun => FileFormat::DeltaRunV1,
        };
        let digest_matches = logical.digest.algorithm == "blake3"
            && logical.digest.value
                == blake3::Hash::from_bytes(self.logical_digest)
                    .to_hex()
                    .as_str();
        let expected_frames = self.logical_bytes.div_ceil(CHUNK_BYTES as u64);
        let maximum_physical = maximum_physical_bytes(self.logical_bytes)
            .map_err(|_| limit("encrypted Storage physical length overflows"))?;
        if !canonical_id
            || self.file_id != logical.file_id
            || logical.name != expected_name
            || logical.file_format != expected_format
            || self.generation == 0
            || self.generation > maximum_generation
            || self.object_id == [0; 16]
            || self.key_id.is_empty()
            || self.key_id.len() > MAX_KEY_ID_BYTES
            || !self.key_id.bytes().all(|byte| byte.is_ascii_graphic())
            || !allowed_key_ids.contains(&self.key_id.as_str())
            || self.logical_bytes != logical.bytes
            || !digest_matches
            || self.logical_digest == [0; 32]
            || self.physical_bytes <= self.logical_bytes
            || self.physical_bytes > config.max_storage_directory_bytes
            || self.physical_bytes > maximum_physical
            || self.physical_digest == [0; 32]
            || self.header_digest == [0; 32]
            || self.terminal_digest == [0; 32]
            || expected_frames == 0
            || expected_frames > u64::from(u32::MAX)
            || u64::from(self.data_frames) != expected_frames
        {
            return Err(corrupt("encrypted Storage file binding is invalid"));
        }
        Ok(())
    }
}

impl EncryptedManifest {
    pub(crate) fn decode_plaintext(
        bytes: &[u8],
        config: &LocalStorageConfig,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
    ) -> Result<Self> {
        if bytes.is_empty() || bytes.len() > config.max_manifest_bytes {
            return Err(limit("encrypted Storage manifest exceeds byte budget"));
        }
        let manifest: Self = serde_json::from_slice(bytes)
            .map_err(|_| corrupt("encrypted Storage manifest payload is invalid"))?;
        manifest.validate(config, database_id, security_domain, allowed_key_ids)?;
        Ok(manifest)
    }

    pub(crate) fn encode_plaintext(
        &self,
        config: &LocalStorageConfig,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
    ) -> Result<Vec<u8>> {
        self.validate(config, database_id, security_domain, allowed_key_ids)?;
        encoding::encode(self, config.max_manifest_bytes)
    }

    /// Size only: no payload or validation tables. The paid encoder still
    /// validates the original root and complete model before provider work.
    pub(crate) fn plaintext_len(&self, config: &LocalStorageConfig) -> Result<usize> {
        encoding::encoded_len(self, config.max_manifest_bytes)
    }

    pub(crate) fn encode_plaintext_bounded(
        &self,
        config: &LocalStorageConfig,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
        capacity: usize,
    ) -> Result<Vec<u8>> {
        self.validate(config, database_id, security_domain, allowed_key_ids)?;
        encoding::encode_bounded(self, config.max_manifest_bytes, capacity)
    }

    pub(crate) fn validate(
        &self,
        config: &LocalStorageConfig,
        database_id: [u8; 16],
        security_domain: [u8; 16],
        allowed_key_ids: &[&str],
    ) -> Result<()> {
        if !matches!(
            self.format_version,
            FORMAT_VERSION | RETIREMENT_FORMAT_VERSION
        ) {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "unsupported encrypted Storage manifest version",
            ));
        }
        if self.format_version == FORMAT_VERSION && !self.retired.is_empty() {
            return Err(corrupt("v7 Control cannot authorize persistent retirement"));
        }
        if database_id == [0; 16]
            || self.database_id != database_id
            || self.security_domain != security_domain
            || self.generation == 0
            || self.generation != self.logical.generation
            || self.logical.format_version != manifest::CURRENT_FORMAT_VERSION
        {
            return Err(corrupt(
                "encrypted Storage manifest root or generation differs",
            ));
        }
        manifest::validate_structure(&self.logical, config)?;
        if self.physical.len() != self.logical.bases.len() + self.logical.runs.len() {
            return Err(corrupt("encrypted Storage manifest file count differs"));
        }
        let mut ids = HashSet::new();
        let mut objects = HashSet::new();
        ids.try_reserve(self.physical.len())
            .map_err(|_| allocation_failed())?;
        objects
            .try_reserve(self.physical.len())
            .map_err(|_| allocation_failed())?;
        for (physical, logical) in self.physical.iter().zip(
            self.logical
                .bases
                .iter()
                .map(|base| &base.file)
                .chain(self.logical.runs.iter().map(|run| &run.file)),
        ) {
            physical.validate(logical, self.generation, config, allowed_key_ids)?;
            if !ids.insert(physical.file_id.as_str()) || !objects.insert(physical.object_id) {
                return Err(corrupt(
                    "encrypted Storage manifest repeats a file identity",
                ));
            }
        }
        if self.format_version == RETIREMENT_FORMAT_VERSION {
            self.retired.validate(self, config)?;
        }
        Ok(())
    }
}

fn corrupt(message: &'static str) -> StableError {
    StableError::new("STORAGE_CORRUPT", message)
}

fn limit(message: &'static str) -> StableError {
    StableError::new("STORAGE_LIMIT", message)
}

fn allocation_failed() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted Storage manifest identity allocation failed",
    )
}

mod encoding;
pub(crate) mod files;
pub(crate) mod head;
pub(crate) mod immutable_writer;
pub(crate) mod retired;
pub(crate) mod root;
pub(crate) mod stream;
#[cfg(test)]
mod tests;
