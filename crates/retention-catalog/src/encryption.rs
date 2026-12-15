//! Authenticated physical selection, separate from the logical manifest digest.
use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

use super::{RetentionArtifactBinding, invalid, valid_digest};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionArtifactEncryption {
    pub format_version: u16,
    pub encrypted_manifest_digest: Digest,
}

impl RetentionArtifactEncryption {
    /// Structural validation only; does not authenticate an artifact or key.
    pub fn validate(&self) -> Result<()> {
        if !matches!(self.format_version, 1 | 2) || !valid_digest(&self.encrypted_manifest_digest) {
            return Err(invalid("retention encrypted physical binding is invalid"));
        }
        Ok(())
    }
}

impl RetentionArtifactBinding {
    /// Logical-only consumers must never discard an authenticated physical
    /// selection and accidentally open or delete a plaintext generation.
    pub fn require_plaintext(&self) -> Result<()> {
        if self.encryption.is_some() {
            return Err(StableError::new(
                "RETENTION_ENCRYPTED_ARTIFACT_REQUIRED",
                "retention artifact requires an authenticated encrypted physical owner",
            ));
        }
        Ok(())
    }
}

impl std::fmt::Debug for RetentionArtifactEncryption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetentionArtifactEncryption")
            .field("format_version", &self.format_version)
            .finish_non_exhaustive()
    }
}
