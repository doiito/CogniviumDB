//! One original-account owner for a temporary authenticated physical selector.
use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_index_artifact_local::EncryptedArtifactPhysicalBinding;
use cognivium_retention_catalog::RetentionArtifactBinding;

use crate::{Error, Result};

pub(in crate::engine) struct ChargedEncryptedRetentionBinding {
    physical: EncryptedArtifactPhysicalBinding,
    _memory: MemoryReservation,
}

impl std::ops::Deref for ChargedEncryptedRetentionBinding {
    type Target = EncryptedArtifactPhysicalBinding;
    fn deref(&self) -> &Self::Target {
        &self.physical
    }
}

pub(in crate::engine) fn physical_binding(
    artifact: &RetentionArtifactBinding,
    memory: &SharedMemoryBudget,
) -> Result<ChargedEncryptedRetentionBinding> {
    let encrypted = artifact.encryption.as_ref().ok_or_else(|| {
        Error::IncompatibleFormat(
            "encrypted database contains a plaintext retention artifact binding".into(),
        )
    })?;
    encrypted.validate().map_err(super::runtime_error)?;
    let bytes = std::mem::size_of::<EncryptedArtifactPhysicalBinding>()
        .checked_add(encrypted.encrypted_manifest_digest.algorithm.capacity())
        .and_then(|n| n.checked_add(encrypted.encrypted_manifest_digest.value.capacity()))
        .and_then(|n| n.checked_add(8 * std::mem::size_of::<usize>()))
        .ok_or_else(|| {
            Error::InvalidInput("encrypted retention physical binding charge overflows".into())
        })?;
    let memory = memory.reserve(bytes).map_err(super::runtime_error)?;
    let binding = EncryptedArtifactPhysicalBinding::new(
        encrypted.format_version,
        encrypted.encrypted_manifest_digest.clone(),
    )
    .map_err(super::runtime_error)?;
    Ok(ChargedEncryptedRetentionBinding {
        physical: binding,
        _memory: memory,
    })
}
