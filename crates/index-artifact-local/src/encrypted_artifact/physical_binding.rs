//! Catalog-authenticated encrypted artifact format and physical selection.

use std::path::PathBuf;

use super::*;

/// A complete physical selection supplied by an authenticated Catalog.
/// Debug deliberately omits the digest and therefore cannot disclose a
/// high-cardinality physical identity through ordinary logging.
#[derive(Clone, Eq, PartialEq)]
pub struct EncryptedArtifactPhysicalBinding {
    format_version: u16,
    encrypted_manifest_digest: Digest,
}

impl std::fmt::Debug for EncryptedArtifactPhysicalBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedArtifactPhysicalBinding")
            .field("format_version", &self.format_version)
            .finish_non_exhaustive()
    }
}

impl EncryptedArtifactPhysicalBinding {
    pub fn new(format_version: u16, encrypted_manifest_digest: Digest) -> Result<Self> {
        if !matches!(
            format_version,
            LEGACY_FORMAT_VERSION | REVISION_FORMAT_VERSION
        ) {
            return Err(corrupt("encrypted artifact physical format is unsupported"));
        }
        validate_digest(&encrypted_manifest_digest)
            .map_err(|_| corrupt("encrypted artifact physical digest is invalid"))?;
        if !encrypted_manifest_digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(corrupt(
                "encrypted artifact physical digest is not canonical lowercase",
            ));
        }
        Ok(Self {
            format_version,
            encrypted_manifest_digest,
        })
    }

    pub const fn format_version(&self) -> u16 {
        self.format_version
    }

    pub fn encrypted_manifest_digest(&self) -> &Digest {
        &self.encrypted_manifest_digest
    }

    pub(super) fn legacy(encrypted_manifest_digest: &Digest) -> Result<Self> {
        Self::new(LEGACY_FORMAT_VERSION, encrypted_manifest_digest.clone())
    }
}

pub(super) fn directory_path(
    store: &LocalArtifactStore,
    key: &ArtifactKey,
    binding: &EncryptedArtifactPhysicalBinding,
) -> Result<PathBuf> {
    validate_key(key)?;
    let index_digest = Digest::blake3(key.index_id.as_str().as_bytes());
    let name = match binding.format_version {
        LEGACY_FORMAT_VERSION => format!("i-{}-g-{:020}", index_digest.value, key.generation.0),
        REVISION_FORMAT_VERSION => format!(
            "i-{}-g-{:020}-r-{}",
            index_digest.value, key.generation.0, binding.encrypted_manifest_digest.value
        ),
        _ => return Err(corrupt("encrypted artifact physical format is unsupported")),
    };
    Ok(store.root.join("generations").join(name))
}

pub(super) fn path_bytes_bound(
    store: &LocalArtifactStore,
    binding: &EncryptedArtifactPhysicalBinding,
) -> Result<usize> {
    let suffix = match binding.format_version {
        LEGACY_FORMAT_VERSION => 0,
        REVISION_FORMAT_VERSION => "-r-".len() + 64,
        _ => return Err(corrupt("encrypted artifact physical format is unsupported")),
    };
    crate::generation_lock::GenerationProtection::path_bytes_bound(store)?
        .checked_add(suffix)
        .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "revision path bound overflows"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_types::{Generation, IndexId};

    fn key() -> ArtifactKey {
        ArtifactKey {
            index_id: IndexId::parse("physical-binding-test").unwrap(),
            generation: Generation(7),
        }
    }

    #[test]
    fn binding_rejects_noncanonical_or_unsupported_physical_identity() {
        let digest = Digest::blake3(b"physical-binding");
        let binding = EncryptedArtifactPhysicalBinding::new(2, digest.clone()).unwrap();
        assert_eq!(binding.format_version(), 2);
        assert_eq!(binding.encrypted_manifest_digest(), &digest);
        assert!(!format!("{binding:?}").contains(&digest.value));
        assert_eq!(
            EncryptedArtifactPhysicalBinding::new(3, digest.clone())
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        let uppercase = Digest {
            algorithm: "blake3".into(),
            value: digest.value.to_uppercase(),
        };
        assert_eq!(
            EncryptedArtifactPhysicalBinding::new(2, uppercase)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[test]
    fn revision_name_is_flat_and_bound_to_the_encrypted_digest() {
        let root = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let digest = Digest::blake3(b"revision-name");
        let legacy = EncryptedArtifactPhysicalBinding::new(1, digest.clone()).unwrap();
        let revision = EncryptedArtifactPhysicalBinding::new(2, digest.clone()).unwrap();
        let legacy = directory_path(&store, &key(), &legacy).unwrap();
        let revision = directory_path(&store, &key(), &revision).unwrap();
        assert_eq!(legacy.parent(), revision.parent());
        assert!(
            !legacy
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-r-")
        );
        assert!(
            revision
                .file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with(&format!("-r-{}", digest.value))
        );
    }
}
