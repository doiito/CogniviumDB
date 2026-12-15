//! Bounded physical reconciliation against one immutable authenticated Catalog view.

use std::mem::size_of;

use cognivium_common::{Digest, Result, StableError};
use cognivium_index_api::ArtifactKey;
use cognivium_resource_governor::directory_io::GovernedDirectory;

use super::*;

/// Repeated interrupted commits may leave revision debt, but startup memory
/// and namespace work retain a fixed hard cap.
const MAX_UNBOUND_REVISIONS: usize = 256;
const SNAPSHOT_FIXED_BYTES: usize = 4 * 1024;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct PhysicalGenerationIdentity {
    index_digest: [u8; 32],
    generation: u64,
    revision_digest: Option<[u8; 32]>,
}

impl PhysicalGenerationIdentity {
    fn from_legacy_key(key: &ArtifactKey) -> Result<Self> {
        validate_key(key)?;
        Ok(Self {
            index_digest: *blake3::hash(key.index_id.as_str().as_bytes()).as_bytes(),
            generation: key.generation.0,
            revision_digest: None,
        })
    }

    fn from_binding(key: &ArtifactKey, binding: &EncryptedArtifactPhysicalBinding) -> Result<Self> {
        validate_key(key)?;
        let revision_digest = match binding.format_version() {
            LEGACY_FORMAT_VERSION => None,
            REVISION_FORMAT_VERSION => Some(
                *blake3::Hash::from_hex(&binding.encrypted_manifest_digest().value)
                    .map_err(|_| corrupt("encrypted artifact revision digest is invalid"))?
                    .as_bytes(),
            ),
            _ => return Err(corrupt("encrypted artifact physical format is unsupported")),
        };
        Ok(Self {
            index_digest: *blake3::hash(key.index_id.as_str().as_bytes()).as_bytes(),
            generation: key.generation.0,
            revision_digest,
        })
    }

    fn parse(name: &std::ffi::OsStr) -> Result<Self> {
        let name = name
            .to_str()
            .ok_or_else(|| corrupt("encrypted artifact generation name is not UTF-8"))?;
        let Some(rest) = name.strip_prefix("i-") else {
            return Err(corrupt(
                "encrypted artifact generation name is not canonical",
            ));
        };
        let Some((digest, generation_and_revision)) = rest.split_once("-g-") else {
            return Err(corrupt(
                "encrypted artifact generation name is not canonical",
            ));
        };
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(corrupt(
                "encrypted artifact generation name is not canonical",
            ));
        }
        let (generation_text, revision_digest) =
            if let Some((generation, revision)) = generation_and_revision.split_once("-r-") {
                if revision.len() != 64
                    || !revision
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                {
                    return Err(corrupt("encrypted artifact revision name is not canonical"));
                }
                let revision = *blake3::Hash::from_hex(revision)
                    .map_err(|_| corrupt("encrypted artifact revision name is not canonical"))?
                    .as_bytes();
                (generation, Some(revision))
            } else {
                (generation_and_revision, None)
            };
        if generation_text.len() != 20 || !generation_text.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(corrupt(
                "encrypted artifact generation name is not canonical",
            ));
        }
        let generation = generation_text
            .parse::<u64>()
            .map_err(|_| corrupt("encrypted artifact generation name is not canonical"))?;
        if generation == 0 || format!("{generation:020}") != generation_text {
            return Err(corrupt(
                "encrypted artifact generation name is not canonical",
            ));
        }
        let index_digest = *blake3::Hash::from_hex(digest)
            .map_err(|_| corrupt("encrypted artifact generation name is not canonical"))?
            .as_bytes();
        Ok(Self {
            index_digest,
            generation,
            revision_digest,
        })
    }

    fn directory_name(self) -> String {
        let base = format!(
            "i-{}-g-{:020}",
            Digest::from_blake3_bytes(self.index_digest).value,
            self.generation
        );
        match self.revision_digest {
            Some(revision) => format!("{base}-r-{}", Digest::from_blake3_bytes(revision).value),
            None => base,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EncryptedArtifactReconcileReport {
    pub examined: usize,
    pub quarantined: usize,
    pub quarantined_bytes: u64,
}

/// Fixed-width physical identities borrowed from a private, immutable Catalog.
/// The owner is tied to the exact store that admitted its memory.
pub struct EncryptedArtifactCatalogSnapshot<'a> {
    store: &'a EncryptedLocalArtifactStore,
    maximum_catalog_generations: usize,
    maximum_observed_generations: usize,
    expected: Vec<PhysicalGenerationIdentity>,
    observed: Vec<PhysicalGenerationIdentity>,
    exact_validation: bool,
    _memory: ArtifactLoadReservation,
}

impl std::fmt::Debug for EncryptedArtifactCatalogSnapshot<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedArtifactCatalogSnapshot")
            .field(
                "maximum_catalog_generations",
                &self.maximum_catalog_generations,
            )
            .field("expected", &self.expected.len())
            .finish_non_exhaustive()
    }
}

impl EncryptedLocalArtifactStore {
    pub fn prepare_catalog_snapshot(
        &self,
        maximum_catalog_generations: usize,
    ) -> Result<EncryptedArtifactCatalogSnapshot<'_>> {
        self.store.require_writable()?;
        let maximum_observed_generations = maximum_catalog_generations
            .checked_add(MAX_UNBOUND_REVISIONS)
            .ok_or_else(snapshot_size_error)?;
        self.prepare_catalog_snapshot_inner(
            maximum_catalog_generations,
            maximum_observed_generations,
            false,
        )
    }

    /// Prepares a read-only, exact Catalog/namespace comparison. Unlike
    /// recovery reconciliation this never admits or moves unbound debt.
    pub fn prepare_catalog_validation_snapshot(
        &self,
        maximum_catalog_generations: usize,
    ) -> Result<EncryptedArtifactCatalogSnapshot<'_>> {
        self.prepare_catalog_snapshot_inner(
            maximum_catalog_generations,
            maximum_catalog_generations,
            true,
        )
    }

    fn prepare_catalog_snapshot_inner(
        &self,
        maximum_catalog_generations: usize,
        maximum_observed_generations: usize,
        exact_validation: bool,
    ) -> Result<EncryptedArtifactCatalogSnapshot<'_>> {
        self.root.validate()?;
        let identities = maximum_catalog_generations
            .checked_add(maximum_observed_generations)
            .and_then(|count| count.checked_mul(size_of::<PhysicalGenerationIdentity>()))
            .and_then(|bytes| bytes.checked_add(SNAPSHOT_FIXED_BYTES))
            .ok_or_else(snapshot_size_error)?;
        let memory = self.store.load_memory.reserve_reconcile(identities)?;
        let mut expected = Vec::new();
        expected
            .try_reserve_exact(maximum_catalog_generations)
            .map_err(|_| allocation_failed())?;
        let mut observed = Vec::new();
        observed
            .try_reserve_exact(maximum_observed_generations)
            .map_err(|_| allocation_failed())?;
        Ok(EncryptedArtifactCatalogSnapshot {
            store: self,
            maximum_catalog_generations,
            maximum_observed_generations,
            expected,
            observed,
            exact_validation,
            _memory: memory,
        })
    }
}

impl EncryptedArtifactCatalogSnapshot<'_> {
    /// No filesystem I/O and no Catalog reentry; safe inside the borrowed
    /// Catalog visitor used by encrypted bootstrap.
    pub fn bind(&mut self, key: &ArtifactKey) -> Result<()> {
        if self.expected.len() == self.maximum_catalog_generations {
            return Err(limit(
                "encrypted artifact Catalog snapshot exceeds its admitted count",
            ));
        }
        self.expected
            .push(PhysicalGenerationIdentity::from_legacy_key(key)?);
        Ok(())
    }

    pub fn bind_encrypted(
        &mut self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<()> {
        if self.expected.len() == self.maximum_catalog_generations {
            return Err(limit(
                "encrypted artifact Catalog snapshot exceeds its admitted count",
            ));
        }
        self.expected
            .push(PhysicalGenerationIdentity::from_binding(key, binding)?);
        Ok(())
    }

    /// Completes a full non-mutating inventory before moving the first orphan.
    pub fn reconcile(mut self) -> Result<EncryptedArtifactReconcileReport> {
        self.store.store.require_writable()?;
        if self.exact_validation {
            return Err(corrupt(
                "exact encrypted artifact Catalog snapshot cannot reconcile",
            ));
        }
        self.inventory()?;
        let mut report = EncryptedArtifactReconcileReport {
            examined: self.observed.len(),
            ..EncryptedArtifactReconcileReport::default()
        };
        for identity in &self.observed {
            if self.expected.binary_search(identity).is_ok() {
                continue;
            }
            let name = identity.directory_name();
            let generations = self.store.store.root.join("generations");
            let reason = match identity.revision_digest {
                Some(revision) => format!(
                    "not bound by authenticated encrypted Catalog revision {}",
                    Digest::from_blake3_bytes(revision).value
                ),
                None => "not bound by authenticated encrypted Catalog legacy generation".to_owned(),
            };
            let receipt = crate::quarantine::move_physical_generation(
                &self.store.store,
                &generations.join(&name),
                &Digest::from_blake3_bytes(identity.index_digest),
                identity.generation,
                &reason,
            )?;
            report.quarantined = report.quarantined.saturating_add(1);
            report.quarantined_bytes = report.quarantined_bytes.saturating_add(receipt.moved_bytes);
        }
        Ok(report)
    }

    /// Validates an immutable backup namespace against the authenticated
    /// Catalog without creating, deleting or quarantining any path.
    pub fn validate_backup_exact(self) -> Result<()> {
        self.validate_exact(InstalledNamespaceValidation::Backup)
    }

    pub fn validate_installed_exact(self) -> Result<()> {
        self.validate_exact(InstalledNamespaceValidation::Quiescent)
    }

    /// Validates only the Catalog-selected generation namespace of an
    /// installed runtime. Opaque quarantine and staging debt is deliberately
    /// excluded: neither namespace is recoverable authority or a key
    /// dependency after the Catalog has selected another physical binding.
    pub fn validate_installed_authority_exact(self) -> Result<()> {
        self.validate_exact(InstalledNamespaceValidation::RuntimeDebtAllowed)
    }

    fn validate_exact(mut self, installed: InstalledNamespaceValidation) -> Result<()> {
        if !self.exact_validation {
            return Err(corrupt(
                "recovery encrypted artifact Catalog snapshot cannot validate backup layout",
            ));
        }
        self.validate_root_inventory(installed)?;
        self.inventory()?;
        if self.expected != self.observed {
            return Err(corrupt(
                "encrypted artifact generation namespace differs from authenticated Catalog",
            ));
        }
        Ok(())
    }

    fn inventory(&mut self) -> Result<()> {
        self.expected.sort_unstable();
        if self.expected.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(corrupt(
                "encrypted artifact Catalog contains a duplicate physical identity",
            ));
        }
        let generations = self.store.store.root.join("generations");
        let context = self.store.store.io_context();
        let mut directory = GovernedDirectory::open(
            &generations,
            &self.store.store.device_io,
            context,
            self.store.store.load_memory.budget(),
        )
        .map_err(directory_error)?;
        while let Some(batch) = directory.next_batch().map_err(directory_error)? {
            for entry in batch.entries() {
                if !entry.file_type().is_dir() || entry.file_type().is_symlink() {
                    return Err(corrupt(
                        "encrypted artifact generation namespace contains a non-directory member",
                    ));
                }
                if self.observed.len() == self.maximum_observed_generations {
                    return Err(if self.exact_validation {
                        corrupt(
                            "encrypted artifact generation namespace differs from authenticated Catalog",
                        )
                    } else {
                        limit("encrypted artifact generation inventory exceeds its recovery bound")
                    });
                }
                self.observed
                    .push(PhysicalGenerationIdentity::parse(entry.name())?);
            }
        }
        drop(directory);
        self.observed.sort_unstable();
        if self.observed.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(corrupt(
                "encrypted artifact namespace contains a duplicate physical identity",
            ));
        }
        Ok(())
    }

    fn validate_root_inventory(&self, installed: InstalledNamespaceValidation) -> Result<()> {
        let allow_runtime_directories = installed != InstalledNamespaceValidation::Backup;
        let context = self.store.store.io_context();
        let mut directory = GovernedDirectory::open(
            &self.store.store.root,
            &self.store.store.device_io,
            context,
            self.store.store.load_memory.budget(),
        )
        .map_err(directory_error)?;
        let mut format = false;
        let mut generations = false;
        let mut quarantine = false;
        let mut staging = false;
        while let Some(batch) = directory.next_batch().map_err(directory_error)? {
            for entry in batch.entries() {
                let name = entry
                    .name()
                    .to_str()
                    .ok_or_else(|| corrupt("encrypted artifact root name is not UTF-8"))?;
                let real_file = entry.file_type().is_file() && !entry.file_type().is_symlink();
                let real_directory = entry.file_type().is_dir() && !entry.file_type().is_symlink();
                match name {
                    crate::root_format::FILE if real_file && !format => format = true,
                    "generations" if real_directory && !generations => generations = true,
                    "quarantine" if allow_runtime_directories && real_directory && !quarantine => {
                        quarantine = true;
                    }
                    crate::staging::DIRECTORY
                        if allow_runtime_directories && real_directory && !staging =>
                    {
                        staging = true;
                    }
                    _ => {
                        return Err(corrupt(
                            "encrypted artifact root differs from its backup layout",
                        ));
                    }
                }
            }
        }
        let complete =
            format && generations && (!allow_runtime_directories || (quarantine && staging));
        if !complete {
            return Err(corrupt(
                "encrypted artifact root differs from its backup layout",
            ));
        }
        if installed == InstalledNamespaceValidation::Quiescent {
            self.validate_empty_directory(&self.store.store.root.join("quarantine"))?;
            self.validate_staging_layout()?;
        }
        Ok(())
    }

    fn validate_staging_layout(&self) -> Result<()> {
        let staging = self.store.store.root.join(crate::staging::DIRECTORY);
        let context = self.store.store.io_context();
        let mut directory = GovernedDirectory::open(
            &staging,
            &self.store.store.device_io,
            context,
            self.store.store.load_memory.budget(),
        )
        .map_err(directory_error)?;
        let mut marker = false;
        while let Some(batch) = directory.next_batch().map_err(directory_error)? {
            for entry in batch.entries() {
                if marker
                    || entry.name() != crate::staging::LAYOUT_MARKER_DIRECTORY
                    || !entry.file_type().is_dir()
                    || entry.file_type().is_symlink()
                {
                    return Err(corrupt(
                        "encrypted artifact staging differs from its installed layout",
                    ));
                }
                marker = true;
            }
        }
        if !marker {
            return Err(corrupt(
                "encrypted artifact staging differs from its installed layout",
            ));
        }
        self.validate_empty_directory(&staging.join(crate::staging::LAYOUT_MARKER_DIRECTORY))
    }

    fn validate_empty_directory(&self, path: &Path) -> Result<()> {
        let mut directory = GovernedDirectory::open(
            path,
            &self.store.store.device_io,
            self.store.store.io_context(),
            self.store.store.load_memory.budget(),
        )
        .map_err(directory_error)?;
        while let Some(batch) = directory.next_batch().map_err(directory_error)? {
            if !batch.entries().is_empty() {
                return Err(corrupt(
                    "encrypted artifact runtime directory contains backup debt",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum InstalledNamespaceValidation {
    Backup,
    Quiescent,
    RuntimeDebtAllowed,
}

fn snapshot_size_error() -> StableError {
    error(
        "ARTIFACT_MEMORY_SIZE",
        "encrypted artifact Catalog snapshot charge overflows",
    )
}
