use std::fs::{File, TryLockError};
use std::path::Path;

use cognivium_common::Result;

use super::{
    InstalledGeneration, LocalGenerationStore, current_generation_name, read_directory,
    validate_generation_name, validate_root_container, validated_generation_entries,
};
use crate::{
    corrupt, error,
    faults::{GenerationReclamationFaultPoint, GenerationReclamationHooks},
    io,
};

const GC_PREFIX: &str = "gc-";
const MAX_RECLAIMS_PER_CALL: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct GenerationReclamationReceipt {
    pub scanned_generations: u64,
    pub retired_candidates: u64,
    pub reclaimed_generations: u64,
    pub lease_skips: u64,
    pub reclaimed_files: u64,
    pub reclaimed_payload_bytes: u64,
}

impl LocalGenerationStore {
    pub fn reclaim_retired_at(
        root: impl AsRef<Path>,
        governor: cognivium_resource_governor::DeviceIoGovernor,
        config: crate::LocalReplicationConfig,
        max_generations: usize,
        expected_current: &str,
    ) -> Result<GenerationReclamationReceipt> {
        Self::open_for_reclamation(root, governor, config)?
            .reclaim_retired_if_current(max_generations, expected_current)
    }

    pub fn reclaim_retired(&self, max_generations: usize) -> Result<GenerationReclamationReceipt> {
        self.reclaim_retired_with_hooks(
            max_generations,
            None,
            &GenerationReclamationHooks::default(),
        )
    }

    /// Reclaims only while the durable CURRENT pointer still equals the
    /// caller's active service generation. This fence prevents removal of an
    /// intermediate generation that an online service has not consumed yet.
    pub fn reclaim_retired_if_current(
        &self,
        max_generations: usize,
        expected_current: &str,
    ) -> Result<GenerationReclamationReceipt> {
        validate_generation_name(expected_current)?;
        self.reclaim_retired_with_hooks(
            max_generations,
            Some(expected_current),
            &GenerationReclamationHooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn reclaim_retired_with_faults(
        &self,
        max_generations: usize,
        controller: crate::GenerationReclamationFaultController,
    ) -> Result<GenerationReclamationReceipt> {
        self.reclaim_retired_with_hooks(
            max_generations,
            None,
            &GenerationReclamationHooks { controller },
        )
    }

    fn reclaim_retired_with_hooks(
        &self,
        max_generations: usize,
        expected_current: Option<&str>,
        hooks: &GenerationReclamationHooks,
    ) -> Result<GenerationReclamationReceipt> {
        self.require_healthy()?;
        if !(1..=MAX_RECLAIMS_PER_CALL).contains(&max_generations) {
            return Err(error(
                "REPLICA_RECLAIM_LIMIT",
                "replica generation reclaim limit must be 1..=256",
            ));
        }
        validate_root_container(
            &self.root,
            &self.staging,
            &self.governor,
            self.context,
            self.config,
        )?;
        if !read_directory(&self.staging, &self.governor, self.context)?.is_empty() {
            return Err(corrupt(
                "replica staging must be empty before generation reclamation",
            ));
        }
        let current_name =
            current_generation_name(&self.root, &self.governor, self.context, self.config)?
                .ok_or_else(|| {
                    error(
                        "REPLICA_RECLAIM_CURRENT_MISSING",
                        "replica generation reclamation requires a current generation",
                    )
                })?;
        if expected_current.is_some_and(|expected| expected != current_name) {
            return Err(error(
                "REPLICA_RECLAIM_REFRESH_REQUIRED",
                "replica service must refresh to CURRENT before generation reclamation",
            ));
        }

        // Validate the complete authoritative namespace before the first rename.
        // This makes corruption and unknown entries a zero-deletion failure.
        let mut entries = validated_generation_entries(
            &self.generations,
            &self.governor,
            self.context,
            self.config,
        )?;
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        let mut generations = Vec::new();
        generations.try_reserve_exact(entries.len()).map_err(|_| {
            error(
                "REPLICA_RECLAIM_LIMIT",
                "generation inventory allocation failed",
            )
        })?;
        for (name, _, _) in entries {
            let generation = super::load_generation_manifest(
                &self.generations,
                &name,
                &self.governor,
                self.context,
                self.config,
            )?;
            super::inventory::verify_namespace(
                &generation.path,
                &generation.manifest,
                &self.governor,
                self.context,
                self.config,
            )?;
            generations.push(generation);
        }
        let current = generations
            .iter()
            .find(|generation| generation.path == self.generations.join(&current_name))
            .ok_or_else(|| corrupt("replica current generation is absent from its namespace"))?;
        if current.manifest.generation_name()? != current_name {
            return Err(corrupt(
                "replica current generation name differs from its manifest",
            ));
        }
        let current_path = current.path.clone();
        let scanned_generations = u64::try_from(generations.len()).map_err(|_| {
            error(
                "REPLICA_RECLAIM_LIMIT",
                "replica generation count exceeds u64",
            )
        })?;
        let retired_candidates = generations
            .iter()
            .filter(|generation| {
                generation
                    .manifest
                    .generation_name()
                    .is_ok_and(|name| name != current_name)
            })
            .count();
        let mut receipt = GenerationReclamationReceipt {
            scanned_generations,
            retired_candidates: u64::try_from(retired_candidates).map_err(|_| {
                error(
                    "REPLICA_RECLAIM_LIMIT",
                    "retired generation count exceeds u64",
                )
            })?,
            reclaimed_generations: 0,
            lease_skips: 0,
            reclaimed_files: 0,
            reclaimed_payload_bytes: 0,
        };

        for generation in generations
            .into_iter()
            .filter(|generation| generation.path != current_path)
            .take(max_generations)
        {
            let Some(_lease) = try_database_exclusive_lease(
                &generation.path.join("database/LOCK"),
                &self.governor,
                self.context,
            )?
            else {
                receipt.lease_skips = receipt
                    .lease_skips
                    .checked_add(1)
                    .ok_or_else(|| error("REPLICA_RECLAIM_LIMIT", "lease skip count overflows"))?;
                continue;
            };
            let observed_name =
                current_generation_name(&self.root, &self.governor, self.context, self.config)?
                    .ok_or_else(|| {
                        corrupt("replica current disappeared during generation reclamation")
                    })?;
            if observed_name != current_name {
                return Err(corrupt(
                    "replica current changed while the publisher lock was held",
                ));
            }
            self.reclaim_one(&generation, hooks)?;
            receipt.reclaimed_generations = receipt
                .reclaimed_generations
                .checked_add(1)
                .ok_or_else(|| {
                    error(
                        "REPLICA_RECLAIM_LIMIT",
                        "reclaimed generation count overflows",
                    )
                })?;
            receipt.reclaimed_files = receipt
                .reclaimed_files
                .checked_add(generation.manifest.file_count.saturating_add(1))
                .ok_or_else(|| error("REPLICA_RECLAIM_LIMIT", "reclaimed file count overflows"))?;
            receipt.reclaimed_payload_bytes = receipt
                .reclaimed_payload_bytes
                .checked_add(generation.manifest.total_bytes)
                .ok_or_else(|| {
                    error("REPLICA_RECLAIM_LIMIT", "reclaimed payload bytes overflow")
                })?;
        }
        Ok(receipt)
    }

    fn reclaim_one(
        &self,
        generation: &InstalledGeneration,
        hooks: &GenerationReclamationHooks,
    ) -> Result<()> {
        let name = generation.manifest.generation_name()?;
        if generation.path != self.generations.join(&name) {
            return Err(corrupt(
                "replica generation reclaim path is not manifest-bound",
            ));
        }
        let private_name = format!("{GC_PREFIX}{name}-{}", uuid::Uuid::now_v7());
        let private = self.staging.join(&private_name);
        if !io::rename_no_replace(&generation.path, &private, &self.governor, self.context)? {
            return Err(corrupt("replica private GC name already exists"));
        }
        hooks.hit(GenerationReclamationFaultPoint::Renamed)?;
        io::sync_directory(&self.generations, &self.governor, self.context)?;
        hooks.hit(GenerationReclamationFaultPoint::GenerationsDirectorySynced)?;
        io::sync_directory(&self.staging, &self.governor, self.context)?;
        hooks.hit(GenerationReclamationFaultPoint::StagingDirectorySynced)?;
        io::remove_directory_all(&private, &self.governor, self.context)?;
        hooks.hit(GenerationReclamationFaultPoint::Removed)?;
        io::sync_directory(&self.staging, &self.governor, self.context)?;
        hooks.hit(GenerationReclamationFaultPoint::RemovalDirectorySynced)
    }
}

pub(super) fn is_private_gc_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix(GC_PREFIX) else {
        return false;
    };
    if rest.len() != 39 + 1 + 36 || rest.as_bytes().get(39) != Some(&b'-') {
        return false;
    }
    validate_generation_name(&rest[..39]).is_ok() && uuid::Uuid::parse_str(&rest[40..]).is_ok()
}

fn try_database_exclusive_lease(
    path: &Path,
    governor: &cognivium_resource_governor::DeviceIoGovernor,
    context: cognivium_resource_governor::IoContext,
) -> Result<Option<File>> {
    let file = io::open_read_write_regular(path, governor, context)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        Err(TryLockError::Error(value)) => return Err(crate::io_error(value)),
    }
    validate_lock_identity(path, &file)?;
    Ok(Some(file))
}

#[cfg(unix)]
fn validate_lock_identity(path: &Path, file: &File) -> Result<()> {
    use std::os::unix::fs::MetadataExt;

    let handle = file.metadata().map_err(crate::io_error)?;
    let named = std::fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !named.file_type().is_file()
        || named.file_type().is_symlink()
        || (handle.dev(), handle.ino()) != (named.dev(), named.ino())
    {
        return Err(corrupt(
            "replica generation database lock identity changed while opening",
        ));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_lock_identity(path: &Path, _file: &File) -> Result<()> {
    let metadata = std::fs::symlink_metadata(path).map_err(crate::io_error)?;
    if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
        return Err(corrupt(
            "replica generation database lock identity changed while opening",
        ));
    }
    Ok(())
}
