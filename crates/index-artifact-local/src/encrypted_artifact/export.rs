//! Authenticated physical export for Catalog-bound encrypted generations.

use super::*;
use cognivium_common::MemoryReservation;

#[path = "export_memory.rs"]
mod memory;

struct EncryptedArtifactExportOwner {
    _generation_guard: Arc<crate::generation_lock::GenerationProtection>,
    manifest: AuthenticatedEncryptedArtifactManifest,
    // All exported allocations and physical owners drop before their sponsor.
    _memory: Option<MemoryReservation>,
}

impl std::fmt::Debug for EncryptedArtifactExportOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedArtifactExportOwner")
            .field("file_count", &self.manifest.logical_body().files.len())
            .finish_non_exhaustive()
    }
}

/// Physical ciphertext inventory pinned until backup publication completes.
/// Paths are relative to the artifact namespace, not the database root.
#[derive(Debug)]
pub struct EncryptedArtifactExportView {
    pub files: BTreeMap<String, (std::path::PathBuf, FileIntegrity)>,
    owner: Arc<EncryptedArtifactExportOwner>,
}

impl EncryptedArtifactExportView {
    pub fn logical_body(&self) -> &ArtifactManifestBody {
        self.owner.manifest.logical_body()
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        self.owner.manifest.logical_manifest_digest()
    }

    /// Opaque shared generation pin and authenticated manifest owner.
    pub fn source_owner(&self) -> Arc<dyn std::fmt::Debug + Send + Sync> {
        self.owner.clone()
    }
}

/// Authenticated export whose metadata remains charged to the original caller.
/// Inventory is borrowed so moving a map cannot detach it from its sponsor.
#[derive(Debug)]
pub struct EncryptedArtifactExportSnapshot {
    view: EncryptedArtifactExportView,
}

impl EncryptedArtifactExportSnapshot {
    pub fn logical_body(&self) -> &ArtifactManifestBody {
        self.view.logical_body()
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        self.view.logical_manifest_digest()
    }

    pub fn files(&self) -> impl ExactSizeIterator<Item = (&str, &Path, &FileIntegrity)> {
        self.view
            .files
            .iter()
            .map(|(name, (path, proof))| (name.as_str(), path.as_path(), proof))
    }

    pub fn source_owner(&self) -> Arc<dyn std::fmt::Debug + Send + Sync> {
        self.view.source_owner()
    }
}

impl EncryptedLocalArtifactStore {
    /// Fully authenticates one generation before exposing its physical
    /// ciphertext sources. The returned owner keeps the generation immutable
    /// through backup copying, readback verification and publication.
    pub fn export_view(
        &self,
        key: &ArtifactKey,
        expected_encrypted_manifest_digest: &Digest,
    ) -> Result<EncryptedArtifactExportView> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        self.export_view_bound(key, &binding)
    }

    pub fn export_view_bound(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<EncryptedArtifactExportView> {
        self.export_bound_inner(key, binding, None)
    }

    /// Authenticates under the original read/write I/O account and earliest
    /// absolute endpoint. Neither an observer nor a memory pool is created.
    /// All new inventory/path/owner metadata is prepaid by `memory`.
    pub fn export_snapshot_bound_with_memory(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        memory: &SharedMemoryBudget,
        deadline: Deadline,
    ) -> Result<EncryptedArtifactExportSnapshot> {
        self.store
            .device_io
            .run_with_inherited_deadline(Some(deadline), || {
                let deadline = self.store.device_io.operation_deadline(deadline)?;
                self.export_bound_inner(key, binding, Some((memory, deadline)))
                    .map(|view| EncryptedArtifactExportSnapshot { view })
            })
    }

    fn export_bound_inner(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        sponsor: Option<(&SharedMemoryBudget, Deadline)>,
    ) -> Result<EncryptedArtifactExportView> {
        let deadline = sponsor.map(|(_, deadline)| deadline);
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.root.validate()?;
        validate_key(key).map_err(|_| corrupt("encrypted artifact expected key is invalid"))?;
        let mut retained = sponsor
            .map(|(parent, _)| parent.reserve(memory::initial_charge(self, binding)?))
            .transpose()?;
        let mut historical_key_ids = Vec::new();
        historical_key_ids
            .try_reserve_exact(self.root.historical_key_ids.len())
            .map_err(|_| allocation_failed())?;
        historical_key_ids.extend(self.root.historical_key_ids.iter().map(String::as_str));
        if retained.is_some() && historical_key_ids.capacity() != historical_key_ids.len() {
            return Err(allocation_failed());
        }
        let trusted_root = TrustedEncryptedArtifactRoot {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: &self.root.active_key_id,
            historical_key_ids: &historical_key_ids,
        };
        let context = self.store.io_context();
        let directory = physical_binding::directory_path(&self.store, key, binding)?;
        let generation_guard = match deadline {
            Some(deadline) => {
                use crate::generation_lock::GenerationProtection;
                let prepaid = self
                    .store
                    .load_memory
                    .reserve_generation_guard(GenerationProtection::charge(&directory)?)?;
                GenerationProtection::acquire_prepaid_with_io(
                    &directory,
                    cognivium_file_lock::FileLockMode::Shared,
                    prepaid,
                    artifact_io::OperationIo {
                        governor: &self.store.device_io,
                        context,
                        deadline: Some(deadline),
                    },
                )?
            }
            None => crate::generation_lock::GenerationProtection::acquire(
                &self.store,
                &directory,
                cognivium_file_lock::FileLockMode::Shared,
                context,
            )?,
        };
        let mut work = deadline.map(|deadline| ResourceBudget::new(usize::MAX, u64::MAX, deadline));
        let (manifest, manifest_integrity) = self.load_authenticated_manifest(
            &directory,
            key,
            binding,
            trusted_root,
            context,
            work.as_mut(),
        )?;
        self.validate_generation_inventory(&directory, &manifest, context, deadline)?;
        if let Some(memory) = retained.as_mut() {
            memory.grow(memory::inventory_charge(&directory, &manifest)?)?;
        }

        let mut files = BTreeMap::new();
        for name in manifest.logical_body().files.keys() {
            let expected = manifest
                .file(name)
                .ok_or_else(|| corrupt("encrypted artifact file binding disappeared"))?;
            // EncryptedReader::open performs the complete physical and logical
            // preflight. The backup later rechecks the physical proof while
            // the shared generation owner remains alive.
            let path = directory.join(name);
            drop(match deadline {
                Some(deadline) => EncryptedArtifactByteSource::open_with_metrics_until(
                    &path,
                    self.store.device_io.clone(),
                    context,
                    self.store.range_read_metrics.clone(),
                    expected,
                    self.provider.as_ref(),
                    &self.encryption_memory,
                    deadline,
                ),
                None => EncryptedArtifactByteSource::open_with_metrics(
                    &path,
                    self.store.device_io.clone(),
                    context,
                    self.store.range_read_metrics.clone(),
                    expected,
                    self.provider.as_ref(),
                    &self.encryption_memory,
                ),
            }?);
            files.insert(
                relative_source(&self.store.root, &path)?,
                (
                    path,
                    FileIntegrity {
                        bytes: expected.physical.physical_bytes,
                        digest: Digest::from_blake3_bytes(expected.physical.physical_digest),
                    },
                ),
            );
        }
        let manifest_path = directory.join(MANIFEST_FILE);
        files.insert(
            relative_source(&self.store.root, &manifest_path)?,
            (manifest_path, manifest_integrity),
        );
        Ok(EncryptedArtifactExportView {
            files,
            owner: Arc::new(EncryptedArtifactExportOwner {
                _generation_guard: generation_guard,
                manifest,
                _memory: retained,
            }),
        })
    }

    pub fn load_memory_budget(&self) -> &SharedMemoryBudget {
        self.store.load_memory_budget()
    }

    /// Fixed encrypted namespace marker copied whenever at least one bound
    /// generation is present in the backup.
    pub fn namespace_marker_source(&self) -> (std::path::PathBuf, FileIntegrity) {
        (
            self.store.root.join(crate::root_format::FILE),
            FileIntegrity {
                bytes: crate::root_format::ENCRYPTED_BYTES.len() as u64,
                digest: Digest::blake3(crate::root_format::ENCRYPTED_BYTES),
            },
        )
    }
}

fn relative_source(root: &Path, path: &Path) -> Result<String> {
    path.strip_prefix(root)
        .map_err(|_| corrupt("encrypted artifact source escaped its namespace"))?
        .to_str()
        .ok_or_else(|| corrupt("encrypted artifact source path is not UTF-8"))
        .map(str::to_owned)
}
