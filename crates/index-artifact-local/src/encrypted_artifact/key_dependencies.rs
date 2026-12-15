//! Catalog-bound, governed metadata audit without payload decryption.
use super::*;

impl EncryptedLocalArtifactStore {
    /// Counts keys from a Catalog-bound manifest and exact inventory, without payload KMS.
    pub fn key_dependency_snapshot(
        &self,
        key: &ArtifactKey,
        expected_encrypted_manifest_digest: &Digest,
    ) -> Result<EncryptedArtifactKeyDependencySnapshot> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        self.key_dependency_snapshot_bound(key, &binding)
    }

    pub fn key_dependency_snapshot_bound(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<EncryptedArtifactKeyDependencySnapshot> {
        self.key_dependency_snapshot_bound_inner(key, binding, None, |_, _| Ok(()))
    }

    /// Authenticates one bound generation under caller-owned cumulative work.
    /// One candidate and the actual manifest bytes are charged before a
    /// dependency count is returned.
    pub fn key_dependency_snapshot_bound_controlled(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        budget: &mut ResourceBudget,
    ) -> Result<EncryptedArtifactKeyDependencySnapshot> {
        self.key_dependency_snapshot_bound_inner(key, binding, Some(budget), |_, _| Ok(()))
    }

    /// Borrows the authenticated logical Manifest for a caller's Catalog
    /// validation before reporting dependencies. The original guard, account
    /// and cumulative work remain owned throughout; payload KMS is never used.
    pub fn key_dependency_snapshot_bound_validated_controlled(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        budget: &mut ResourceBudget,
        validate: impl FnOnce(&ArtifactManifestBody, &Digest) -> Result<()>,
    ) -> Result<EncryptedArtifactKeyDependencySnapshot> {
        self.key_dependency_snapshot_bound_inner(key, binding, Some(budget), validate)
    }

    fn key_dependency_snapshot_bound_inner(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        mut budget: Option<&mut ResourceBudget>,
        validate: impl FnOnce(&ArtifactManifestBody, &Digest) -> Result<()>,
    ) -> Result<EncryptedArtifactKeyDependencySnapshot> {
        let deadline = budget.as_ref().map(|budget| budget.deadline());
        if let Some(budget) = budget.as_mut() {
            budget.consume_candidates(1)?;
            budget.check_deadline()?;
        }
        self.root.validate()?;
        validate_key(key).map_err(|_| corrupt("encrypted artifact expected key is invalid"))?;
        let mut historical_key_ids = [""; MAX_HISTORICAL_KEY_IDS];
        for (slot, key) in historical_key_ids
            .iter_mut()
            .zip(&self.root.historical_key_ids)
        {
            *slot = key.as_str();
        }
        let trusted_root = TrustedEncryptedArtifactRoot {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: &self.root.active_key_id,
            historical_key_ids: &historical_key_ids[..self.root.historical_key_ids.len()],
        };
        let context = self.store.io_context();
        let directory = physical_binding::directory_path(&self.store, key, binding)?;
        let _generation_guard = match deadline {
            Some(deadline) => {
                let memory = self.store.load_memory.reserve_generation_guard(
                    crate::generation_lock::GenerationProtection::charge(&directory)?,
                )?;
                crate::generation_lock::GenerationProtection::acquire_prepaid_with_io(
                    &directory,
                    cognivium_file_lock::FileLockMode::Shared,
                    memory,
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
        let (manifest, _) = self.load_authenticated_manifest(
            &directory,
            key,
            binding,
            trusted_root,
            context,
            budget,
        )?;
        validate(
            &manifest.manifest.body.logical,
            &manifest.logical_manifest_digest,
        )?;
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.validate_generation_inventory(&directory, &manifest, context, deadline)?;
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let total_files = manifest.manifest.body.physical.len();
        let historical_files = manifest
            .manifest
            .body
            .physical
            .values()
            .filter(|binding| binding.key_id != self.root.active_key_id)
            .count();
        Ok(EncryptedArtifactKeyDependencySnapshot {
            total_files,
            historical_files,
        })
    }
}
