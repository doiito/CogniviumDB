//! Same authenticated range path, optionally bounded by a workspace plan.
use super::*;

impl EncryptedLocalArtifactStore {
    pub(super) fn open_range_bound_with_resources(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        deadline: Option<Deadline>,
        resources: Option<&Arc<workspace_plan::resources::WorkspaceResources>>,
    ) -> Result<ArtifactRangeSnapshot> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.root.validate()?;
        validate_key(key).map_err(|_| corrupt("encrypted artifact expected key is invalid"))?;
        let mut historical_key_ids = Vec::new();
        historical_key_ids
            .try_reserve_exact(self.root.historical_key_ids.len())
            .map_err(|_| allocation_failed())?;
        historical_key_ids.extend(self.root.historical_key_ids.iter().map(String::as_str));
        let trusted_root = TrustedEncryptedArtifactRoot {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: &self.root.active_key_id,
            historical_key_ids: &historical_key_ids,
        };
        let context = self.store.io_context();
        let directory = physical_binding::directory_path(&self.store, key, binding)?;
        let generation_guard = crate::generation_lock::GenerationProtection::acquire(
            &self.store,
            &directory,
            cognivium_file_lock::FileLockMode::Shared,
            context,
        )?;
        let mut deadline_budget =
            deadline.map(|deadline| ResourceBudget::new(usize::MAX, u64::MAX, deadline));
        let (manifest, manifest_integrity) = self.load_authenticated_manifest_with_limit(
            &directory,
            key,
            binding,
            trusted_root,
            context,
            deadline_budget.as_mut(),
            resources.map(|r| r.manifest_bytes),
        )?;
        self.validate_generation_inventory(&directory, &manifest, context, deadline)?;
        let memory =
            self.store
                .load_memory
                .reserve_range_snapshot(crate::memory::range_snapshot_charge(
                    usize::try_from(manifest_integrity.bytes)
                        .map_err(|_| limit("encrypted artifact manifest exceeds address space"))?,
                    manifest.logical_body().files.len(),
                )?)?;
        if let Some(resources) = resources {
            resources.require_reader_capacity(manifest.logical_body().files.len())?;
        }
        let mut sources = BTreeMap::new();
        for (name, metadata) in &manifest.logical_body().files {
            let expected = manifest
                .file(name)
                .ok_or_else(|| corrupt("encrypted artifact file binding disappeared"))?;
            let lease = resources.map(|r| r.acquire_reader(None)).transpose()?;
            let mut source = match deadline {
                Some(deadline) => EncryptedArtifactByteSource::open_with_metrics_until(
                    &directory.join(name),
                    self.store.device_io.clone(),
                    context,
                    self.store.range_read_metrics.clone(),
                    expected,
                    self.provider.as_ref(),
                    &self.encryption_memory,
                    deadline,
                ),
                None => EncryptedArtifactByteSource::open_with_metrics(
                    &directory.join(name),
                    self.store.device_io.clone(),
                    context,
                    self.store.range_read_metrics.clone(),
                    expected,
                    self.provider.as_ref(),
                    &self.encryption_memory,
                ),
            }?;
            if let Some(lease) = lease {
                source = source.with_workspace_lease(lease);
            }
            sources.insert(name.clone(), (metadata.clone(), source));
        }
        let logical_manifest = manifest.into_logical_manifest();
        let owner = Arc::new(EncryptedRangeOwner {
            _generation_guard: generation_guard,
            _memory: memory,
        });
        let files = sources
            .into_iter()
            .map(|(name, (metadata, source))| {
                let source: Arc<dyn ArtifactByteSource> =
                    Arc::new(source.with_owner(owner.clone()));
                (name, ArtifactRangeFile::new(metadata, source))
            })
            .collect();
        Ok(ArtifactRangeSnapshot::with_memory_owner(
            logical_manifest,
            files,
            owner,
        ))
    }
}
