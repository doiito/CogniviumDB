//! Frozen physical resource quote bound to the actual original publisher.
use super::*;
use cognivium_index_api::{ArtifactManifestSeed, ArtifactWorkspacePlan, ArtifactWorkspaceProducer};

mod quote;
pub(crate) mod resources;

#[cfg(test)]
mod resource_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedWorkspaceResourceLimits {
    pub maximum_live_readers: usize,
    pub maximum_rewrite_lag_bytes: u64,
    /// Extra physical payload allowance for removed scratch pinned by readers.
    pub maximum_pinned_scratch_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedWorkspaceResourceQuote {
    workspace_bytes: u64,
    final_bytes: u64,
    load_memory: usize,
    crypto_memory: usize,
    sync_memory: usize,
    manifest_bytes: usize,
    payload_bytes: u64,
    control_bytes: usize,
}
impl EncryptedWorkspaceResourceQuote {
    pub fn maximum_workspace_bytes(self) -> u64 {
        self.workspace_bytes
    }
    pub fn maximum_final_bytes(self) -> u64 {
        self.final_bytes
    }
    pub fn maximum_load_memory_bytes(self) -> usize {
        self.load_memory
    }
    pub fn maximum_crypto_memory_bytes(self) -> usize {
        self.crypto_memory
    }
    pub fn maximum_sync_memory_bytes(self) -> usize {
        self.sync_memory
    }
    pub fn maximum_manifest_bytes(self) -> usize {
        self.manifest_bytes
    }
    pub fn maximum_additional_memory_bytes(self) -> usize {
        self.load_memory + self.crypto_memory + self.sync_memory
    }
}

pub struct EncryptedWorkspacePublicationPlan<'store> {
    pub(super) store: &'store EncryptedLocalArtifactStore,
    seed: ArtifactManifestSeed,
    workspace: ArtifactWorkspacePlan,
    quote: EncryptedWorkspaceResourceQuote,
    limits: EncryptedWorkspaceResourceLimits,
    sync: Option<(SharedMemoryBudget, usize)>,
    pub(super) resources: Arc<resources::WorkspaceResources>,
    deadline: Deadline,
}
impl std::fmt::Debug for EncryptedWorkspacePublicationPlan<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedWorkspacePublicationPlan")
            .field("quote", &self.quote)
            .finish_non_exhaustive()
    }
}

impl EncryptedLocalArtifactStore {
    /// Pure metadata/account admission: no filesystem or KMS operation. Each
    /// later reservation uses these actual original accounts, including aliases
    /// and shared ancestors; no substitute store or independent pool is made.
    pub fn prepare_workspace_publication(
        &self,
        seed: &ArtifactManifestSeed,
        workspace: ArtifactWorkspacePlan,
        limits: EncryptedWorkspaceResourceLimits,
        sync: Option<(&SharedMemoryBudget, usize)>,
        deadline: Deadline,
    ) -> Result<EncryptedWorkspacePublicationPlan<'_>> {
        deadline.check()?;
        self.store.require_writable()?;
        self.root.validate()?;
        crate::bound_manifest::ManifestBinding::Seed(seed).validate()?;
        let admission = self.encrypted_workspace_admission(workspace)?;
        if limits.maximum_live_readers < workspace.final_file_count as usize
            || limits.maximum_live_readers > MAX_ARTIFACT_FILES
        {
            return Err(limit("encrypted workspace reader limit is invalid"));
        }
        let seed_bytes = quote::json_bytes(seed)?;
        let control = seed_bytes
            .checked_mul(2)
            .and_then(|n| {
                n.checked_add(
                    8192 + std::mem::size_of::<EncryptedWorkspacePublicationPlan<'_>>()
                        + std::mem::size_of::<resources::WorkspaceResources>()
                        + 2 * std::mem::size_of::<usize>(),
                )
            })
            .ok_or_else(|| limit("encrypted workspace plan metadata quote overflows"))?;
        let memory = self.store.load_memory.budget().reserve(control)?;
        let quote = quote::costs(self, seed, admission, limits, sync, control)?;
        deadline.check()?;
        let resources = resources::WorkspaceResources::new(
            limits,
            quote,
            deadline,
            self.store.load_memory.clone(),
            memory,
        );
        Ok(EncryptedWorkspacePublicationPlan {
            store: self,
            seed: seed.clone(),
            workspace,
            quote,
            limits,
            sync: sync.map(|(memory, n)| (memory.clone(), n)),
            resources,
            deadline,
        })
    }
}

impl<'store> EncryptedWorkspacePublicationPlan<'store> {
    pub fn quote(&self) -> EncryptedWorkspaceResourceQuote {
        self.quote
    }
    pub fn deadline(&self) -> Deadline {
        self.deadline
    }
    pub fn seed(&self) -> &ArtifactManifestSeed {
        &self.seed
    }
    pub fn workspace(&self) -> ArtifactWorkspacePlan {
        self.workspace
    }
    pub fn require_original_store(&self, store: &EncryptedLocalArtifactStore) -> Result<()> {
        if !std::ptr::eq(self.store, store) {
            return Err(error(
                "ARTIFACT_PUBLICATION_SOURCE",
                "workspace plan belongs to a different original store",
            ));
        }
        Ok(())
    }
    pub fn preflight(&self) -> Result<()> {
        self.resources.check()?;
        let actual = quote::costs(
            self.store,
            &self.seed,
            self.store.encrypted_workspace_admission(self.workspace)?,
            self.limits,
            self.sync.as_ref().map(|(m, n)| (m, *n)),
            self.quote.control_bytes,
        )?;
        if actual != self.quote {
            return Err(error(
                "ARTIFACT_WORKSPACE_RESOURCE_LIMIT",
                "workspace resource quote changed",
            ));
        }
        // Simultaneous preflight is intentional: aliases and ancestor accounts
        // must see the combined peak rather than three sequential free probes.
        let load = self
            .store
            .store
            .load_memory
            .budget()
            .reserve(self.quote.load_memory - self.quote.control_bytes)?;
        let crypto = self
            .store
            .encryption_memory
            .reserve(self.quote.crypto_memory)?;
        let sync = self
            .sync
            .as_ref()
            .map(|(m, _)| m.reserve(self.quote.sync_memory))
            .transpose()?;
        drop((sync, crypto, load));
        self.resources.check()
    }
    pub fn publish_for_catalog(
        &self,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<PreparedEncryptedArtifactWorkspacePublication<'store>> {
        self.preflight()?;
        if producer.plan() != self.workspace {
            return Err(error(
                "ARTIFACT_WORKSPACE_RESOURCE_LIMIT",
                "workspace producer plan differs from physical quote",
            ));
        }
        producer.validate_seed(&self.seed)?;
        self.store.prepare_workspace_for_catalog_with_resources(
            self.seed.clone(),
            producer,
            self.sync.as_ref().map(|(m, n)| (m, *n)),
            Some(&self.resources),
        )
    }
    pub fn open_range(
        &self,
        publication: &PreparedEncryptedArtifactPublication<'_>,
        key: &ArtifactKey,
        logical_digest: &Digest,
        deadline: Deadline,
    ) -> Result<ArtifactRangeSnapshot> {
        self.resources.check()?;
        publication.require_original_store(self.store)?;
        if deadline > self.deadline
            || key != &self.seed.key
            || publication.receipt().logical_body().seed != self.seed
            || publication.receipt().logical_manifest_digest() != logical_digest
        {
            return Err(error(
                "ARTIFACT_WORKSPACE_RESOURCE_LIMIT",
                "workspace final loader binding differs from its plan",
            ));
        }
        self.resources
            .require_reader_capacity(self.workspace.final_file_count as usize)?;
        let binding = EncryptedArtifactPhysicalBinding::new(
            publication.receipt().manifest.body.format_version,
            publication.receipt().encrypted_manifest_digest().clone(),
        )?;
        self.store.open_range_bound_with_resources(
            key,
            &binding,
            Some(deadline),
            Some(&self.resources),
        )
    }
}
