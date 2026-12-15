use std::{
    fs,
    path::{Path, PathBuf},
};

use cognivium_common::{Digest, Result};
use cognivium_resource_governor::{
    DeviceCapacityPermit, DeviceIoGovernor, IoContext, filesystem_capacity,
    stream_io::metadata_result_operation,
};

use crate::{
    GenerationIntegrityRuntime, ReplicaGenerationManifest, bounded_json, capacity, corrupt, error,
    faults::{FaultPoint, Hooks},
    io,
    store::LocalReplicationConfig,
};

mod clone;
mod database_lease;
mod file_identity;
mod integrity;
mod integrity_build;
#[cfg(test)]
mod integrity_build_tests;
#[cfg(test)]
mod integrity_tests;
mod inventory;
mod lock;
mod reclamation;
mod repair_admission;
mod repair_contract;
mod repair_coverage;
mod repair_executor;
mod repair_file;
mod repair_ledger;
mod repair_local_source;
mod repair_merkle;
#[cfg(test)]
mod repair_merkle_process_tests;
mod repair_planner;
mod repair_publication;
#[cfg(test)]
mod repair_publication_tests;
mod repair_publish_audit;
mod repair_publish_journal;
mod repair_semantic;
mod repair_source;
mod repair_workspace;
mod scrub;
mod service;
#[cfg(test)]
mod tests;

pub use clone::GenerationCloneReceipt;
use inventory::VerifiedInventory;
use lock::ReplicaRootLock;
pub use reclamation::GenerationReclamationReceipt;
pub use repair_admission::{
    GENERATION_REPAIR_EXECUTION_PLAN_VERSION, GenerationRepairAdmission,
    GenerationRepairExecutionEnvironment, GenerationRepairExecutionLimits,
    GenerationRepairExecutionPlan, plan_generation_repair_execution,
};
pub use repair_executor::{
    GenerationRepairExecutionStep, GenerationRepairFileExecutionAction,
    GenerationRepairFileExecutionReceipt, GenerationRepairRangeExecutionReceipt,
};
pub use repair_ledger::{GenerationRepairWorkspacePhase, GenerationRepairWorkspaceProgress};
pub use repair_local_source::{
    LocalGenerationRepairExtentSession, LocalGenerationRepairExtentSource,
};
pub use repair_planner::{GenerationRepairPlanningLimits, GenerationRepairPlanningReceipt};
pub use repair_publication::{
    GenerationRepairPreparationReceipt, GenerationRepairPublicationReceipt,
};
pub use repair_semantic::{
    GENERATION_REPAIR_SEMANTIC_RECEIPT_VERSION, GENERATION_REPAIR_SEMANTIC_VERSION,
    GenerationRepairSemanticLimits, GenerationRepairSemanticProfile,
    GenerationRepairSemanticReceipt, GenerationRepairSemanticRequest,
    GenerationRepairSemanticVerifier, verify_repair_semantics,
};
pub use repair_source::{
    GENERATION_REPAIR_EXTENT_FORMAT_VERSION, GENERATION_REPAIR_MAX_RESPONSE_HEADER_BYTES,
    GENERATION_REPAIR_TRANSFER_FORMAT_VERSION, GenerationRepairExtentIdentity,
    GenerationRepairExtentMember, GenerationRepairExtentReader, GenerationRepairExtentRequest,
    GenerationRepairExtentResponse, GenerationRepairExtentSource,
    GenerationRepairExtentSourceIdentity, GenerationRepairManifestResponse, GenerationRepairSource,
    GenerationRepairTransferLayer, GenerationRepairTransferReceipt,
    ValidatedGenerationRepairExtent,
};
pub use repair_workspace::GenerationRepairWorkspace;
pub use scrub::{
    GenerationScrubBatchReceipt, GenerationScrubConfig, GenerationScrubFileMode,
    GenerationScrubSession,
};
pub use service::LocalGenerationReader;

/// Checks exact immutable member names and lengths without another payload
/// hash pass. Content proof remains the caller's separate responsibility.
pub fn verify_repair_candidate_namespace(
    root: &Path,
    manifest: &ReplicaGenerationManifest,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
) -> Result<()> {
    inventory::verify_repair_candidate_namespace(
        root,
        manifest,
        governor,
        IoContext::maintenance(),
        config.validate()?,
    )
    .map(|_| ())
}

const FORMAT_FILE: &str = "REPLICA-FORMAT";
const FORMAT_INITIAL_FILE: &str = "REPLICA-FORMAT.init";
const FORMAT_CONTENT: &[u8] = b"cognivium-replica-generation-store\nformat-version=1\n";
pub(super) const LOCK_FILE: &str = "REPLICA-LOCK";
pub(super) const SERVICE_LOCK_FILE: &str = "REPLICA-SERVICE-LOCK";
const CURRENT_FILE: &str = "REPLICA-CURRENT";
const CURRENT_NEXT_FILE: &str = "REPLICA-CURRENT.next";
const GENERATIONS_DIRECTORY: &str = "generations";
const STAGING_DIRECTORY: &str = "staging";
pub(super) const GENERATION_FILE: &str = "GENERATION.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledGeneration {
    pub path: PathBuf,
    pub manifest: ReplicaGenerationManifest,
}

/// Exclusive authority over one managed, offline replica root.
#[derive(Debug)]
pub struct LocalGenerationStore {
    root: PathBuf,
    generations: PathBuf,
    staging: PathBuf,
    governor: DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    integrity_runtime: Option<GenerationIntegrityRuntime>,
    _lock: ReplicaRootLock,
    publication_healthy: bool,
    hooks: Hooks,
}

#[derive(Debug)]
pub struct GenerationStaging {
    path: PathBuf,
    database: PathBuf,
    staging_parent: PathBuf,
    _capacity: Option<DeviceCapacityPermit>,
    clone_source_digest: Option<Digest>,
    clone_growth_reserve_bytes: Option<u64>,
    integrity: Option<StagedIntegrityBuild>,
    installed: bool,
}

#[derive(Debug)]
struct StagedIntegrityBuild {
    _policy_digest: Digest,
    generation_digest: Digest,
    payload_file_count: u64,
    payload_total_bytes: u64,
    integrity_file_count: u64,
    integrity_total_bytes: u64,
    _capacity: DeviceCapacityPermit,
}

impl LocalGenerationStore {
    pub fn initialize(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        Self::initialize_with_hooks(root, governor, config, None, Hooks::default())
    }

    pub fn initialize_with_integrity(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
    ) -> Result<Self> {
        Self::initialize_with_hooks(
            root,
            governor,
            config,
            Some(integrity_runtime),
            Hooks::default(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn initialize_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        controller: crate::FaultController,
    ) -> Result<Self> {
        Self::initialize_with_hooks(root, governor, config, None, Hooks { controller })
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn initialize_with_integrity_and_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
        controller: crate::FaultController,
    ) -> Result<Self> {
        Self::initialize_with_hooks(
            root,
            governor,
            config,
            Some(integrity_runtime),
            Hooks { controller },
        )
    }

    fn initialize_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: Option<GenerationIntegrityRuntime>,
        hooks: Hooks,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::create_directories(&root, &governor, context)?;
        io::require_real_directory(&root, &governor, context)?;
        let root_lock = ReplicaRootLock::acquire(&root, &governor, context)?;
        let generations = root.join(GENERATIONS_DIRECTORY);
        let staging = root.join(STAGING_DIRECTORY);
        ensure_directory(&generations, &root, &governor, context)?;
        ensure_directory(&staging, &root, &governor, context)?;
        publish_format(&root, &governor, context, config)?;
        let mut store = Self {
            root,
            generations,
            staging,
            governor,
            context,
            config,
            integrity_runtime,
            _lock: root_lock,
            publication_healthy: true,
            hooks,
        };
        store.recover_private_namespaces()?;
        store.validate_root()?;
        let _ = store.current()?;
        Ok(store)
    }

    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, config, None, Hooks::default(), true)
    }

    pub fn open_with_integrity(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
    ) -> Result<Self> {
        Self::open_with_hooks(
            root,
            governor,
            config,
            Some(integrity_runtime),
            Hooks::default(),
            true,
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        controller: crate::FaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, config, None, Hooks { controller }, true)
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn open_with_integrity_and_faults(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: GenerationIntegrityRuntime,
        controller: crate::FaultController,
    ) -> Result<Self> {
        Self::open_with_hooks(
            root,
            governor,
            config,
            Some(integrity_runtime),
            Hooks { controller },
            true,
        )
    }

    fn open_for_reclamation(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        Self::open_with_hooks(root, governor, config, None, Hooks::default(), false)
    }

    fn open_with_hooks(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
        integrity_runtime: Option<GenerationIntegrityRuntime>,
        hooks: Hooks,
        verify_current: bool,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        let config = config.validate()?;
        io::require_real_directory(&root, &governor, context)?;
        let root_lock = ReplicaRootLock::acquire(&root, &governor, context)?;
        validate_exact_file(
            &root.join(FORMAT_FILE),
            FORMAT_CONTENT,
            config.max_control_bytes,
            &governor,
            context,
        )?;
        let generations = root.join(GENERATIONS_DIRECTORY);
        let staging = root.join(STAGING_DIRECTORY);
        io::require_real_directory(&generations, &governor, context)?;
        io::require_real_directory(&staging, &governor, context)?;
        let mut store = Self {
            root,
            generations,
            staging,
            governor,
            context,
            config,
            integrity_runtime,
            _lock: root_lock,
            publication_healthy: true,
            hooks,
        };
        store.recover_private_namespaces()?;
        store.validate_root()?;
        if verify_current {
            let _ = store.current()?;
        }
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn begin_staging(&self) -> Result<GenerationStaging> {
        self.begin_staging_with_capacity(None)
    }

    fn begin_staging_with_capacity(
        &self,
        capacity: Option<DeviceCapacityPermit>,
    ) -> Result<GenerationStaging> {
        self.require_healthy()?;
        let path = self
            .staging
            .join(format!("install-{}", uuid::Uuid::now_v7()));
        io::create_directory(&path, &self.governor, self.context)?;
        let database = path.join("database");
        Ok(GenerationStaging {
            path,
            database,
            staging_parent: self.staging.clone(),
            _capacity: capacity,
            clone_source_digest: None,
            clone_growth_reserve_bytes: None,
            integrity: None,
            installed: false,
        })
    }

    pub fn current(&self) -> Result<Option<InstalledGeneration>> {
        self.require_healthy()?;
        current_generation(
            &self.root,
            &self.generations,
            &self.governor,
            self.context,
            self.config,
            self.integrity_runtime.as_ref(),
        )
    }

    pub fn publish(
        &mut self,
        mut staging: GenerationStaging,
        manifest: &ReplicaGenerationManifest,
    ) -> Result<InstalledGeneration> {
        self.require_healthy()?;
        staging.require_owner(&self.staging)?;
        manifest.validate()?;
        let name = manifest.generation_name()?;
        let current = self.current()?;
        if let Some(current) = &current
            && current.manifest.generation_digest == manifest.generation_digest
        {
            if current.manifest != *manifest {
                return Err(corrupt(
                    "replica generation digest collides with another manifest",
                ));
            }
            return Ok(current.clone());
        }
        validate_parent(current.as_ref(), manifest)?;
        staging.require_integrity_build(manifest)?;
        let _capacity = if manifest.integrity_file_count == 0 {
            self.reserve_publication_capacity()?
        } else {
            self.reserve_current_capacity()?
        };
        self.sync_generation_members(&staging.path, manifest)?;
        let verified = inventory::verify(
            &staging.path,
            manifest,
            &self.governor,
            self.context,
            self.config,
            self.integrity_runtime.as_ref(),
        )?;
        self.write_manifest(&staging.path, manifest)?;
        self.sync_generation_directories(&verified)?;

        let final_path = self.generations.join(&name);
        if io::rename_no_replace(&staging.path, &final_path, &self.governor, self.context)? {
            staging.installed = true;
            self.hooks.hit(FaultPoint::GenerationRenamed)?;
            io::sync_directory(&self.generations, &self.governor, self.context)?;
            self.hooks.hit(FaultPoint::GenerationsDirectorySynced)?;
        } else {
            let existing = self.load_generation(&name)?;
            if existing.manifest != *manifest {
                return Err(corrupt(
                    "replica generation name collides with different durable content",
                ));
            }
            io::remove_private(&staging.path);
            staging.installed = true;
        }
        // Reopen through the final namespace after every file and directory
        // sync. This is the target readback proof and precedes visibility.
        let installed = self.load_generation(&name)?;
        if installed.manifest != *manifest {
            return Err(corrupt(
                "installed replica generation differs before current publication",
            ));
        }
        self.publish_current(&name)?;
        Ok(installed)
    }

    fn load_generation(&self, name: &str) -> Result<InstalledGeneration> {
        load_generation(
            &self.generations,
            name,
            &self.governor,
            self.context,
            self.config,
            self.integrity_runtime.as_ref(),
        )
    }

    fn write_manifest(&self, root: &Path, manifest: &ReplicaGenerationManifest) -> Result<()> {
        let bytes =
            bounded_json::serialize(manifest, self.config.max_manifest_bytes).map_err(|value| {
                error(
                    "REPLICA_GENERATION_WRITE",
                    format!("replica generation serialization failed: {value}"),
                )
            })?;
        let path = root.join(GENERATION_FILE);
        let mut file = io::create_new_file(&path, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::GenerationManifestCreated)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::GenerationManifestWritten)?;
        io::sync_file(&file, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::GenerationManifestSynced)
    }
}

fn current_generation(
    root: &Path,
    generations: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    integrity_runtime: Option<&GenerationIntegrityRuntime>,
) -> Result<Option<InstalledGeneration>> {
    let Some(name) = current_generation_name(root, governor, context, config)? else {
        return Ok(None);
    };
    load_generation(
        generations,
        &name,
        governor,
        context,
        config,
        integrity_runtime,
    )
    .map(Some)
    .map_err(|value| {
        if value.code == "REPLICATION_PACKAGE_CORRUPT" {
            corrupt(format!("replica current generation is invalid: {value}"))
        } else {
            value
        }
    })
}

fn current_generation_name(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<Option<String>> {
    let path = root.join(CURRENT_FILE);
    if !io::path_exists(&path, governor, context)? {
        return Ok(None);
    }
    let bytes = io::read_bounded(
        &path,
        config.max_control_bytes,
        "replica current",
        governor,
        context,
    )?;
    parse_current(&bytes).map(Some)
}

fn load_generation(
    generations: &Path,
    name: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
    integrity_runtime: Option<&GenerationIntegrityRuntime>,
) -> Result<InstalledGeneration> {
    let installed = load_generation_manifest(generations, name, governor, context, config)?;
    inventory::verify(
        &installed.path,
        &installed.manifest,
        governor,
        context,
        config,
        integrity_runtime,
    )?;
    Ok(installed)
}

fn load_generation_manifest(
    generations: &Path,
    name: &str,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<InstalledGeneration> {
    validate_generation_name(name)?;
    let path = generations.join(name);
    io::require_real_directory(&path, governor, context)?;
    let bytes = io::read_bounded(
        &path.join(GENERATION_FILE),
        config.max_manifest_bytes,
        "generation manifest",
        governor,
        context,
    )?;
    let manifest: ReplicaGenerationManifest = serde_json::from_slice(&bytes)
        .map_err(|value| corrupt(format!("replica generation manifest is invalid: {value}")))?;
    manifest.validate()?;
    if manifest.generation_name()? != name {
        return Err(corrupt(
            "replica generation directory is not bound to its manifest",
        ));
    }
    Ok(InstalledGeneration { path, manifest })
}

impl LocalGenerationStore {
    fn sync_generation_members(
        &self,
        root: &Path,
        manifest: &ReplicaGenerationManifest,
    ) -> Result<()> {
        for member in &manifest.files {
            let file = io::open_regular(
                &root.join(&member.relative_path),
                &self.governor,
                self.context,
            )?;
            io::sync_file(&file, &self.governor, self.context)?;
            self.hooks.hit(FaultPoint::GenerationMemberSynced)?;
        }
        for (ordinal, member) in manifest.files.iter().enumerate() {
            if member.merkle.is_none() {
                continue;
            }
            let file = io::open_regular(
                &integrity::absolute_sidecar_path(root, ordinal)?,
                &self.governor,
                self.context,
            )?;
            io::sync_file(&file, &self.governor, self.context)?;
            self.hooks
                .hit(FaultPoint::GenerationIntegrityMemberSynced)?;
        }
        Ok(())
    }

    fn sync_generation_directories(&self, verified: &VerifiedInventory) -> Result<()> {
        for directory in &verified.directories_deepest_first {
            io::sync_directory(directory, &self.governor, self.context)?;
            self.hooks.hit(FaultPoint::GenerationDirectorySynced)?;
        }
        Ok(())
    }

    fn publish_current(&mut self, name: &str) -> Result<()> {
        let bytes = encode_current(name)?;
        let next = self.root.join(CURRENT_NEXT_FILE);
        if io::path_exists(&next, &self.governor, self.context)? {
            io::remove_file(&next, &self.governor, self.context)?;
            io::sync_directory(&self.root, &self.governor, self.context)?;
        }
        let mut pending = PendingFile::new(next.clone());
        let mut file = io::create_new_file(&next, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::CurrentNextCreated)?;
        io::write_bytes(&mut file, &bytes, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::CurrentNextWritten)?;
        io::sync_file(&file, &self.governor, self.context)?;
        self.hooks.hit(FaultPoint::CurrentNextSynced)?;
        drop(file);
        self.hooks.hit(FaultPoint::BeforeCurrentReplace)?;
        // From this point through root sync, visibility durability is unknown
        // after any error or unwind. Fence this instance before the syscall.
        self.publication_healthy = false;
        let publication = (|| {
            io::rename_replace(
                &next,
                &self.root.join(CURRENT_FILE),
                &self.governor,
                self.context,
            )?;
            pending.installed = true;
            self.hooks.hit(FaultPoint::CurrentReplaced)?;
            io::sync_directory(&self.root, &self.governor, self.context)?;
            self.hooks.hit(FaultPoint::RootDirectorySynced)
        })();
        if let Err(value) = publication {
            self.publication_healthy = false;
            return Err(publication_uncertain(value));
        }
        self.publication_healthy = true;
        Ok(())
    }

    fn reserve_publication_capacity(&self) -> Result<DeviceCapacityPermit> {
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let manifest = capacity::file_publication_upper_bound(
            self.config.max_manifest_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        let current = capacity::file_publication_upper_bound(
            self.config.max_control_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        let requested = manifest.checked_add(current).ok_or_else(|| {
            error(
                "REPLICATION_CAPACITY_LIMIT",
                "replica generation publication capacity overflows",
            )
        })?;
        self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    fn reserve_current_capacity(&self) -> Result<DeviceCapacityPermit> {
        let filesystem = metadata_result_operation(&self.governor, self.context, || {
            filesystem_capacity(&self.root)
        })?;
        let requested = capacity::file_publication_upper_bound(
            self.config.max_control_bytes,
            filesystem.allocation_unit_bytes,
        )?;
        self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            self.config.capacity_emergency_reserve_bytes,
        )
    }

    fn recover_private_namespaces(&mut self) -> Result<()> {
        let next = self.root.join(CURRENT_NEXT_FILE);
        if io::path_exists(&next, &self.governor, self.context)? {
            io::remove_file(&next, &self.governor, self.context)?;
            io::sync_directory(&self.root, &self.governor, self.context)?;
        }
        repair_publish_audit::discard_pending(self)?;
        let entries = read_directory(&self.staging, &self.governor, self.context)?;
        if entries.len() > self.config.max_inventory_entries {
            return Err(error(
                "REPLICATION_INVENTORY_LIMIT",
                "replica private staging inventory exceeds its configured bound",
            ));
        }
        let mut remove = Vec::new();
        let mut retired_journals = Vec::new();
        let mut publication_journals = std::collections::BTreeMap::new();
        for (name, path, kind) in &entries {
            if !kind.is_dir() || kind.is_symlink() {
                return Err(corrupt(
                    "replica staging contains an unknown or special entry",
                ));
            }
            match repair_publish_journal::classify_private_namespace(
                name,
                path,
                &self.governor,
                self.context,
                self.config,
            )? {
                Some(repair_publish_journal::PrivatePublicationNamespace::Initial) => {
                    remove.push(path.clone());
                }
                Some(repair_publish_journal::PrivatePublicationNamespace::Durable) => {
                    let digest = name
                        .strip_prefix(repair_publish_journal::REPAIR_PUBLICATION_PREFIX)
                        .ok_or_else(|| corrupt("repair publication journal name is invalid"))?;
                    let execution = Digest {
                        algorithm: "blake3".to_owned(),
                        value: digest.to_owned(),
                    };
                    let inspection = repair_publish_journal::inspect_journal(
                        &self.staging,
                        &execution,
                        &self.governor,
                        self.context,
                        self.config,
                    )?;
                    if publication_journals
                        .insert(digest.to_owned(), inspection)
                        .is_some()
                    {
                        return Err(corrupt(
                            "replica staging contains duplicate publication journals",
                        ));
                    }
                }
                None => {
                    if repair_publish_audit::is_retired_journal_name(name) {
                        let execution =
                            repair_publish_audit::validate_retired_namespace(name, path, self)?;
                        retired_journals.push((path.clone(), execution));
                    }
                }
            }
        }
        let current_ancestry = publication_journals
            .values()
            .any(|inspection| {
                inspection.phase == repair_publish_journal::RepairPublicationPhase::CurrentVisible
            })
            .then(|| repair_publish_journal::authenticated_current_ancestry(self))
            .transpose()?;
        for inspection in publication_journals.values_mut() {
            inspection.observed_phase =
                repair_publish_journal::validate_journal_filesystem_facts_with_ancestry(
                    self,
                    inspection,
                    current_ancestry.as_ref(),
                )?;
        }
        // Prove the complete private namespace before the first deletion.
        for (name, path, kind) in &entries {
            if !kind.is_dir() || kind.is_symlink() {
                return Err(corrupt(
                    "replica staging contains an unknown or special entry",
                ));
            }
            if repair_publish_journal::classify_private_namespace(
                name,
                path,
                &self.governor,
                self.context,
                self.config,
            )?
            .is_some()
            {
                continue;
            }
            if repair_publish_audit::is_retired_journal_name(name) {
                continue;
            }
            let publication = repair_publish_journal::execution_digest_from_workspace_name(name)
                .and_then(|digest| publication_journals.get(&digest.value));
            if publication.is_some_and(|journal| {
                journal.observed_phase
                    == repair_publish_journal::RepairPublicationPhase::ControlRemoved
            }) {
                continue;
            }
            match repair_workspace::classify_private_namespace(
                name,
                path,
                &self.governor,
                self.context,
                self.config,
            )? {
                Some(repair_workspace::PrivateRepairNamespace::Initial) => {
                    remove.push(path.clone());
                }
                Some(repair_workspace::PrivateRepairNamespace::Durable) => {}
                None if name.starts_with("install-") || reclamation::is_private_gc_name(name) => {
                    remove.push(path.clone());
                }
                None => {
                    return Err(corrupt(
                        "replica staging contains an unknown or special entry",
                    ));
                }
            }
        }
        let mut terminal = publication_journals
            .values()
            .filter(|inspection| {
                inspection.phase == repair_publish_journal::RepairPublicationPhase::CurrentVisible
                    && inspection.observed_phase
                        == repair_publish_journal::RepairPublicationPhase::CurrentVisible
            })
            .cloned()
            .map(|inspection| {
                let source =
                    repair_publish_journal::source_manifest_for_inspection(self, &inspection)?;
                Ok((
                    source.receiver.installed_head,
                    inspection.target_generation_name().to_owned(),
                    inspection.execution_digest.value.clone(),
                    inspection,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let _ = repair_publish_audit::validate_terminal_reclaim_count(
            terminal.len(),
            retired_journals.len(),
        )?;
        let latest_audit = repair_publish_audit::read(self)?;
        for (_, execution) in &retired_journals {
            if latest_audit
                .as_ref()
                .is_none_or(|audit| audit.execution_digest() != execution)
            {
                return Err(corrupt(
                    "repair retired journal is not bound to the latest durable audit",
                ));
            }
        }
        for path in remove {
            io::remove_directory_all(&path, &self.governor, self.context)?;
        }
        for (path, _) in retired_journals {
            repair_publish_audit::remove_retired_namespace(
                self,
                &path,
                &crate::faults::RepairPublicationHooks::default(),
            )?;
        }
        terminal.sort_by(|left, right| {
            (&left.0, &left.1, &left.2).cmp(&(&right.0, &right.1, &right.2))
        });
        for (_, _, _, inspection) in terminal {
            let previous_generation_name = repair_publication::generation_name_for_digest(
                self,
                inspection.basis_generation_digest(),
            )?;
            repair_publish_audit::confirm_and_reclaim(
                self,
                &inspection,
                &previous_generation_name,
                &crate::faults::RepairPublicationHooks::default(),
            )?;
        }
        io::sync_directory(&self.staging, &self.governor, self.context)
    }

    fn validate_root(&self) -> Result<()> {
        validate_root_layout(
            &self.root,
            &self.generations,
            &self.staging,
            &self.governor,
            self.context,
            self.config,
        )
    }

    fn require_healthy(&self) -> Result<()> {
        if self.publication_healthy {
            Ok(())
        } else {
            Err(error(
                "REPLICA_REOPEN_REQUIRED",
                "replica publication result is uncertain and must be reopened",
            ))
        }
    }
}

fn validate_root_layout(
    root: &Path,
    generations: &Path,
    staging: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    validate_root_container(root, staging, governor, context, config)?;
    let _ = validated_generation_entries(generations, governor, context, config)?;
    Ok(())
}

fn validate_root_container(
    root: &Path,
    staging: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    let entries = read_directory(root, governor, context)?;
    if entries.len() > config.max_inventory_entries {
        return Err(error(
            "REPLICATION_INVENTORY_LIMIT",
            "replica root inventory exceeds its configured limit",
        ));
    }
    for (name, _, kind) in entries {
        let valid = match name.as_str() {
            FORMAT_FILE
            | LOCK_FILE
            | SERVICE_LOCK_FILE
            | CURRENT_FILE
            | repair_publish_audit::REPAIR_AUDIT_FILE => kind.is_file() && !kind.is_symlink(),
            GENERATIONS_DIRECTORY | STAGING_DIRECTORY => kind.is_dir() && !kind.is_symlink(),
            scrub::storage::MAINTENANCE_DIRECTORY => kind.is_dir() && !kind.is_symlink(),
            _ => false,
        };
        if !valid {
            return Err(corrupt(
                "replica root contains an unknown, symbolic or special entry",
            ));
        }
    }
    io::require_real_directory(staging, governor, context)?;
    scrub::storage::validate_maintenance_layout(root, governor, context, config)
}

fn validated_generation_entries(
    generations: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<Vec<(String, PathBuf, fs::FileType)>> {
    let entries = read_directory(generations, governor, context)?;
    if entries.len() > config.max_inventory_entries {
        return Err(error(
            "REPLICATION_INVENTORY_LIMIT",
            "replica generation namespace exceeds its configured limit",
        ));
    }
    for (name, _, kind) in &entries {
        if validate_generation_name(name).is_err() || !kind.is_dir() || kind.is_symlink() {
            return Err(corrupt(
                "replica generation namespace contains an invalid or special entry",
            ));
        }
    }
    Ok(entries)
}

impl GenerationStaging {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn database_path(&self) -> &Path {
        &self.database
    }

    fn require_owner(&self, expected: &Path) -> Result<()> {
        if self.staging_parent == expected && self.path.parent() == Some(expected) {
            Ok(())
        } else {
            Err(error(
                "REPLICA_STAGING_OWNER",
                "replica staging capability belongs to another root",
            ))
        }
    }

    fn require_integrity_build(&self, manifest: &ReplicaGenerationManifest) -> Result<()> {
        match (&self.integrity, manifest.integrity_file_count) {
            (None, 0) => Ok(()),
            (Some(proof), count)
                if count != 0
                    && proof.generation_digest == manifest.generation_digest
                    && proof.payload_file_count == manifest.file_count
                    && proof.payload_total_bytes == manifest.total_bytes
                    && proof.integrity_file_count == manifest.integrity_file_count
                    && proof.integrity_total_bytes == manifest.integrity_total_bytes =>
            {
                Ok(())
            }
            _ => Err(error(
                "REPLICA_INTEGRITY_BUILD_REQUIRED",
                "Merkle generation manifest is not bound to this staging build",
            )),
        }
    }
}

impl Drop for GenerationStaging {
    fn drop(&mut self) {
        if !self.installed {
            io::remove_private(&self.path);
        }
    }
}

fn validate_parent(
    current: Option<&InstalledGeneration>,
    next: &ReplicaGenerationManifest,
) -> Result<()> {
    match current {
        None if next.parent_generation_digest.is_none() => Ok(()),
        Some(current)
            if next.parent_generation_digest.as_ref()
                == Some(&current.manifest.generation_digest)
                && next.receiver.installed_head > current.manifest.receiver.installed_head =>
        {
            if crate::generation_manifest::format_has_merkle(current.manifest.format_version)
                && !crate::generation_manifest::format_has_merkle(next.format_version)
            {
                return Err(error(
                    "REPLICA_GENERATION_CONFLICT",
                    "replica generation cannot downgrade from Merkle to flat integrity",
                ));
            }
            if current.manifest.validation_context_digest.is_some()
                && next.validation_context_digest.is_none()
            {
                return Err(error(
                    "REPLICA_GENERATION_CONFLICT",
                    "replica generation cannot remove its validation context",
                ));
            }
            Ok(())
        }
        _ => Err(error(
            "REPLICA_GENERATION_CONFLICT",
            "replica generation parent or installed head does not extend current",
        )),
    }
}

fn publication_uncertain(value: cognivium_common::StableError) -> cognivium_common::StableError {
    error(
        "REPLICA_PUBLICATION_UNCERTAIN",
        format!("replica current replacement durability is uncertain; reopen required: {value}"),
    )
}

fn ensure_directory(
    path: &Path,
    parent: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    if io::path_exists(path, governor, context)? {
        return io::require_real_directory(path, governor, context);
    }
    io::create_directory(path, governor, context)?;
    io::sync_directory(parent, governor, context)
}

fn publish_format(
    root: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
    config: LocalReplicationConfig,
) -> Result<()> {
    let final_path = root.join(FORMAT_FILE);
    if io::path_exists(&final_path, governor, context)? {
        return validate_exact_file(
            &final_path,
            FORMAT_CONTENT,
            config.max_control_bytes,
            governor,
            context,
        );
    }
    let initial = root.join(FORMAT_INITIAL_FILE);
    if io::path_exists(&initial, governor, context)? {
        io::remove_file(&initial, governor, context)?;
    }
    let mut file = io::create_new_file(&initial, governor, context)?;
    io::write_bytes(&mut file, FORMAT_CONTENT, governor, context)?;
    io::sync_file(&file, governor, context)?;
    drop(file);
    if !io::rename_no_replace(&initial, &final_path, governor, context)? {
        io::remove_file(&initial, governor, context)?;
    }
    io::sync_directory(root, governor, context)?;
    validate_exact_file(
        &final_path,
        FORMAT_CONTENT,
        config.max_control_bytes,
        governor,
        context,
    )
}

fn validate_exact_file(
    path: &Path,
    expected: &[u8],
    maximum: u64,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<()> {
    let actual = io::read_bounded(path, maximum, "replica format", governor, context)?;
    if actual == expected {
        Ok(())
    } else {
        Err(corrupt("replica root format is invalid"))
    }
}

fn encode_current(name: &str) -> Result<Vec<u8>> {
    validate_generation_name(name)?;
    Ok(format!("format-version=1\ngeneration={name}\n").into_bytes())
}

fn parse_current(bytes: &[u8]) -> Result<String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| corrupt("replica current is not valid restricted ASCII"))?;
    let Some(name) = text
        .strip_prefix("format-version=1\ngeneration=")
        .and_then(|value| value.strip_suffix('\n'))
    else {
        return Err(corrupt("replica current format is invalid"));
    };
    validate_generation_name(name)?;
    Ok(name.to_owned())
}

fn validate_generation_name(name: &str) -> Result<()> {
    let bytes = name.as_bytes();
    let valid = bytes.len() == 39
        && bytes.starts_with(b"g-")
        && bytes[2..22].iter().all(u8::is_ascii_digit)
        && bytes[22] == b'-'
        && bytes[23..]
            .iter()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase());
    if valid {
        Ok(())
    } else {
        Err(corrupt("replica generation name is invalid"))
    }
}

pub(super) fn read_directory(
    path: &Path,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Vec<(String, PathBuf, fs::FileType)>> {
    metadata_result_operation(governor, context, || {
        fs::read_dir(path)
            .map_err(crate::io_error)?
            .map(|entry| {
                let entry = entry.map_err(crate::io_error)?;
                let name = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| corrupt("replica directory entry is not UTF-8"))?;
                let kind = entry.file_type().map_err(crate::io_error)?;
                Ok((name, entry.path(), kind))
            })
            .collect()
    })
}

#[derive(Debug)]
struct PendingFile {
    path: PathBuf,
    installed: bool,
}

impl PendingFile {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            installed: false,
        }
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        if !self.installed {
            let _ = fs::remove_file(&self.path);
        }
    }
}
