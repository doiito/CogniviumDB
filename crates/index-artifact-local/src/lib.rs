#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use cognivium_common::{Digest, Result, StableError, io_errors::stable_io_error as map_io_error};
use cognivium_index_api::{
    ArtifactFile, ArtifactKey, ArtifactManifest, ArtifactManifestBody, ArtifactManifestSeed,
    ArtifactQuarantineReceipt, ArtifactRangeSnapshot, ArtifactSnapshot, ArtifactStore,
    ArtifactSweepReport,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext, IoGovernorConfig, current_io_context_or,
};
use uuid::Uuid;

mod bound_manifest;
mod capacity;
mod emitter_io;
mod encrypted_artifact;
mod export;
mod external_usage;
mod external_workspace;
mod file_source;
mod generation_lock;
mod io;
mod memory;
#[cfg(test)]
mod memory_budget_tests;
mod pending_final_sync;
#[cfg(test)]
mod performance;
mod protected_directory;
#[cfg(any(test, feature = "fault-injection"))]
mod publication_faults;
mod quarantine;
mod quarantine_inventory;
mod quarantine_namespace;
mod quarantine_preparation;
mod quarantine_purge;
mod quarantine_sweep;
#[cfg(test)]
mod quarantine_tests;
mod range_metrics;
mod range_open;
mod reclamation_claim;
#[cfg(any(test, feature = "fault-injection"))]
mod reclamation_faults;
mod reclamation_probe;
mod reclamation_recovery;
mod root_format;
mod staging;
pub use staging::metrics::{CleanupSnapshot, StagingCleanupSnapshot};
mod stream_publish;
pub use capacity::{ArtifactCapacityKind, ArtifactCapacityPlan, ArtifactCapacitySnapshot};
pub use encrypted_artifact::{
    AuthenticatedEncryptedArtifactManifest, EncryptedArtifactByteSource,
    EncryptedArtifactCatalogSnapshot, EncryptedArtifactExportSnapshot, EncryptedArtifactExportView,
    EncryptedArtifactFileExpectation, EncryptedArtifactKeyDependencySnapshot,
    EncryptedArtifactLimits, EncryptedArtifactPhysicalBinding, EncryptedArtifactPublicationReceipt,
    EncryptedArtifactReclamationSession, EncryptedArtifactReconcileReport,
    EncryptedArtifactReencryptionCandidateReceipt, EncryptedArtifactRootConfig,
    EncryptedArtifactWorkspacePublishedArtifacts, EncryptedExternalPublishedArtifacts,
    EncryptedLocalArtifactStore, EncryptedWorkspacePublicationPlan,
    EncryptedWorkspaceResourceLimits, EncryptedWorkspaceResourceQuote,
    PreparedEncryptedArtifactPublication, PreparedEncryptedArtifactReclamation,
    PreparedEncryptedArtifactReencryption, PreparedEncryptedArtifactReencryptionCandidate,
    PreparedEncryptedArtifactWorkspacePublication, PreparedEncryptedExternalPublication,
    PreparedEncryptedInterruptedPublication, TrustedEncryptedArtifactRoot,
};
pub use export::ArtifactExportView;
pub use memory::{ArtifactLoadMemory, ArtifactLoadMemorySnapshot};
#[cfg(any(test, feature = "fault-injection"))]
pub use publication_faults::{PublicationFaultController, PublishFailurePoint};
pub use range_metrics::ArtifactRangeReadSnapshot;
#[cfg(any(test, feature = "fault-injection"))]
pub use reclamation_faults::{ReclamationFaultController, ReclamationFaultPoint};

const MANIFEST_FILE: &str = "MANIFEST.json";
pub const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_ARTIFACT_FILES: usize = 4_096;
pub(crate) const MAX_ARTIFACT_FILENAME_BYTES: usize = 128;
const MAX_SWEEP_ENTRIES: u32 = 4_096;
pub const DEFAULT_ARTIFACT_LOAD_MEMORY_BYTES: usize = 1024 * 1024 * 1024 + 8 * 1024 * 1024;
pub const DEFAULT_MAX_ARTIFACT_FILE_BYTES: u64 = 1024 * 1024 * 1024 * 1024;
pub const DEFAULT_MAX_ARTIFACT_GENERATION_BYTES: u64 = 2 * 1024 * 1024 * 1024 * 1024;
pub const DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug)]
pub struct LocalArtifactStore {
    root: PathBuf,
    max_file_bytes: u64,
    max_generation_bytes: u64,
    capacity_emergency_reserve_bytes: u64,
    device_io: DeviceIoGovernor,
    capacity_counters: Arc<capacity::ArtifactCapacityCounters>,
    range_read_metrics: range_metrics::ArtifactRangeReadMetrics,
    load_memory: ArtifactLoadMemory,
    fallback_io_context: IoContext,
    read_only: bool,
    #[cfg(any(test, feature = "fault-injection"))]
    publication_faults: PublicationFaultController,
    #[cfg(any(test, feature = "fault-injection"))]
    reclamation_faults: ReclamationFaultController,
    #[cfg(test)]
    cleanup_fault: cognivium_testkit::fault::FaultController<
        cognivium_resource_governor::directory_cleanup::CleanupEvent,
    >,
    #[cfg(test)]
    tree_cleanup_fault: cognivium_testkit::fault::FaultController<
        cognivium_resource_governor::tree_cleanup::TreeCleanupEvent,
    >,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishFailureAction {
    Error,
    Panic,
    Exit,
}

impl LocalArtifactStore {
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        Self::open_with_governor(root, DeviceIoGovernor::new(IoGovernorConfig::default())?)
    }

    pub fn open_with_governor(
        root: impl Into<PathBuf>,
        device_io: DeviceIoGovernor,
    ) -> Result<Self> {
        Self::open_with_resources(
            root,
            device_io,
            ArtifactLoadMemory::isolated(DEFAULT_ARTIFACT_LOAD_MEMORY_BYTES),
        )
    }

    pub fn open_with_resources(
        root: impl Into<PathBuf>,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
    ) -> Result<Self> {
        Self::open_with_mode(
            root.into(),
            device_io,
            load_memory,
            false,
            root_format::NamespaceFormat::Plaintext,
        )
    }

    /// Opens an existing artifact namespace without creating or syncing any
    /// member. Empty optional directories may be absent in a backup image.
    pub fn open_existing_read_only_with_resources(
        root: impl Into<PathBuf>,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
    ) -> Result<Self> {
        Self::open_with_mode(
            root.into(),
            device_io,
            load_memory,
            true,
            root_format::NamespaceFormat::Plaintext,
        )
    }

    fn open_encrypted_writable_with_resources(
        root: PathBuf,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
    ) -> Result<Self> {
        let context = current_io_context_or(IoContext::maintenance());
        root_format::initialize_encrypted(&root, &device_io, context)?;
        Self::open_with_mode(
            root,
            device_io,
            load_memory,
            false,
            root_format::NamespaceFormat::Encrypted,
        )
    }

    fn open_encrypted_existing_read_only_with_resources(
        root: PathBuf,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
    ) -> Result<Self> {
        Self::open_with_mode(
            root,
            device_io,
            load_memory,
            true,
            root_format::NamespaceFormat::Encrypted,
        )
    }

    fn open_with_mode(
        root: PathBuf,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
        read_only: bool,
        format: root_format::NamespaceFormat,
    ) -> Result<Self> {
        let fallback_io_context = IoContext::maintenance();
        let context = current_io_context_or(fallback_io_context);
        root_format::validate(&root, &device_io, context, format)?;
        if read_only {
            let generations = root.join("generations");
            let quarantine = root.join("quarantine");
            let staging = root.join(staging::DIRECTORY);
            for path in [
                root.as_path(),
                generations.as_path(),
                quarantine.as_path(),
                staging.as_path(),
            ] {
                let metadata =
                    io::metadata(&device_io, context, || match fs::symlink_metadata(path) {
                        Ok(metadata) => Ok(Some(metadata)),
                        Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
                        Err(value) => Err(value),
                    })?;
                if let Some(metadata) = metadata
                    && (!metadata.is_dir() || metadata.file_type().is_symlink())
                {
                    return Err(error(
                        "ARTIFACT_CORRUPT",
                        "read-only artifact namespace contains a non-directory member",
                    ));
                }
            }
        } else {
            io::metadata(&device_io, context, || {
                fs::create_dir_all(root.join("generations"))
            })?;
            io::metadata(&device_io, context, || {
                fs::create_dir_all(root.join("quarantine"))
            })?;
            io::metadata(&device_io, context, || {
                fs::create_dir_all(root.join(staging::DIRECTORY))
            })?;
            io::sync_directory(&root, &device_io, context)?;
        }
        let store = Self {
            root,
            max_file_bytes: DEFAULT_MAX_ARTIFACT_FILE_BYTES,
            max_generation_bytes: DEFAULT_MAX_ARTIFACT_GENERATION_BYTES,
            capacity_emergency_reserve_bytes: DEFAULT_ARTIFACT_EMERGENCY_RESERVE_BYTES,
            device_io,
            capacity_counters: Arc::new(capacity::ArtifactCapacityCounters::default()),
            range_read_metrics: range_metrics::ArtifactRangeReadMetrics::default(),
            load_memory,
            fallback_io_context,
            read_only,
            #[cfg(any(test, feature = "fault-injection"))]
            publication_faults: Default::default(),
            #[cfg(any(test, feature = "fault-injection"))]
            reclamation_faults: Default::default(),
            #[cfg(test)]
            cleanup_fault: Default::default(),
            #[cfg(test)]
            tree_cleanup_fault: Default::default(),
        };
        if !read_only {
            store.initialize_staging()?;
        }
        Ok(store)
    }

    fn io_context(&self) -> IoContext {
        current_io_context_or(self.fallback_io_context)
    }

    fn require_writable(&self) -> Result<()> {
        if self.read_only {
            return Err(error(
                "ARTIFACT_READ_ONLY",
                "read-only artifact namespace cannot be modified",
            ));
        }
        Ok(())
    }

    pub fn load_memory_snapshot(&self) -> ArtifactLoadMemorySnapshot {
        self.load_memory.snapshot()
    }

    /// Borrows the fixed account used by actual artifact load admissions.
    /// Reservations also debit its existing ancestors; this does not create,
    /// replace or resize a pool. External workload reservations are visible in
    /// memory usage but do not increment artifact stage admission counters.
    pub fn load_memory_budget(&self) -> &cognivium_common::SharedMemoryBudget {
        self.load_memory.budget()
    }

    pub fn capacity_snapshot(&self) -> ArtifactCapacitySnapshot {
        self.capacity_counters.snapshot()
    }

    pub fn staging_cleanup_snapshot(&self) -> StagingCleanupSnapshot {
        self.capacity_counters.staging.snapshot()
    }

    pub fn range_read_snapshot(&self) -> ArtifactRangeReadSnapshot {
        self.range_read_metrics.snapshot()
    }

    pub fn with_limits(mut self, max_file_bytes: u64, max_generation_bytes: u64) -> Result<Self> {
        if max_file_bytes == 0 || max_generation_bytes == 0 || max_file_bytes > max_generation_bytes
        {
            return Err(error(
                "INVALID_ARTIFACT_LIMIT",
                "artifact limits are invalid",
            ));
        }
        self.max_file_bytes = max_file_bytes;
        self.max_generation_bytes = max_generation_bytes;
        Ok(self)
    }

    pub fn with_capacity_emergency_reserve_bytes(mut self, bytes: u64) -> Self {
        self.capacity_emergency_reserve_bytes = bytes;
        self
    }

    fn generation_path(&self, key: &ArtifactKey) -> Result<PathBuf> {
        validate_key(key)?;
        let index_digest = Digest::blake3(key.index_id.as_str().as_bytes());
        Ok(self.root.join("generations").join(format!(
            "i-{}-g-{:020}",
            index_digest.value, key.generation.0
        )))
    }

    #[cfg(test)]
    fn inject_once(&self, point: PublishFailurePoint) {
        self.inject(point, 1, PublishFailureAction::Error);
    }

    #[cfg(test)]
    fn inject(&self, point: PublishFailurePoint, occurrence: u64, action: PublishFailureAction) {
        let action = match action {
            PublishFailureAction::Error => cognivium_testkit::fault::FaultAction::Error,
            PublishFailureAction::Panic => cognivium_testkit::fault::FaultAction::Panic,
            PublishFailureAction::Exit => cognivium_testkit::fault::FaultAction::Exit,
        };
        self.publication_faults
            .arm(point, usize::try_from(occurrence).unwrap(), action)
            .unwrap();
    }

    #[cfg(any(test, feature = "fault-injection"))]
    fn maybe_fail(&self, point: PublishFailurePoint) -> Result<()> {
        self.publication_faults.hit(point).map_err(|_| {
            error(
                "ARTIFACT_INJECTED_FAILURE",
                format!("injected artifact I/O failure at {point:?}"),
            )
        })
    }

    fn quarantine_uncertain_publish(&self, final_path: &Path, context: IoContext) {
        quarantine::uncertain_publish(self, final_path, context);
    }
}

impl ArtifactStore for LocalArtifactStore {
    fn publish(
        &self,
        seed: ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<ArtifactManifest> {
        self.require_writable()?;
        let context = self.io_context();
        validate_key(&seed.key)?;
        validate_digest(&seed.descriptor_digest)?;
        validate_digest(&seed.config_digest)?;
        if files.is_empty() || files.len() > MAX_ARTIFACT_FILES {
            return Err(error(
                "INVALID_ARTIFACT",
                "artifact file count is outside the allowed range",
            ));
        }
        let mut metadata = BTreeMap::new();
        let mut total_bytes = 0_u64;
        for (name, bytes) in &files {
            validate_filename(name)?;
            let length = u64::try_from(bytes.len())
                .map_err(|_| error("ARTIFACT_LIMIT", "artifact file length overflow"))?;
            if length > self.max_file_bytes {
                return Err(error("ARTIFACT_LIMIT", "artifact file exceeds byte limit"));
            }
            total_bytes = total_bytes
                .checked_add(length)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "artifact byte count overflow"))?;
            if total_bytes > self.max_generation_bytes {
                return Err(error(
                    "ARTIFACT_LIMIT",
                    "artifact generation exceeds byte limit",
                ));
            }
            metadata.insert(
                name.clone(),
                ArtifactFile {
                    bytes: length,
                    digest: Digest::blake3(bytes),
                },
            );
        }
        let body = ArtifactManifestBody {
            seed,
            files: metadata,
            total_bytes,
        };
        let body_bytes = serde_json::to_vec(&body).map_err(json_error)?;
        let manifest = ArtifactManifest {
            manifest_digest: Digest::blake3(&body_bytes),
            body,
        };
        let manifest_bytes = serde_json::to_vec_pretty(&manifest).map_err(json_error)?;
        if manifest_bytes.len() > MAX_MANIFEST_BYTES {
            return Err(error(
                "ARTIFACT_LIMIT",
                "artifact manifest exceeds byte limit",
            ));
        }
        let final_path = self.generation_path(&manifest.body.seed.key)?;
        if final_path.exists() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let _capacity = capacity::reserve_buffered(
            manifest.body.files.values().map(|file| file.bytes),
            u64::try_from(manifest_bytes.len())
                .map_err(|_| error("ARTIFACT_LIMIT", "artifact manifest length overflow"))?,
            &self.root,
            &self.device_io,
            context,
            self.capacity_emergency_reserve_bytes,
            &self.capacity_counters,
        )?;
        let staging = staging::OwnedStaging::create(self, context)?;
        (|| {
            for (name, bytes) in &files {
                #[cfg(any(test, feature = "fault-injection"))]
                self.maybe_fail(PublishFailurePoint::FileSync)?;
                io::write_new_synced(&staging.path.join(name), bytes, &self.device_io, context)?;
            }
            #[cfg(any(test, feature = "fault-injection"))]
            self.maybe_fail(PublishFailurePoint::FileSync)?;
            io::write_new_synced(
                &staging.path.join(MANIFEST_FILE),
                &manifest_bytes,
                &self.device_io,
                context,
            )?;
            staging.install(&final_path)?;
            Ok(manifest)
        })()
    }

    fn publish_streaming(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn cognivium_index_api::ArtifactSetProducer>,
    ) -> Result<ArtifactManifest> {
        self.require_writable()?;
        self.publish_streaming_generation(seed, producer)
    }

    fn publish_external(
        &self,
        seed: ArtifactManifestSeed,
        source: &mut dyn cognivium_index_api::IndexDeltaSource,
        plan: cognivium_index_api::ExternalBuildPlan,
        builder: Box<dyn cognivium_index_api::ExternalIndexBuilder>,
    ) -> Result<cognivium_index_api::ExternalPublishedArtifacts> {
        self.require_writable()?;
        self.publish_external_generation(seed, source, plan, builder)
    }

    fn publish_workspace(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn cognivium_index_api::ArtifactWorkspaceProducer>,
    ) -> Result<cognivium_index_api::ArtifactWorkspacePublishedArtifacts> {
        self.require_writable()?;
        self.publish_workspace_generation(seed, producer)
    }

    fn workspace_sync_memory_bytes(
        &self,
        plan: cognivium_index_api::ArtifactWorkspacePlan,
        participants: usize,
    ) -> Result<usize> {
        pending_final_sync::required_memory_bytes(
            external_workspace::validate_publication_plan(self, plan)?,
            participants,
        )
    }

    fn publish_workspace_with_sync(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn cognivium_index_api::ArtifactWorkspaceProducer>,
        memory: &cognivium_common::SharedMemoryBudget,
        participants: usize,
    ) -> Result<cognivium_index_api::ArtifactWorkspacePublishedArtifacts> {
        self.require_writable()?;
        self.publish_workspace_generation_synced(seed, producer, memory, participants)
    }

    fn open(&self, key: &ArtifactKey, expected_manifest: &Digest) -> Result<ArtifactSnapshot> {
        let context = self.io_context();
        let view = self.export_view(key, expected_manifest)?;
        let directory = self.generation_path(key)?;
        let reservation = self.load_memory.reserve_snapshot(memory::snapshot_charge(
            view.manifest.body.total_bytes,
            view.manifest_encoded_bytes,
            view.manifest.body.files.len(),
        )?)?;
        let ArtifactExportView {
            manifest,
            files: export_files,
            _generation_guard: generation_guard,
            ..
        } = view;
        drop(export_files);
        let mut files = BTreeMap::new();
        for (name, metadata) in &manifest.body.files {
            let bytes = io::read_bounded_accounted(
                &directory.join(name),
                self.max_file_bytes,
                &self.device_io,
                context,
                &reservation,
            )?;
            if bytes.len() as u64 != metadata.bytes || Digest::blake3(&bytes) != metadata.digest {
                return Err(error(
                    "ARTIFACT_CORRUPT",
                    "artifact file verification failed",
                ));
            }
            files.insert(name.clone(), bytes);
        }
        // Eager payloads are now completely owned and verified in memory.
        drop(generation_guard);
        Ok(ArtifactSnapshot::with_memory_owner(
            manifest,
            files,
            reservation,
        ))
    }

    fn open_range(
        &self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
    ) -> Result<ArtifactRangeSnapshot> {
        self.open_range_snapshot(key, expected_manifest)
    }

    fn contains(&self, key: &ArtifactKey) -> Result<bool> {
        let path = self.generation_path(key)?;
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => Ok(true),
            Ok(_) => Err(error(
                "ARTIFACT_CORRUPT",
                "artifact generation is not a regular directory",
            )),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(value) => Err(io_error(value)),
        }
    }

    fn contains_with_budget(
        &self,
        key: &ArtifactKey,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<bool> {
        validate_key(key)?;
        budget.consume_candidates(1)?;
        let charge = generation_lock::GenerationProtection::path_bytes_bound(self)?
            .checked_add(1024)
            .ok_or_else(|| error("ARTIFACT_MEMORY_SIZE", "presence working charge overflows"))?;
        let _memory = self.load_memory.reserve_reconcile(charge)?;
        let path = self.generation_path(key)?;
        let present = io::metadata_with_deadline(
            &self.device_io,
            self.io_context(),
            Some(budget.deadline()),
            || match fs::symlink_metadata(&path) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(value) if value.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(value) => Err(value),
            },
        )?;
        budget.check_deadline()?;
        match present {
            Some(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => Ok(true),
            Some(_) => Err(error(
                "ARTIFACT_CORRUPT",
                "generation is not a real directory",
            )),
            None => Ok(false),
        }
    }

    fn quarantine(&self, key: &ArtifactKey, reason: &str) -> Result<ArtifactQuarantineReceipt> {
        self.require_writable()?;
        quarantine::move_generation(self, key, reason)
    }

    fn prepare_quarantine(
        &self,
        key: &ArtifactKey,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactQuarantinePreparation + '_>> {
        Ok(Box::new(quarantine_preparation::PreparedQuarantine::new(
            self, key,
        )?))
    }

    fn claim_reclamation(
        &self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactReclamationClaim + '_>> {
        Ok(Box::new(reclamation_claim::BoundReclamationClaim::acquire(
            self,
            key,
            expected_manifest,
            budget,
        )?))
    }

    fn probe_reclamation(
        &self,
        key: &ArtifactKey,
        expected_manifest: &Digest,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<cognivium_index_api::ArtifactReclamationAvailability> {
        reclamation_probe::probe(self, key, expected_manifest, budget)
    }

    fn sweep_quarantine(&self, before_unix_millis: u64, limit: u32) -> Result<ArtifactSweepReport> {
        quarantine_sweep::legacy(self, before_unix_millis, limit)
    }

    fn claim_interrupted_publication(
        &self,
        seed: &ArtifactManifestSeed,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactReclamationClaim + '_>> {
        Ok(Box::new(
            reclamation_claim::BoundReclamationClaim::acquire_interrupted(self, seed, budget)?,
        ))
    }

    fn begin_quarantine_sweep<'a>(
        &'a self,
        before_unix_millis: u64,
        limit: u32,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactQuarantineSweep + 'a>> {
        Ok(Box::new(quarantine_sweep::SweepOwner::begin(
            self,
            before_unix_millis,
            limit,
            budget,
        )?))
    }

    fn begin_owned_quarantine_sweep(
        &self,
        before_unix_millis: u64,
        limit: u32,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactQuarantineSweep + 'static>> {
        Ok(Box::new(quarantine_sweep::SweepOwner::begin_owned(
            self,
            before_unix_millis,
            limit,
            budget,
        )?))
    }

    fn begin_background_quarantine_sweep(
        &self,
        before_unix_millis: u64,
        batch_limit: u32,
        budget: &mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactQuarantineSweep + 'static>> {
        Ok(Box::new(quarantine_sweep::SweepOwner::begin_background(
            self,
            before_unix_millis,
            batch_limit,
            budget,
        )?))
    }

    fn begin_reclamation_recovery<'a>(
        &'a self,
        budget: &'a mut cognivium_common::ResourceBudget,
    ) -> Result<Box<dyn cognivium_index_api::ArtifactReclamationRecovery + 'a>> {
        Ok(Box::new(reclamation_recovery::RecoverySession::begin(
            self, budget,
        )?))
    }
}

fn system_time_millis(value: SystemTime) -> Result<u64> {
    value
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("ARTIFACT_TIME", "filesystem time is before the Unix epoch"))?
        .as_millis()
        .try_into()
        .map_err(|_| error("ARTIFACT_TIME", "filesystem time exceeds u64 milliseconds"))
}

fn validate_key(key: &ArtifactKey) -> Result<()> {
    if key.generation.0 == 0 || key.index_id.as_str().len() > 4096 {
        Err(error("INVALID_ARTIFACT_KEY", "artifact key is invalid"))
    } else {
        Ok(())
    }
}

fn validate_filename(name: &str) -> Result<()> {
    let path = Path::new(name);
    if name.is_empty()
        || name.len() > MAX_ARTIFACT_FILENAME_BYTES
        || path.components().count() != 1
        || !matches!(path.components().next(), Some(Component::Normal(_)))
        || name == MANIFEST_FILE
        || !name
            .chars()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, '.' | '_' | '-'))
    {
        Err(error(
            "INVALID_ARTIFACT_PATH",
            "artifact filename must be one safe relative component",
        ))
    } else {
        Ok(())
    }
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest.value.bytes().all(|value| value.is_ascii_hexdigit())
    {
        Err(error(
            "INVALID_ARTIFACT_DIGEST",
            "artifact digest must be a canonical blake3 digest",
        ))
    } else {
        Ok(())
    }
}

fn io_error(value: std::io::Error) -> StableError {
    map_io_error("ARTIFACT_IO", value)
}

fn json_error(value: serde_json::Error) -> StableError {
    error("ARTIFACT_FORMAT", value.to_string())
}

fn error(code: impl Into<String>, message: impl Into<String>) -> StableError {
    StableError::new(code, message)
}

#[cfg(test)]
mod tests {
    mod generation_pins;
    #[cfg(unix)]
    mod generation_process;
    use super::*;
    use cognivium_common::SharedMemoryBudget;
    use cognivium_index_api::{ArtifactManifestSeed, FormatVersion, IndexWatermark};
    use cognivium_resource_governor::IoClass;
    use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};

    pub(super) fn artifact_key(generation: u64) -> ArtifactKey {
        ArtifactKey {
            index_id: IndexId::parse("search-primary").unwrap(),
            generation: Generation(generation),
        }
    }

    pub(super) fn seed(generation: u64) -> ArtifactManifestSeed {
        ArtifactManifestSeed {
            format: FormatVersion { major: 1, minor: 0 },
            key: artifact_key(generation),
            provider: ProviderId::parse("test.persistent").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: IndexWatermark {
                base_seq: CommitSeq(10),
                delta_seq: CommitSeq(12),
                schema_generation: Generation(3),
                policy_generation: Generation(4),
            },
        }
    }

    pub(super) fn files() -> BTreeMap<String, Vec<u8>> {
        BTreeMap::from([
            ("dictionary.bin".to_owned(), b"alpha\nbeta".to_vec()),
            ("postings.bin".to_owned(), vec![1, 2, 3, 5, 8]),
        ])
    }

    #[test]
    fn readonly_artifact_open_never_creates_or_mutates_members() {
        let parent = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let absent = parent.path().join("absent");
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let memory = ArtifactLoadMemory::isolated(DEFAULT_ARTIFACT_LOAD_MEMORY_BYTES);
        let empty = LocalArtifactStore::open_existing_read_only_with_resources(
            &absent,
            governor.clone(),
            memory.clone(),
        )
        .unwrap();
        assert!(!empty.contains(&artifact_key(1)).unwrap());
        assert!(!absent.exists());

        let root = parent.path().join("artifacts");
        let writer =
            LocalArtifactStore::open_with_resources(&root, governor.clone(), memory.clone())
                .unwrap();
        let manifest = writer.publish(seed(1), files()).unwrap();
        let manifest_path = writer
            .generation_path(&artifact_key(1))
            .unwrap()
            .join(MANIFEST_FILE);
        drop(writer);
        let before = std::fs::read(&manifest_path).unwrap();
        let reader =
            LocalArtifactStore::open_existing_read_only_with_resources(&root, governor, memory)
                .unwrap();
        assert_eq!(
            reader
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap()
                .files,
            files()
        );
        assert_eq!(
            reader.publish(seed(2), files()).unwrap_err().code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(
            reader
                .quarantine(&artifact_key(1), "test")
                .unwrap_err()
                .code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(
            reader.sweep_quarantine(0, 1).unwrap_err().code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(
            reader
                .begin_quarantine_sweep(
                    0,
                    1,
                    &mut cognivium_common::ResourceBudget::new(
                        1,
                        0,
                        cognivium_common::Deadline::unbounded(),
                    ),
                )
                .unwrap_err()
                .code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(std::fs::read(manifest_path).unwrap(), before);
        let mut owned_budget =
            cognivium_common::ResourceBudget::new(1, 0, cognivium_common::Deadline::unbounded());
        let before = reader.device_io.snapshot();
        assert_eq!(
            reader
                .begin_owned_quarantine_sweep(0, 1, &mut owned_budget)
                .unwrap_err()
                .code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(owned_budget.remaining_candidates(), 1);
        assert_eq!(reader.device_io.snapshot(), before);
        assert_eq!(
            reader
                .begin_background_quarantine_sweep(0, 1, &mut owned_budget)
                .unwrap_err()
                .code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(owned_budget.remaining_candidates(), 1);
        assert_eq!(reader.device_io.snapshot(), before);
        assert!(!reader.generation_path(&artifact_key(2)).unwrap().exists());
    }

    #[test]
    fn publish_open_is_verified_and_deterministic() {
        let first_directory = tempfile::tempdir().unwrap();
        let first_store = LocalArtifactStore::open(first_directory.path()).unwrap();
        let first = first_store.publish(seed(1), files()).unwrap();
        let snapshot = first_store
            .open(&artifact_key(1), &first.manifest_digest)
            .unwrap();
        assert_eq!(snapshot.manifest, first);
        assert_eq!(snapshot.files, files());
        assert_eq!(snapshot.manifest.body.total_bytes, 15);

        let second_directory = tempfile::tempdir().unwrap();
        let second_store = LocalArtifactStore::open(second_directory.path()).unwrap();
        let second = second_store.publish(seed(1), files()).unwrap();
        assert_eq!(first.manifest_digest, second.manifest_digest);
    }

    #[test]
    fn buffered_capacity_rejects_before_namespace_and_retry_succeeds() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_with_governor(root.path(), governor.clone())
            .unwrap()
            .with_capacity_emergency_reserve_bytes(1);
        let held = governor
            .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
            .unwrap();

        let artifact_seed = seed(41);
        let rejected = store.publish(artifact_seed.clone(), files()).unwrap_err();
        assert_eq!(rejected.code, "DEVICE_CAPACITY");
        assert!(rejected.retryable);
        assert!(!store.contains(&artifact_seed.key).unwrap());
        assert_eq!(
            fs::read_dir(root.path().join("generations"))
                .unwrap()
                .count(),
            0
        );
        let rejected_capacity = store.capacity_snapshot();
        assert_eq!(rejected_capacity.buffered_admissions, 0);
        assert_eq!(rejected_capacity.rejections, 1);

        drop(held);
        store.publish(artifact_seed.clone(), files()).unwrap();
        assert!(store.contains(&artifact_seed.key).unwrap());
        let admitted_capacity = store.capacity_snapshot();
        assert_eq!(admitted_capacity.buffered_admissions, 1);
        assert_eq!(admitted_capacity.rejections, 1);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }

    #[test]
    fn export_view_preserves_original_manifest_bytes_and_exposes_payload_proofs() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        let view = store
            .export_view(&artifact_key(1), &manifest.manifest_digest)
            .unwrap();
        assert_eq!(view.manifest, manifest);
        assert_eq!(view.files.len(), 3);
        for (relative, (path, integrity)) in &view.files {
            assert_eq!(path, &directory.path().join(relative));
            let bytes = fs::read(path).unwrap();
            assert_eq!(integrity.bytes, bytes.len() as u64);
            assert_eq!(integrity.digest, Digest::blake3(&bytes));
        }
        let path = store
            .generation_path(&artifact_key(1))
            .unwrap()
            .join("postings.bin");
        fs::write(&path, [8, 5, 3, 2, 1]).unwrap();
        // Metadata export is not payload verification: the copy consumer must use
        // the original expected digest and reject these same-length damaged bytes.
        let view = store
            .export_view(&artifact_key(1), &manifest.manifest_digest)
            .unwrap();
        let proof = view.files.values().find(|(file, _)| file == &path).unwrap();
        assert_ne!(proof.1.digest, Digest::blake3(&fs::read(&path).unwrap()));
        assert!(
            store
                .open(&artifact_key(1), &manifest.manifest_digest)
                .is_err()
        );
    }

    #[test]
    fn governed_io_is_chunked_accounted_and_routed_by_workload() {
        let directory = tempfile::tempdir().unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_inflight_operations: 1,
            max_inflight_bytes: 16,
            max_request_bytes: 16,
            ..Default::default()
        })
        .unwrap();
        let store =
            LocalArtifactStore::open_with_governor(directory.path(), governor.clone()).unwrap();
        let baseline = governor.snapshot().unwrap();

        let manifest = store.publish(seed(1), files()).unwrap();
        let manifest_bytes = fs::metadata(
            store
                .generation_path(&artifact_key(1))
                .unwrap()
                .join(MANIFEST_FILE),
        )
        .unwrap()
        .len();
        let published = governor.snapshot().unwrap();
        let baseline_maintenance = &baseline.classes[&IoClass::Maintenance];
        let publish_maintenance = &published.classes[&IoClass::Maintenance];
        assert_eq!(
            publish_maintenance.completed_bytes_total - baseline_maintenance.completed_bytes_total,
            15 + manifest_bytes
        );
        assert!(
            publish_maintenance.data_admitted_total - baseline_maintenance.data_admitted_total > 3
        );
        assert!(
            publish_maintenance.metadata_admitted_total
                > baseline_maintenance.metadata_admitted_total
        );

        {
            let _scope = IoContext::commit_recovery().enter().unwrap();
            let snapshot = store
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap();
            assert_eq!(snapshot.files, files());
        }
        let opened = governor.snapshot().unwrap();
        assert_eq!(
            opened.classes[&IoClass::CommitRecovery].completed_bytes_total,
            15 + manifest_bytes
        );

        {
            let _scope = IoContext::bulk().enter().unwrap();
            store
                .export_view(&artifact_key(1), &manifest.manifest_digest)
                .unwrap();
        }
        let exported = governor.snapshot().unwrap();
        assert_eq!(
            exported.classes[&IoClass::Bulk].completed_bytes_total,
            manifest_bytes
        );
        assert_eq!(exported.inflight_operations, 0);
        assert_eq!(exported.inflight_bytes, 0);
    }

    #[test]
    fn artifact_memory_rejects_before_content_or_payload_io_and_clone_pins_once() {
        let directory = tempfile::tempdir().unwrap();
        let writer = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = writer.publish(seed(1), files()).unwrap();
        let manifest_path = writer
            .generation_path(&artifact_key(1))
            .unwrap()
            .join(MANIFEST_FILE);
        let manifest_bytes = usize::try_from(fs::metadata(manifest_path).unwrap().len()).unwrap();

        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let manifest_rejected = ArtifactLoadMemory::isolated(1);
        let store = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor.clone(),
            manifest_rejected.clone(),
        )
        .unwrap();
        let baseline =
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total;
        let error = store
            .export_view(&artifact_key(1), &manifest.manifest_digest)
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert!(error.retryable);
        assert_eq!(
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total,
            baseline
        );
        assert_eq!(manifest_rejected.snapshot().rejections, 1);
        assert_eq!(manifest_rejected.snapshot().generation_guard_admissions, 0);
        assert_eq!(manifest_rejected.snapshot().manifest_admissions, 0);
        assert_eq!(manifest_rejected.snapshot().snapshot_admissions, 0);
        assert_eq!(manifest_rejected.snapshot().memory.used, 0);

        let manifest_charge = memory::manifest_working_charge(manifest_bytes).unwrap();
        let guard_charge = generation_lock::GenerationProtection::charge(
            &store.generation_path(&artifact_key(1)).unwrap(),
        )
        .unwrap();
        let snapshot_rejected = ArtifactLoadMemory::isolated(manifest_charge + guard_charge);
        let store = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor.clone(),
            snapshot_rejected.clone(),
        )
        .unwrap();
        let baseline =
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total;
        let error = store
            .open(&artifact_key(1), &manifest.manifest_digest)
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert_eq!(
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total
                - baseline,
            manifest_bytes as u64
        );
        assert_eq!(snapshot_rejected.snapshot().rejections, 1);
        assert_eq!(snapshot_rejected.snapshot().generation_guard_admissions, 1);
        assert_eq!(snapshot_rejected.snapshot().manifest_admissions, 1);
        assert_eq!(snapshot_rejected.snapshot().snapshot_admissions, 0);
        assert_eq!(snapshot_rejected.snapshot().memory.used, 0);

        let charge = memory::snapshot_charge(
            manifest.body.total_bytes,
            manifest_bytes,
            manifest.body.files.len(),
        )
        .unwrap();
        let open_peak = charge + guard_charge;
        let one_short = ArtifactLoadMemory::isolated(open_peak - 1);
        let rejected = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor.clone(),
            one_short.clone(),
        )
        .unwrap();
        let baseline =
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total;
        assert_eq!(
            rejected
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_MEMORY"
        );
        assert_eq!(
            governor.snapshot().unwrap().classes[&IoClass::Maintenance].completed_bytes_total
                - baseline,
            manifest_bytes as u64,
        );
        assert_eq!(one_short.snapshot().generation_guard_admissions, 1);
        assert_eq!(one_short.snapshot().manifest_admissions, 1);
        assert_eq!(one_short.snapshot().snapshot_admissions, 0);
        assert_eq!(one_short.snapshot().rejections, 1);
        assert_eq!(one_short.snapshot().memory.used, 0);

        let parent = SharedMemoryBudget::new(open_peak);
        let admitted = ArtifactLoadMemory::new(parent.child(open_peak));
        let store = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor,
            admitted.clone(),
        )
        .unwrap();
        let snapshot = store
            .open(&artifact_key(1), &manifest.manifest_digest)
            .unwrap();
        assert_eq!(snapshot.files, files());
        assert_eq!(admitted.snapshot().generation_guard_admissions, 1);
        assert_eq!(admitted.snapshot().memory.peak, open_peak);
        assert_eq!(admitted.snapshot().memory.used, charge);
        assert_eq!(admitted.snapshot().manifest_admissions, 1);
        assert_eq!(admitted.snapshot().snapshot_admissions, 1);
        assert_eq!(parent.usage().used, charge);
        let clone = snapshot.clone();
        assert_eq!(admitted.snapshot().memory.used, charge);
        drop(snapshot);
        assert_eq!(admitted.snapshot().memory.used, charge);
        drop(clone);
        assert_eq!(admitted.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn published_generation_is_immutable() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        store.publish(seed(1), files()).unwrap();
        let error = store.publish(seed(1), files()).unwrap_err();
        assert_eq!(error.code, "ARTIFACT_EXISTS");
    }

    #[test]
    fn injected_publish_failures_never_expose_partial_generations() {
        for point in [
            PublishFailurePoint::FileSync,
            PublishFailurePoint::TemporaryDirectorySync,
            PublishFailurePoint::Rename,
            PublishFailurePoint::ParentDirectorySync,
            PublishFailurePoint::StagingDirectorySync,
        ] {
            let directory = tempfile::tempdir().unwrap();
            let store = LocalArtifactStore::open(directory.path()).unwrap();
            store.inject_once(point);
            assert_eq!(
                store.publish(seed(1), files()).unwrap_err().code,
                "ARTIFACT_INJECTED_FAILURE"
            );
            assert!(
                fs::read_dir(directory.path().join("generations"))
                    .unwrap()
                    .next()
                    .is_none(),
                "failure at {point:?} exposed a generation"
            );
            let manifest = store.publish(seed(1), files()).unwrap();
            assert!(
                store
                    .open(&artifact_key(1), &manifest.manifest_digest)
                    .is_ok()
            );
        }
    }

    #[test]
    fn rejects_unsafe_names_and_resource_limit_violations() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path())
            .unwrap()
            .with_limits(4, 8)
            .unwrap();
        let unsafe_files = BTreeMap::from([("../escape".to_owned(), vec![1])]);
        assert_eq!(
            store.publish(seed(1), unsafe_files).unwrap_err().code,
            "INVALID_ARTIFACT_PATH"
        );
        assert_eq!(
            store.publish(seed(2), files()).unwrap_err().code,
            "ARTIFACT_LIMIT"
        );
    }

    #[test]
    fn detects_wrong_manifest_file_tampering_and_unexpected_entries() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        assert_eq!(
            store
                .open(&artifact_key(1), &Digest::blake3(b"wrong"))
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );

        let path = store.generation_path(&artifact_key(1)).unwrap();
        fs::write(path.join("postings.bin"), b"tampered").unwrap();
        assert_eq!(
            store
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );

        let second = store.publish(seed(2), files()).unwrap();
        let second_path = store.generation_path(&artifact_key(2)).unwrap();
        fs::write(second_path.join("unexpected.bin"), b"extra").unwrap();
        assert_eq!(
            store
                .open(&artifact_key(2), &second.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[test]
    fn open_enforces_current_resource_limits_before_loading_files() {
        let directory = tempfile::tempdir().unwrap();
        let writer = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = writer.publish(seed(1), files()).unwrap();
        let constrained = LocalArtifactStore::open(directory.path())
            .unwrap()
            .with_limits(4, 8)
            .unwrap();
        assert_eq!(
            constrained
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[test]
    fn quarantine_removes_generation_from_read_path() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        let receipt = store
            .quarantine(&artifact_key(1), "digest mismatch")
            .unwrap();
        assert!(receipt.moved_bytes > 0);
        assert!(!store.contains(&artifact_key(1)).unwrap());
        let error = store
            .open(&artifact_key(1), &manifest.manifest_digest)
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_IO");
        assert!(!store.generation_path(&artifact_key(1)).unwrap().exists());
    }

    #[test]
    fn contains_and_bounded_quarantine_sweep_are_deterministic() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        store.publish(seed(1), files()).unwrap();
        store.publish(seed(2), files()).unwrap();
        assert!(store.contains(&artifact_key(1)).unwrap());
        assert!(!store.contains(&artifact_key(3)).unwrap());
        store.quarantine(&artifact_key(1), "retired").unwrap();
        store.quarantine(&artifact_key(2), "retired").unwrap();

        let boundary = system_time_millis(SystemTime::now()).unwrap();
        let first = store.sweep_quarantine(boundary, 1).unwrap();
        assert_eq!(first.scanned, 2);
        assert_eq!(first.purged, 1);
        assert!(first.purged_bytes > 0);
        let second = store.sweep_quarantine(boundary, 1).unwrap();
        assert_eq!(second.scanned, 1);
        assert_eq!(second.purged, 1);
        assert!(store.sweep_quarantine(boundary, 0).is_err());
        assert!(store.sweep_quarantine(u64::MAX, 1).is_err());
    }

    #[test]
    fn verified_range_snapshot_is_bounded_governed_and_pinned_once() {
        let directory = tempfile::tempdir().unwrap();
        let writer = LocalArtifactStore::open(directory.path()).unwrap();
        let payloads = BTreeMap::from([
            ("directory.bin".to_owned(), vec![7_u8; 257]),
            ("vectors.bin".to_owned(), vec![19_u8; 300_001]),
        ]);
        let manifest = writer.publish(seed(1), payloads.clone()).unwrap();
        let manifest_bytes = usize::try_from(
            fs::metadata(
                writer
                    .generation_path(&artifact_key(1))
                    .unwrap()
                    .join(MANIFEST_FILE),
            )
            .unwrap()
            .len(),
        )
        .unwrap();
        let guard_charge = generation_lock::GenerationProtection::charge(
            &writer.generation_path(&artifact_key(1)).unwrap(),
        )
        .unwrap();
        let retained =
            memory::range_snapshot_charge(manifest_bytes, payloads.len()).unwrap() + guard_charge;
        let peak = memory::range_open_peak_charge(
            manifest_bytes,
            payloads.len(),
            file_source::VERIFY_WORKING_MEMORY_BYTES,
        )
        .unwrap()
            + guard_charge;
        let parent = SharedMemoryBudget::new(peak);
        let load_memory = ArtifactLoadMemory::new(parent.child(peak));
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let store = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor,
            load_memory.clone(),
        )
        .unwrap();

        let snapshot = store
            .open_range(&artifact_key(1), &manifest.manifest_digest)
            .unwrap();
        assert_eq!(snapshot.manifest, manifest);
        assert_eq!(load_memory.snapshot().memory.used, retained);
        assert_eq!(load_memory.snapshot().memory.peak, peak);
        assert_eq!(parent.usage().used, retained);
        assert_eq!(load_memory.snapshot().manifest_admissions, 1);
        assert_eq!(load_memory.snapshot().snapshot_admissions, 0);
        assert_eq!(load_memory.snapshot().range_snapshot_admissions, 1);
        for (name, expected) in &payloads {
            let file = &snapshot.files[name];
            assert_eq!(file.metadata.bytes, expected.len() as u64);
            assert_eq!(file.source.backend_name(), "governed_file_positioned");
            let verified = file.source.usage();
            assert_eq!(verified.read_bytes, expected.len() as u64);
            let mut selected = vec![0; expected.len().min(31)];
            file.source.read_exact_at(3, &mut selected).unwrap();
            assert_eq!(selected, expected[3..3 + selected.len()]);
            let before_error = file.source.usage();
            assert!(
                file.source
                    .read_exact_at(file.source.len(), &mut [0_u8; 1])
                    .is_err()
            );
            let after_error = file.source.usage();
            assert_eq!(after_error.read_bytes, before_error.read_bytes);
            assert_eq!(after_error.read_errors, before_error.read_errors + 1);
        }
        let clone = snapshot.clone();
        drop(snapshot);
        assert_eq!(load_memory.snapshot().memory.used, retained);
        drop(clone);
        assert_eq!(load_memory.snapshot().memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn range_memory_rejects_before_payload_io_and_digest_corruption_fails_closed() {
        let directory = tempfile::tempdir().unwrap();
        let writer = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = writer.publish(seed(1), files()).unwrap();
        let manifest_path = writer
            .generation_path(&artifact_key(1))
            .unwrap()
            .join(MANIFEST_FILE);
        let manifest_bytes = usize::try_from(fs::metadata(manifest_path).unwrap().len()).unwrap();
        let peak = memory::range_open_peak_charge(
            manifest_bytes,
            manifest.body.files.len(),
            file_source::VERIFY_WORKING_MEMORY_BYTES,
        )
        .unwrap()
            + generation_lock::GenerationProtection::charge(
                &writer.generation_path(&artifact_key(1)).unwrap(),
            )
            .unwrap();
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let rejected_memory = ArtifactLoadMemory::isolated(peak - 1);
        let rejected = LocalArtifactStore::open_existing_read_only_with_resources(
            directory.path(),
            governor.clone(),
            rejected_memory.clone(),
        )
        .unwrap();
        let before = governor.snapshot().unwrap();
        let error = rejected
            .open_range(&artifact_key(1), &manifest.manifest_digest)
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert!(error.retryable);
        let after = governor.snapshot().unwrap();
        assert_eq!(
            after.classes[&IoClass::Maintenance].completed_bytes_total
                - before.classes[&IoClass::Maintenance].completed_bytes_total,
            manifest_bytes as u64
        );
        assert_eq!(rejected_memory.snapshot().range_snapshot_admissions, 0);
        assert_eq!(rejected_memory.snapshot().rejections, 1);

        let path = writer
            .generation_path(&artifact_key(1))
            .unwrap()
            .join("postings.bin");
        fs::write(path, [8, 5, 3, 2, 1]).unwrap();
        let admitted = LocalArtifactStore::open(directory.path()).unwrap();
        assert_eq!(
            admitted
                .open_range(&artifact_key(1), &manifest.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[test]
    fn open_range_file_handle_prevents_namespace_quarantine_until_released() {
        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let payloads = files();
        let manifest = store.publish(seed(1), payloads.clone()).unwrap();
        let snapshot = store
            .open_range(&artifact_key(1), &manifest.manifest_digest)
            .unwrap();
        assert_eq!(
            store
                .quarantine(&artifact_key(1), "retired")
                .unwrap_err()
                .code,
            "ARTIFACT_GENERATION_BUSY"
        );
        assert!(store.contains(&artifact_key(1)).unwrap());
        for (name, expected) in payloads {
            let mut actual = vec![0; expected.len()];
            snapshot.files[&name]
                .source
                .read_exact_at(0, &mut actual)
                .unwrap();
            assert_eq!(actual, expected);
        }
        drop(snapshot);
        store.quarantine(&artifact_key(1), "retired").unwrap();
        assert!(!store.contains(&artifact_key(1)).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_artifact_files() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        let manifest = store.publish(seed(1), files()).unwrap();
        let path = store.generation_path(&artifact_key(1)).unwrap();
        fs::remove_file(path.join("postings.bin")).unwrap();
        symlink(path.join("dictionary.bin"), path.join("postings.bin")).unwrap();
        assert_eq!(
            store
                .open(&artifact_key(1), &manifest.manifest_digest)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[cfg(unix)]
    #[test]
    fn quarantine_sweep_rejects_symbolic_links() {
        use std::os::unix::fs::symlink;

        let directory = tempfile::tempdir().unwrap();
        let store = LocalArtifactStore::open(directory.path()).unwrap();
        symlink(
            directory.path().join("generations"),
            directory.path().join("quarantine").join("unsafe-link"),
        )
        .unwrap();
        let boundary = system_time_millis(SystemTime::now()).unwrap();
        assert_eq!(
            store.sweep_quarantine(boundary, 1).unwrap_err().code,
            "ARTIFACT_CORRUPT"
        );
    }
}
