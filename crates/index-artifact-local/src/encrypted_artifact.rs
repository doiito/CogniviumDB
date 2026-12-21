//! Authenticated parent bindings and governed random reads for encrypted index
//! artifacts. Publication remains separate: callers may only obtain file
//! expectations by validating a manifest digest from an authenticated catalog.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::Path;
use std::sync::Arc;

use cognivium_common::{
    Deadline, Digest, ResourceBudget, Result, SharedMemoryBudget, StableError,
    stream_io::FileIntegrity,
};
use cognivium_envelope_crypto::{KeyProvider, MAX_KEY_ID_BYTES, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{
    CHUNK_BYTES, ImmutableBinding, PhysicalReadAt, maximum_physical_bytes,
};
use cognivium_index_api::{
    ArtifactBuildSink, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter, ArtifactKey,
    ArtifactManifest, ArtifactManifestBody, ArtifactQuarantineSweep, ArtifactRangeFile,
    ArtifactRangeSnapshot, ArtifactReclamationOutcome, ArtifactSetProducer, ArtifactSweepReport,
};
use cognivium_resource_governor::directory_io::GovernedDirectory;
use cognivium_resource_governor::stream_io::GovernedWriter;
use cognivium_resource_governor::{DeviceIoGovernor, IoContext};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::file_source::GovernedArtifactSource;
use crate::memory::{ArtifactLoadMemory, ArtifactLoadReservation};
use crate::{
    DEFAULT_MAX_ARTIFACT_FILE_BYTES, DEFAULT_MAX_ARTIFACT_GENERATION_BYTES, LocalArtifactStore,
    MANIFEST_FILE, MAX_ARTIFACT_FILES, MAX_MANIFEST_BYTES, capacity, error, io as artifact_io,
    staging, validate_digest, validate_filename, validate_key,
};

const LEGACY_FORMAT_VERSION: u16 = 1;
const REVISION_FORMAT_VERSION: u16 = 2;
const MAX_HISTORICAL_KEY_IDS: usize = 16;

#[path = "encrypted_artifact/byte_source.rs"]
mod byte_source;
pub use byte_source::EncryptedArtifactByteSource;
#[path = "encrypted_artifact/reconcile.rs"]
mod reconcile;
pub use reconcile::{EncryptedArtifactCatalogSnapshot, EncryptedArtifactReconcileReport};
#[path = "encrypted_artifact/export.rs"]
mod export;
pub use export::{EncryptedArtifactExportSnapshot, EncryptedArtifactExportView};
#[cfg(feature = "fault-injection")]
#[path = "encrypted_artifact/fault_injection.rs"]
mod fault_injection;
#[path = "encrypted_artifact/reclamation.rs"]
mod reclamation;
pub use reclamation::{EncryptedArtifactReclamationSession, PreparedEncryptedArtifactReclamation};
#[path = "encrypted_artifact/physical_binding.rs"]
mod physical_binding;
pub use physical_binding::EncryptedArtifactPhysicalBinding;
#[path = "encrypted_artifact/publication_owner.rs"]
mod publication_owner;
pub use publication_owner::PreparedEncryptedArtifactPublication;
#[path = "encrypted_artifact/reencryption.rs"]
mod reencryption;
pub use reencryption::{
    EncryptedArtifactReencryptionCandidateReceipt, PreparedEncryptedArtifactReencryption,
    PreparedEncryptedArtifactReencryptionCandidate,
};
mod interrupted;
#[path = "encrypted_artifact/key_dependencies.rs"]
mod key_dependencies;
mod manifest_decode;
mod range_open;
pub use interrupted::PreparedEncryptedInterruptedPublication;
#[path = "encrypted_artifact/staged_manifest.rs"]
mod staged_manifest;
#[path = "encrypted_artifact/stream_publish.rs"]
mod stream_publish;
mod workspace_plan;
#[path = "encrypted_artifact/workspace_publish.rs"]
mod workspace_publish;
pub use workspace_plan::{
    EncryptedWorkspacePublicationPlan, EncryptedWorkspaceResourceLimits,
    EncryptedWorkspaceResourceQuote,
};
pub use workspace_publish::{
    EncryptedArtifactWorkspacePublishedArtifacts, EncryptedExternalPublishedArtifacts,
    PreparedEncryptedArtifactWorkspacePublication, PreparedEncryptedExternalPublication,
};

/// Independently trusted database identity and bounded KMS key policy.
#[derive(Clone, Copy)]
pub struct TrustedEncryptedArtifactRoot<'a> {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub active_key_id: &'a str,
    pub historical_key_ids: &'a [&'a str],
}

impl std::fmt::Debug for TrustedEncryptedArtifactRoot<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TrustedEncryptedArtifactRoot")
            .finish_non_exhaustive()
    }
}

impl TrustedEncryptedArtifactRoot<'_> {
    fn validate(self) -> Result<()> {
        if self.database_id == [0; 16]
            || !valid_key_id(self.active_key_id)
            || self.historical_key_ids.len() > MAX_HISTORICAL_KEY_IDS
        {
            return Err(corrupt("encrypted artifact root policy is invalid"));
        }
        for (index, key) in self.historical_key_ids.iter().enumerate() {
            if !valid_key_id(key)
                || *key == self.active_key_id
                || self.historical_key_ids[..index].contains(key)
            {
                return Err(corrupt("encrypted artifact root policy is invalid"));
            }
        }
        Ok(())
    }

    fn allows(self, key_id: &str) -> bool {
        key_id == self.active_key_id || self.historical_key_ids.contains(&key_id)
    }
}

/// Owned root/key policy for the encrypted artifact writer. Debug output never
/// includes key identifiers or physical database identities.
#[derive(Clone)]
pub struct EncryptedArtifactRootConfig {
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub active_key_id: String,
    pub historical_key_ids: Vec<String>,
}

impl std::fmt::Debug for EncryptedArtifactRootConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedArtifactRootConfig")
            .finish_non_exhaustive()
    }
}

impl EncryptedArtifactRootConfig {
    fn validate(&self) -> Result<()> {
        if self.database_id == [0; 16]
            || !valid_key_id(&self.active_key_id)
            || self.historical_key_ids.len() > MAX_HISTORICAL_KEY_IDS
        {
            return Err(corrupt("encrypted artifact root policy is invalid"));
        }
        for (index, key) in self.historical_key_ids.iter().enumerate() {
            if !valid_key_id(key)
                || key == &self.active_key_id
                || self.historical_key_ids[..index].contains(key)
            {
                return Err(corrupt("encrypted artifact root policy is invalid"));
            }
        }
        Ok(())
    }

    fn active_root(&self) -> TrustedEncryptedArtifactRoot<'_> {
        TrustedEncryptedArtifactRoot {
            database_id: self.database_id,
            security_domain: self.security_domain,
            active_key_id: &self.active_key_id,
            historical_key_ids: &[],
        }
    }
}

/// Hard parse and object-size limits applied before KMS access.
#[derive(Clone, Copy, Debug)]
pub struct EncryptedArtifactLimits {
    pub max_manifest_bytes: usize,
    pub max_files: usize,
    pub max_logical_file_bytes: u64,
    pub max_logical_generation_bytes: u64,
    pub max_physical_generation_bytes: u64,
}

impl Default for EncryptedArtifactLimits {
    fn default() -> Self {
        let empty_file_overhead = maximum_physical_bytes(0).unwrap_or(u64::MAX);
        let max_physical_generation_bytes =
            maximum_physical_bytes(DEFAULT_MAX_ARTIFACT_GENERATION_BYTES)
                .unwrap_or(u64::MAX)
                .saturating_add(empty_file_overhead.saturating_mul(MAX_ARTIFACT_FILES as u64 - 1));
        Self {
            max_manifest_bytes: MAX_MANIFEST_BYTES,
            max_files: MAX_ARTIFACT_FILES,
            max_logical_file_bytes: DEFAULT_MAX_ARTIFACT_FILE_BYTES,
            max_logical_generation_bytes: DEFAULT_MAX_ARTIFACT_GENERATION_BYTES,
            max_physical_generation_bytes,
        }
    }
}

impl EncryptedArtifactLimits {
    fn for_logical_limits(max_file_bytes: u64, max_generation_bytes: u64) -> Result<Self> {
        if max_file_bytes == 0 || max_generation_bytes == 0 || max_file_bytes > max_generation_bytes
        {
            return Err(limit("encrypted artifact logical limits are invalid"));
        }
        let empty_file_overhead = maximum_physical_bytes(0)
            .map_err(|_| limit("encrypted artifact physical limit overflows"))?;
        let max_physical_generation_bytes = maximum_physical_bytes(max_generation_bytes)
            .map_err(|_| limit("encrypted artifact physical limit overflows"))?
            .checked_add(
                empty_file_overhead
                    .checked_mul(MAX_ARTIFACT_FILES as u64 - 1)
                    .ok_or_else(|| limit("encrypted artifact physical limit overflows"))?,
            )
            .ok_or_else(|| limit("encrypted artifact physical limit overflows"))?;
        Ok(Self {
            max_manifest_bytes: MAX_MANIFEST_BYTES,
            max_files: MAX_ARTIFACT_FILES,
            max_logical_file_bytes: max_file_bytes,
            max_logical_generation_bytes: max_generation_bytes,
            max_physical_generation_bytes,
        })
    }

    fn validate(self) -> Result<()> {
        if self.max_manifest_bytes == 0
            || self.max_manifest_bytes > MAX_MANIFEST_BYTES
            || self.max_files == 0
            || self.max_files > MAX_ARTIFACT_FILES
            || self.max_logical_file_bytes == 0
            || self.max_logical_generation_bytes == 0
            || self.max_logical_file_bytes > self.max_logical_generation_bytes
            || self.max_physical_generation_bytes == 0
            || maximum_physical_bytes(self.max_logical_file_bytes).is_err()
            || maximum_physical_bytes(self.max_logical_generation_bytes).is_err()
        {
            return Err(limit("encrypted artifact limits are invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EncryptedArtifactFileBinding {
    object_id: [u8; 16],
    generation: u64,
    key_id: String,
    logical_bytes: u64,
    logical_digest: [u8; 32],
    physical_bytes: u64,
    physical_digest: [u8; 32],
    header_digest: [u8; 32],
    terminal_digest: [u8; 32],
    data_frames: u32,
}

impl EncryptedArtifactFileBinding {
    fn immutable_binding(&self) -> ImmutableBinding {
        ImmutableBinding {
            logical_bytes: self.logical_bytes,
            logical_digest: self.logical_digest,
            physical_bytes: self.physical_bytes,
            physical_digest: self.physical_digest,
            header_digest: self.header_digest,
            terminal_digest: self.terminal_digest,
            data_frames: self.data_frames,
        }
    }

    fn validate(
        &self,
        logical: &ArtifactFile,
        generation: u64,
        root: TrustedEncryptedArtifactRoot<'_>,
        limits: EncryptedArtifactLimits,
    ) -> Result<()> {
        validate_digest(&logical.digest)
            .map_err(|_| corrupt("encrypted artifact logical digest is invalid"))?;
        let logical_digest = blake3::Hash::from_hex(&logical.digest.value)
            .map_err(|_| corrupt("encrypted artifact logical digest is invalid"))?;
        let expected_frames = self.logical_bytes.div_ceil(CHUNK_BYTES as u64).max(1);
        let physical_limit = maximum_physical_bytes(self.logical_bytes)
            .map_err(|_| limit("encrypted artifact physical length overflows"))?;
        if self.object_id == [0; 16]
            || self.generation != generation
            || !valid_key_id(&self.key_id)
            || !root.allows(&self.key_id)
            || self.logical_bytes != logical.bytes
            || self.logical_bytes > limits.max_logical_file_bytes
            || self.logical_digest != *logical_digest.as_bytes()
            || self.physical_bytes <= self.logical_bytes
            || self.physical_bytes > physical_limit
            || self.physical_digest == [0; 32]
            || self.header_digest == [0; 32]
            || self.terminal_digest == [0; 32]
            || expected_frames > u64::from(u32::MAX)
            || u64::from(self.data_frames) != expected_frames
        {
            return Err(corrupt("encrypted artifact file binding is invalid"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EncryptedArtifactManifestBody {
    format_version: u16,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    logical: ArtifactManifestBody,
    physical: BTreeMap<String, EncryptedArtifactFileBinding>,
    total_physical_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EncryptedArtifactManifest {
    body: EncryptedArtifactManifestBody,
    manifest_digest: Digest,
}

struct EncryptedPublicationInventory {
    format_version: u16,
    logical_files: BTreeMap<String, ArtifactFile>,
    physical: BTreeMap<String, EncryptedArtifactFileBinding>,
    total_logical_bytes: u64,
    total_physical_bytes: u64,
}

/// A generation manifest bound to an independently authenticated Catalog digest;
/// callers cannot assemble its file expectations.
#[derive(Debug)]
pub struct AuthenticatedEncryptedArtifactManifest {
    manifest: EncryptedArtifactManifest,
    logical_manifest_digest: Digest,
    _memory: ArtifactLoadReservation,
}

/// Successful immutable generation publication. The outer digest is the value
/// a future authenticated Catalog record must persist before readers can trust
/// the clear descriptor.
#[derive(Debug)]
pub struct EncryptedArtifactPublicationReceipt {
    manifest: EncryptedArtifactManifest,
    logical_manifest_digest: Digest,
    _memory: ArtifactLoadReservation,
}

/// Low-cardinality key dependencies of one Catalog-authenticated generation.
/// Artifact keys, file names and key identities are intentionally omitted.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct EncryptedArtifactKeyDependencySnapshot {
    pub total_files: usize,
    pub historical_files: usize,
}

impl EncryptedArtifactKeyDependencySnapshot {
    pub const fn retirement_ready(self) -> bool {
        self.historical_files == 0
    }
}

impl EncryptedArtifactPublicationReceipt {
    pub fn format_version(&self) -> u16 {
        self.manifest.body.format_version
    }

    pub fn encrypted_manifest_digest(&self) -> &Digest {
        &self.manifest.manifest_digest
    }

    pub fn logical_body(&self) -> &ArtifactManifestBody {
        &self.manifest.body.logical
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        &self.logical_manifest_digest
    }

    pub fn total_physical_bytes(&self) -> u64 {
        self.manifest.body.total_physical_bytes
    }
}

/// Encrypted-only facade without the plaintext ArtifactStore SPI or inner store.
pub struct EncryptedLocalArtifactStore {
    store: LocalArtifactStore,
    provider: Arc<dyn KeyProvider>,
    root: EncryptedArtifactRootConfig,
    encryption_memory: SharedMemoryBudget,
}

#[derive(Debug)]
struct EncryptedRangeOwner {
    _generation_guard: Arc<crate::generation_lock::GenerationProtection>,
    _memory: ArtifactLoadReservation,
}

impl std::fmt::Debug for EncryptedLocalArtifactStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedLocalArtifactStore")
            .field("root", &self.store.root)
            .finish_non_exhaustive()
    }
}

impl EncryptedLocalArtifactStore {
    /// Returns process-local load accounting without exposing the plaintext
    /// store facade or touching the filesystem.
    pub fn load_memory_snapshot(&self) -> crate::ArtifactLoadMemorySnapshot {
        self.store.load_memory_snapshot()
    }

    /// Returns low-cardinality capacity counters without exposing namespace
    /// paths or encrypted manifest identity.
    pub fn capacity_snapshot(&self) -> crate::ArtifactCapacitySnapshot {
        self.store.capacity_snapshot()
    }

    /// Returns aggregate range-read counters without exposing artifact keys.
    pub fn range_read_snapshot(&self) -> crate::ArtifactRangeReadSnapshot {
        self.store.range_read_snapshot()
    }

    pub fn open_writable_with_resources(
        root: impl Into<std::path::PathBuf>,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
        encryption_memory: SharedMemoryBudget,
        provider: Arc<dyn KeyProvider>,
        encryption: EncryptedArtifactRootConfig,
    ) -> Result<Self> {
        encryption.validate()?;
        let store = LocalArtifactStore::open_encrypted_writable_with_resources(
            root.into(),
            device_io,
            load_memory,
        )?;
        Ok(Self {
            store,
            provider,
            root: encryption,
            encryption_memory,
        })
    }

    pub fn open_existing_read_only_with_resources(
        root: impl Into<std::path::PathBuf>,
        device_io: DeviceIoGovernor,
        load_memory: ArtifactLoadMemory,
        encryption_memory: SharedMemoryBudget,
        provider: Arc<dyn KeyProvider>,
        encryption: EncryptedArtifactRootConfig,
    ) -> Result<Self> {
        encryption.validate()?;
        let store = LocalArtifactStore::open_encrypted_existing_read_only_with_resources(
            root.into(),
            device_io,
            load_memory,
        )?;
        Ok(Self {
            store,
            provider,
            root: encryption,
            encryption_memory,
        })
    }

    pub fn with_capacity_emergency_reserve_bytes(mut self, bytes: u64) -> Self {
        self.store = self.store.with_capacity_emergency_reserve_bytes(bytes);
        self
    }

    pub fn with_limits(mut self, max_file_bytes: u64, max_generation_bytes: u64) -> Result<Self> {
        self.store = self
            .store
            .with_limits(max_file_bytes, max_generation_bytes)?;
        Ok(self)
    }

    /// Publishes and immediately reopens a buffered generation while retaining
    /// prepaid compensation until the caller starts the Catalog WAL append.
    pub fn publish_buffered_for_catalog(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<PreparedEncryptedArtifactPublication<'_>> {
        let key = seed.key.clone();
        self.prepare_publication_for_catalog(&key, || self.publish_buffered(seed, files))
    }

    fn prepare_publication_for_catalog(
        &self,
        key: &ArtifactKey,
        publish: impl FnOnce() -> Result<EncryptedArtifactPublicationReceipt>,
    ) -> Result<PreparedEncryptedArtifactPublication<'_>> {
        self.prepare_publication_with_opener(key, publish, |prepared| {
            self.open_range(key, prepared.receipt().encrypted_manifest_digest())
        })
    }

    fn prepare_publication_with_opener(
        &self,
        key: &ArtifactKey,
        publish: impl FnOnce() -> Result<EncryptedArtifactPublicationReceipt>,
        open: impl FnOnce(&PreparedEncryptedArtifactPublication<'_>) -> Result<ArtifactRangeSnapshot>,
    ) -> Result<PreparedEncryptedArtifactPublication<'_>> {
        self.store.require_writable()?;
        self.root.validate()?;
        let cleanup = Box::new(crate::quarantine_preparation::PreparedQuarantine::new(
            &self.store,
            key,
        )?);
        let receipt = publish()?;
        let prepared = PreparedEncryptedArtifactPublication::new(self, receipt, cleanup);
        let opened = match open(&prepared) {
            Ok(opened) => opened,
            Err(error) => {
                return match prepared.quarantine("post-publish authentication failed") {
                    Ok(_) => Err(error),
                    Err(cleanup) => Err(cleanup),
                };
            }
        };
        if opened.manifest.body != *prepared.receipt().logical_body()
            || opened.manifest.manifest_digest != *prepared.receipt().logical_manifest_digest()
        {
            drop(opened);
            return match prepared.quarantine("post-publish logical binding differed") {
                Ok(_) => Err(corrupt(
                    "encrypted artifact publication receipt differs after reopen",
                )),
                Err(cleanup) => Err(cleanup),
            };
        }
        drop(opened);
        Ok(prepared)
    }

    /// Opens a logical range after authenticating the Catalog parent digest.
    pub fn open_range(
        &self,
        key: &ArtifactKey,
        expected_encrypted_manifest_digest: &Digest,
    ) -> Result<ArtifactRangeSnapshot> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        self.open_range_bound(key, &binding)
    }

    pub fn open_range_bound(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<ArtifactRangeSnapshot> {
        self.open_range_bound_inner(key, binding, None)
    }

    /// Opens the exact authenticated physical selection under the caller's
    /// original absolute deadline, including manifest/key work.
    pub fn open_range_bound_until(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        deadline: Deadline,
    ) -> Result<ArtifactRangeSnapshot> {
        self.open_range_bound_inner(key, binding, Some(deadline))
    }

    fn open_range_bound_inner(
        &self,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        deadline: Option<Deadline>,
    ) -> Result<ArtifactRangeSnapshot> {
        self.open_range_bound_with_resources(key, binding, deadline, None)
    }

    fn load_authenticated_manifest(
        &self,
        directory: &Path,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        trusted_root: TrustedEncryptedArtifactRoot<'_>,
        context: IoContext,
        budget: Option<&mut ResourceBudget>,
    ) -> Result<(AuthenticatedEncryptedArtifactManifest, FileIntegrity)> {
        self.load_authenticated_manifest_with_limit(
            directory,
            key,
            binding,
            trusted_root,
            context,
            budget,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn load_authenticated_manifest_with_limit(
        &self,
        directory: &Path,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        trusted_root: TrustedEncryptedArtifactRoot<'_>,
        context: IoContext,
        mut budget: Option<&mut ResourceBudget>,
        maximum_manifest_bytes: Option<usize>,
    ) -> Result<(AuthenticatedEncryptedArtifactManifest, FileIntegrity)> {
        let mut limits = EncryptedArtifactLimits::for_logical_limits(
            self.store.max_file_bytes,
            self.store.max_generation_bytes,
        )?;
        if let Some(maximum) = maximum_manifest_bytes {
            limits.max_manifest_bytes = limits.max_manifest_bytes.min(maximum);
        }
        let deadline = budget.as_ref().map(|budget| budget.deadline());
        let path = directory.join(MANIFEST_FILE);
        let observed =
            artifact_io::metadata_with_deadline(&self.store.device_io, context, deadline, || {
                fs::symlink_metadata(&path)
            })?;
        if observed.file_type().is_symlink()
            || !observed.is_file()
            || observed.len() == 0
            || observed.len() > limits.max_manifest_bytes as u64
        {
            return Err(corrupt(
                "encrypted artifact manifest type or length exceeds limit",
            ));
        }
        let encoded_bytes = usize::try_from(observed.len())
            .map_err(|_| limit("encrypted artifact manifest exceeds address space"))?;
        let memory = self
            .store
            .load_memory
            .reserve_manifest(encrypted_manifest_memory_charge(encoded_bytes)?)?;
        if let Some(budget) = budget.as_mut() {
            budget.consume_io(
                observed
                    .len()
                    .checked_add(1)
                    .ok_or_else(|| limit("encrypted artifact manifest probe length overflows"))?,
            )?;
        }
        let bytes = artifact_io::read_manifest_accounted(
            &path,
            &observed,
            &self.store.device_io,
            context,
            &memory,
            deadline,
        )?;
        let manifest = AuthenticatedEncryptedArtifactManifest::decode_with_reservation(
            &bytes,
            key,
            binding,
            trusted_root,
            limits,
            memory,
        )?;
        Ok((
            manifest,
            FileIntegrity {
                bytes: observed.len(),
                digest: Digest::blake3(&bytes),
            },
        ))
    }

    fn validate_generation_inventory(
        &self,
        directory: &Path,
        manifest: &AuthenticatedEncryptedArtifactManifest,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        self.validate_generation_inventory_body(
            directory,
            &manifest.manifest.body,
            context,
            deadline,
        )
    }

    fn validate_generation_inventory_body(
        &self,
        directory: &Path,
        manifest: &EncryptedArtifactManifestBody,
        context: IoContext,
        deadline: Option<Deadline>,
    ) -> Result<()> {
        let expected_entries = manifest
            .logical
            .files
            .len()
            .checked_add(1)
            .ok_or_else(|| limit("encrypted artifact entry count overflows"))?;
        let mut actual_entries = 0_usize;
        let mut directory = match deadline {
            Some(deadline) => GovernedDirectory::open_with_deadline(
                directory,
                &self.store.device_io,
                context,
                self.store.load_memory.budget(),
                deadline,
            ),
            None => GovernedDirectory::open(
                directory,
                &self.store.device_io,
                context,
                self.store.load_memory.budget(),
            ),
        }
        .map_err(directory_error)?;
        while let Some(batch) = directory.next_batch().map_err(directory_error)? {
            for entry in batch.entries() {
                actual_entries = actual_entries
                    .checked_add(1)
                    .ok_or_else(|| limit("encrypted artifact entry count overflows"))?;
                let name = entry
                    .name()
                    .to_str()
                    .ok_or_else(|| corrupt("encrypted artifact filename is not UTF-8"))?;
                if actual_entries > expected_entries
                    || !entry.file_type().is_file()
                    || (name != MANIFEST_FILE && !manifest.logical.files.contains_key(name))
                {
                    return Err(corrupt(
                        "encrypted artifact directory differs from its trusted manifest",
                    ));
                }
            }
        }
        if actual_entries != expected_entries {
            return Err(corrupt(
                "encrypted artifact directory differs from its trusted manifest",
            ));
        }
        Ok(())
    }

    pub fn publish_buffered(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        files: BTreeMap<String, Vec<u8>>,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        self.store.require_writable()?;
        self.root.validate()?;
        crate::bound_manifest::ManifestBinding::Seed(&seed).validate()?;
        if files.is_empty() || files.len() > MAX_ARTIFACT_FILES {
            return Err(error(
                "INVALID_ARTIFACT",
                "encrypted artifact file count is outside the allowed range",
            ));
        }
        let limits = EncryptedArtifactLimits::for_logical_limits(
            self.store.max_file_bytes,
            self.store.max_generation_bytes,
        )?;
        let final_path = self.store.generation_path(&seed.key)?;
        let context = self.store.io_context();
        let final_entry =
            artifact_io::metadata(
                &self.store.device_io,
                context,
                || match fs::symlink_metadata(&final_path) {
                    Ok(metadata) => Ok(Some(metadata)),
                    Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error),
                },
            )?;
        if final_entry.is_some() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let manifest_memory = self
            .store
            .load_memory
            .reserve_manifest(encrypted_manifest_memory_charge(limits.max_manifest_bytes)?)?;
        let mut logical_files = BTreeMap::new();
        let mut physical_upper = Vec::new();
        physical_upper
            .try_reserve_exact(files.len())
            .map_err(|_| allocation_failed())?;
        let mut total_logical_bytes = 0_u64;
        for (name, bytes) in &files {
            validate_filename(name)?;
            let length = u64::try_from(bytes.len())
                .map_err(|_| limit("encrypted artifact file length overflows"))?;
            if length > limits.max_logical_file_bytes {
                return Err(limit("encrypted artifact file exceeds byte limit"));
            }
            total_logical_bytes = total_logical_bytes
                .checked_add(length)
                .ok_or_else(|| limit("encrypted artifact generation length overflows"))?;
            if total_logical_bytes > limits.max_logical_generation_bytes {
                return Err(limit("encrypted artifact generation exceeds byte limit"));
            }
            physical_upper.push(
                maximum_physical_bytes(length)
                    .map_err(|_| limit("encrypted artifact physical length overflows"))?,
            );
            logical_files.insert(
                name.clone(),
                ArtifactFile {
                    bytes: length,
                    digest: Digest::blake3(bytes),
                },
            );
        }
        let _capacity = capacity::reserve_buffered(
            physical_upper,
            limits.max_manifest_bytes as u64,
            &self.store.root,
            &self.store.device_io,
            context,
            self.store.capacity_emergency_reserve_bytes,
            &self.store.capacity_counters,
        )?;
        let staging = staging::OwnedStaging::create(&self.store, context)?;
        let mut physical = BTreeMap::new();
        let mut total_physical_bytes = 0_u64;
        for (name, bytes) in &files {
            let logical = logical_files
                .get(name)
                .ok_or_else(|| corrupt("encrypted artifact logical binding disappeared"))?;
            let object_id = Uuid::now_v7().into_bytes();
            if object_id == [0; 16] {
                return Err(corrupt("encrypted artifact object ID is invalid"));
            }
            let identity = ObjectIdentity {
                database_id: self.root.database_id,
                security_domain: self.root.security_domain,
                object_id,
                generation: seed.key.generation.0,
                kind: ObjectKind::Index,
            };
            let file = artifact_io::metadata(&self.store.device_io, context, || {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(staging.path.join(name))
            })?;
            let governed = GovernedWriter::new(file, self.store.device_io.clone(), context);
            let mut sink = cognivium_envelope_immutable::EncryptedSink::new(
                governed,
                self.provider.as_ref(),
                &self.root.active_key_id,
                identity,
                logical.bytes,
                &self.encryption_memory,
            )
            .map_err(encrypted_write_error)?;
            sink.write_all(bytes).map_err(encrypted_write_error)?;
            let (governed, binding) = sink.finish().map_err(encrypted_write_error)?;
            if binding.logical_bytes != logical.bytes
                || binding.logical_digest
                    != *blake3::Hash::from_hex(&logical.digest.value)
                        .map_err(|_| corrupt("encrypted artifact logical digest is invalid"))?
                        .as_bytes()
            {
                return Err(corrupt("encrypted artifact writer logical binding differs"));
            }
            let file: File = governed.into_inner();
            #[cfg(any(test, feature = "fault-injection"))]
            self.store
                .maybe_fail(crate::PublishFailurePoint::FileSync)?;
            artifact_io::metadata(&self.store.device_io, context, || file.sync_all())?;
            total_physical_bytes = total_physical_bytes
                .checked_add(binding.physical_bytes)
                .ok_or_else(|| limit("encrypted artifact physical total overflows"))?;
            physical.insert(
                name.clone(),
                EncryptedArtifactFileBinding {
                    object_id,
                    generation: seed.key.generation.0,
                    key_id: self.root.active_key_id.clone(),
                    logical_bytes: binding.logical_bytes,
                    logical_digest: binding.logical_digest,
                    physical_bytes: binding.physical_bytes,
                    physical_digest: binding.physical_digest,
                    header_digest: binding.header_digest,
                    terminal_digest: binding.terminal_digest,
                    data_frames: binding.data_frames,
                },
            );
        }
        self.finish_publication(
            staging,
            seed,
            EncryptedPublicationInventory {
                format_version: LEGACY_FORMAT_VERSION,
                logical_files,
                physical,
                total_logical_bytes,
                total_physical_bytes,
            },
            limits,
            manifest_memory,
            context,
        )
    }

    fn finish_publication(
        &self,
        staging: staging::OwnedStaging<'_>,
        seed: cognivium_index_api::ArtifactManifestSeed,
        inventory: EncryptedPublicationInventory,
        limits: EncryptedArtifactLimits,
        manifest_memory: ArtifactLoadReservation,
        context: IoContext,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        let receipt = self.write_staged_manifest(
            &staging.path,
            seed,
            inventory,
            limits,
            manifest_memory,
            context,
        )?;
        let final_path = self
            .store
            .generation_path(&receipt.manifest.body.logical.seed.key)?;
        staging.install(&final_path)?;
        Ok(receipt)
    }
}

impl AuthenticatedEncryptedArtifactManifest {
    pub fn decode(
        bytes: &[u8],
        expected_key: &ArtifactKey,
        expected_encrypted_manifest_digest: &Digest,
        root: TrustedEncryptedArtifactRoot<'_>,
        limits: EncryptedArtifactLimits,
        memory: &ArtifactLoadMemory,
    ) -> Result<Self> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        Self::decode_bound(bytes, expected_key, &binding, root, limits, memory)
    }

    pub fn decode_bound(
        bytes: &[u8],
        expected_key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        root: TrustedEncryptedArtifactRoot<'_>,
        limits: EncryptedArtifactLimits,
        memory: &ArtifactLoadMemory,
    ) -> Result<Self> {
        root.validate()?;
        limits.validate()?;
        validate_key(expected_key)
            .map_err(|_| corrupt("encrypted artifact expected key is invalid"))?;
        if bytes.is_empty() || bytes.len() > limits.max_manifest_bytes {
            return Err(limit("encrypted artifact manifest exceeds byte limit"));
        }
        let memory = memory.reserve_manifest(encrypted_manifest_memory_charge(bytes.len())?)?;
        Self::decode_with_reservation(bytes, expected_key, binding, root, limits, memory)
    }

    fn decode_with_reservation(
        bytes: &[u8],
        expected_key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
        root: TrustedEncryptedArtifactRoot<'_>,
        limits: EncryptedArtifactLimits,
        memory: ArtifactLoadReservation,
    ) -> Result<Self> {
        root.validate()?;
        limits.validate()?;
        validate_key(expected_key)
            .map_err(|_| corrupt("encrypted artifact expected key is invalid"))?;
        if bytes.is_empty()
            || bytes.len() > limits.max_manifest_bytes
            || memory.bytes() < encrypted_manifest_memory_charge(bytes.len())?
        {
            return Err(limit("encrypted artifact manifest exceeds admitted memory"));
        }
        let manifest = EncryptedArtifactManifest::decode_untrusted(bytes, limits)?;
        if binding.encrypted_manifest_digest() != &manifest.manifest_digest {
            return Err(corrupt("encrypted artifact manifest digest differs"));
        }
        manifest
            .body
            .validate(expected_key, binding.format_version(), root, limits)?;
        let logical_manifest_digest = Digest::blake3(
            &serde_json::to_vec(&manifest.body.logical)
                .map_err(|_| corrupt("encrypted artifact manifest encoding is invalid"))?,
        );
        Ok(Self {
            manifest,
            logical_manifest_digest,
            _memory: memory,
        })
    }

    pub fn encrypted_manifest_digest(&self) -> &Digest {
        &self.manifest.manifest_digest
    }

    pub fn logical_body(&self) -> &ArtifactManifestBody {
        &self.manifest.body.logical
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        &self.logical_manifest_digest
    }

    pub fn file(&self, name: &str) -> Option<EncryptedArtifactFileExpectation<'_>> {
        Some(EncryptedArtifactFileExpectation {
            logical: self.manifest.body.logical.files.get(name)?,
            physical: self.manifest.body.physical.get(name)?,
            database_id: self.manifest.body.database_id,
            security_domain: self.manifest.body.security_domain,
        })
    }

    fn into_logical_manifest(self) -> ArtifactManifest {
        ArtifactManifest {
            body: self.manifest.body.logical,
            manifest_digest: self.logical_manifest_digest,
        }
    }
}

impl EncryptedArtifactManifestBody {
    fn validate(
        &self,
        expected_key: &ArtifactKey,
        expected_format_version: u16,
        root: TrustedEncryptedArtifactRoot<'_>,
        limits: EncryptedArtifactLimits,
    ) -> Result<()> {
        if self.format_version != expected_format_version
            || !matches!(
                expected_format_version,
                LEGACY_FORMAT_VERSION | REVISION_FORMAT_VERSION
            )
        {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                "unsupported encrypted artifact manifest version",
            ));
        }
        validate_key(&self.logical.seed.key)
            .map_err(|_| corrupt("encrypted artifact logical key is invalid"))?;
        for digest in [
            &self.logical.seed.descriptor_digest,
            &self.logical.seed.config_digest,
        ] {
            validate_digest(digest)
                .map_err(|_| corrupt("encrypted artifact seed digest is invalid"))?;
        }
        if self.database_id != root.database_id
            || self.security_domain != root.security_domain
            || &self.logical.seed.key != expected_key
            || self.logical.seed.format.major == 0
            || self.logical.seed.watermark.schema_generation.0 == 0
            || self.logical.seed.watermark.policy_generation.0 == 0
            || self.logical.seed.watermark.delta_seq < self.logical.seed.watermark.base_seq
            || self.logical.files.is_empty()
            || self.logical.files.len() > limits.max_files
            || self.physical.len() != self.logical.files.len()
            || self.logical.total_bytes > limits.max_logical_generation_bytes
        {
            return Err(corrupt("encrypted artifact manifest identity is invalid"));
        }
        let mut objects = HashSet::new();
        objects
            .try_reserve(self.physical.len())
            .map_err(|_| allocation_failed())?;
        let mut logical_total = 0_u64;
        let mut physical_total = 0_u64;
        for (name, logical) in &self.logical.files {
            validate_filename(name)
                .map_err(|_| corrupt("encrypted artifact filename is invalid"))?;
            let physical = self
                .physical
                .get(name)
                .ok_or_else(|| corrupt("encrypted artifact file binding is missing"))?;
            physical.validate(logical, expected_key.generation.0, root, limits)?;
            if !objects.insert(physical.object_id) {
                return Err(corrupt("encrypted artifact object identity is repeated"));
            }
            logical_total = logical_total
                .checked_add(logical.bytes)
                .ok_or_else(|| corrupt("encrypted artifact logical total overflows"))?;
            physical_total = physical_total
                .checked_add(physical.physical_bytes)
                .ok_or_else(|| corrupt("encrypted artifact physical total overflows"))?;
        }
        if self
            .physical
            .keys()
            .any(|name| !self.logical.files.contains_key(name))
            || logical_total != self.logical.total_bytes
            || physical_total != self.total_physical_bytes
            || physical_total > limits.max_physical_generation_bytes
        {
            return Err(corrupt("encrypted artifact manifest totals differ"));
        }
        Ok(())
    }
}

/// Immutable source expectation borrowed from an authenticated parent
/// manifest. Private fields prevent callers from substituting identities.
#[derive(Clone, Copy, Debug)]
pub struct EncryptedArtifactFileExpectation<'a> {
    logical: &'a ArtifactFile,
    physical: &'a EncryptedArtifactFileBinding,
    database_id: [u8; 16],
    security_domain: [u8; 16],
}

impl EncryptedArtifactFileExpectation<'_> {
    pub fn logical_file(&self) -> &ArtifactFile {
        self.logical
    }

    fn identity(self) -> ObjectIdentity {
        ObjectIdentity {
            database_id: self.database_id,
            security_domain: self.security_domain,
            object_id: self.physical.object_id,
            generation: self.physical.generation,
            kind: ObjectKind::Index,
        }
    }
}

impl PhysicalReadAt for GovernedArtifactSource {
    fn physical_len(&self) -> io::Result<u64> {
        self.check_deadline_io()?;
        Ok(ArtifactByteSource::len(self))
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        ArtifactByteSource::read_exact_at(self, offset, output)
    }
}

fn valid_key_id(key_id: &str) -> bool {
    !key_id.is_empty()
        && key_id.len() <= MAX_KEY_ID_BYTES
        && key_id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn encrypted_error(value: io::Error) -> StableError {
    match value.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => StableError {
            code: "ARTIFACT_ENCRYPTION_RETRY".into(),
            message: "encrypted artifact source is temporarily unavailable".into(),
            retryable: true,
        },
        ErrorKind::PermissionDenied => StableError::new(
            "ARTIFACT_KEY_DENIED",
            "encrypted artifact key access was denied",
        ),
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
            corrupt("encrypted artifact source does not match its trusted binding")
        }
        ErrorKind::InvalidInput => limit("encrypted artifact source exceeds configured limits"),
        _ => error("ARTIFACT_IO", "encrypted artifact source I/O failed"),
    }
}

fn encrypted_write_error(value: io::Error) -> StableError {
    match value.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => StableError {
            code: "ARTIFACT_ENCRYPTION_RETRY".into(),
            message: "encrypted artifact writer is temporarily unavailable".into(),
            retryable: true,
        },
        ErrorKind::PermissionDenied => StableError::new(
            "ARTIFACT_KEY_DENIED",
            "encrypted artifact writer key access was denied",
        ),
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
            corrupt("encrypted artifact writer verification failed")
        }
        ErrorKind::InvalidInput => limit("encrypted artifact writer exceeds configured limits"),
        _ => error("ARTIFACT_IO", "encrypted artifact writer I/O failed"),
    }
}

fn directory_error(value: StableError) -> StableError {
    match value.code.as_str() {
        "DEADLINE_EXCEEDED" | "IO_ADMISSION_TIMEOUT" | "IO_OPERATION_DEADLINE" => value,
        "MEMORY_BUDGET_EXCEEDED" => StableError {
            code: "ARTIFACT_MEMORY".into(),
            message: "encrypted artifact directory memory admission failed".into(),
            retryable: true,
        },
        "IO_ERROR" => StableError {
            code: "ARTIFACT_IO".into(),
            message: "encrypted artifact directory scan failed".into(),
            retryable: value.retryable,
        },
        _ => corrupt("encrypted artifact directory inventory is invalid"),
    }
}

fn corrupt(message: &'static str) -> StableError {
    error("ARTIFACT_CORRUPT", message)
}

fn limit(message: &'static str) -> StableError {
    error("ARTIFACT_LIMIT", message)
}

fn allocation_failed() -> StableError {
    error(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted artifact manifest identity allocation failed",
    )
}

fn encrypted_manifest_memory_charge(encoded_bytes: usize) -> Result<usize> {
    encoded_bytes
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(1_024))
        .ok_or_else(|| {
            error(
                "ARTIFACT_MEMORY_SIZE",
                "encrypted artifact manifest memory charge overflows",
            )
        })
}

fn encrypted_aggregate_physical_upper(logical_bytes: u64, file_count: usize) -> Result<u64> {
    if file_count == 0 {
        return Err(limit(
            "encrypted aggregate physical upper requires at least one file",
        ));
    }
    let empty = maximum_physical_bytes(0)
        .map_err(|_| limit("encrypted aggregate physical upper overflows"))?;
    let remaining = u64::try_from(file_count - 1)
        .map_err(|_| limit("encrypted aggregate file count overflows"))?;
    maximum_physical_bytes(logical_bytes)
        .map_err(|_| limit("encrypted aggregate physical upper overflows"))?
        .checked_add(
            empty
                .checked_mul(remaining)
                .ok_or_else(|| limit("encrypted aggregate physical upper overflows"))?,
        )
        .ok_or_else(|| limit("encrypted aggregate physical upper overflows"))
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
    use cognivium_envelope_immutable::EncryptedSink;
    use cognivium_index_api::{ArtifactFileEmitter, ArtifactStore, FormatVersion, IndexWatermark};
    use cognivium_resource_governor::IoGovernorConfig;
    use cognivium_testkit::fault::FaultAction;
    use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
    use zeroize::Zeroizing;

    use super::*;

    const KEY_ID: &str = "arn:aws:kms:local:key/index";
    const DATABASE_ID: [u8; 16] = [11; 16];
    const SECURITY_DOMAIN: [u8; 16] = [12; 16];

    mod export_tests;
    mod external_tests;
    mod interrupted_recovery;
    mod key_dependencies;
    mod publication_origin;
    mod reencryption_tests;
    mod workspace_tests;

    #[derive(Debug, Default)]
    struct Provider {
        generate_calls: AtomicUsize,
        decrypt_calls: AtomicUsize,
        generate_unavailable: bool,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            self.generate_calls.fetch_add(1, Ordering::Relaxed);
            if self.generate_unavailable {
                return Err(KeyProviderError::Unavailable);
            }
            if expected_key_id != KEY_ID {
                return Err(KeyProviderError::AccessDenied);
            }
            GeneratedDataKey::new(KEY_ID.into(), context.to_vec(), Zeroizing::new([31; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped_key: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            self.decrypt_calls.fetch_add(1, Ordering::Relaxed);
            if expected_key_id != KEY_ID || wrapped_key != context {
                return Err(KeyProviderError::AccessDenied);
            }
            Ok(Zeroizing::new([31; 32]))
        }
    }

    #[derive(Debug)]
    struct StreamingEmitter {
        bytes: Vec<u8>,
        maximum: u64,
    }

    impl ArtifactFileEmitter for StreamingEmitter {
        fn maximum_bytes(&self) -> u64 {
            self.maximum
        }

        fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
            for chunk in self.bytes.chunks(7_919) {
                output
                    .write_all(chunk)
                    .map_err(|error| StableError::new("TEST_STREAM_IO", error.to_string()))?;
            }
            Ok(())
        }
    }

    #[derive(Debug)]
    struct StreamingProducer {
        files: Vec<(String, StreamingEmitter)>,
        declared_count: usize,
        maximum_total: u64,
        calls: Arc<AtomicUsize>,
    }

    impl ArtifactSetProducer for StreamingProducer {
        fn file_count(&self) -> usize {
            self.declared_count
        }

        fn maximum_total_bytes(&self) -> u64 {
            self.maximum_total
        }

        fn produce(mut self: Box<Self>, sink: &mut dyn ArtifactBuildSink) -> Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            for (name, emitter) in &mut self.files {
                sink.write_file(name, emitter)?;
            }
            Ok(())
        }
    }

    fn streaming_producer(
        files: Vec<(String, Vec<u8>, u64)>,
        declared_count: usize,
        maximum_total: u64,
        calls: Arc<AtomicUsize>,
    ) -> Box<dyn ArtifactSetProducer> {
        Box::new(StreamingProducer {
            files: files
                .into_iter()
                .map(|(name, bytes, maximum)| (name, StreamingEmitter { bytes, maximum }))
                .collect(),
            declared_count,
            maximum_total,
            calls,
        })
    }

    fn root<'a>(historical_key_ids: &'a [&'a str]) -> TrustedEncryptedArtifactRoot<'a> {
        TrustedEncryptedArtifactRoot {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID,
            historical_key_ids,
        }
    }

    fn key() -> ArtifactKey {
        ArtifactKey {
            index_id: IndexId::parse("encrypted-index").unwrap(),
            generation: Generation(7),
        }
    }

    fn seed() -> cognivium_index_api::ArtifactManifestSeed {
        cognivium_index_api::ArtifactManifestSeed {
            format: FormatVersion { major: 1, minor: 0 },
            key: key(),
            provider: ProviderId::parse("test.encrypted-index").unwrap(),
            descriptor_digest: Digest::blake3(b"descriptor"),
            config_digest: Digest::blake3(b"config"),
            watermark: IndexWatermark {
                base_seq: CommitSeq(9),
                delta_seq: CommitSeq(9),
                schema_generation: Generation(1),
                policy_generation: Generation(1),
            },
        }
    }

    fn root_config() -> EncryptedArtifactRootConfig {
        EncryptedArtifactRootConfig {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            active_key_id: KEY_ID.into(),
            historical_key_ids: Vec::new(),
        }
    }

    fn seal(
        provider: &Provider,
        object_id: [u8; 16],
        plaintext: &[u8],
        memory: &SharedMemoryBudget,
    ) -> (Vec<u8>, ImmutableBinding) {
        let identity = ObjectIdentity {
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            object_id,
            generation: key().generation.0,
            kind: ObjectKind::Index,
        };
        let mut sink = EncryptedSink::new(
            Cursor::new(Vec::new()),
            provider,
            KEY_ID,
            identity,
            plaintext.len() as u64,
            memory,
        )
        .unwrap();
        sink.write_all(plaintext).unwrap();
        let (cursor, binding) = sink.finish().unwrap();
        (cursor.into_inner(), binding)
    }

    fn encoded_manifest(
        name: &str,
        plaintext: &[u8],
        object_id: [u8; 16],
        binding: ImmutableBinding,
    ) -> (Vec<u8>, Digest) {
        let mut logical_files = BTreeMap::new();
        logical_files.insert(
            name.to_owned(),
            ArtifactFile {
                bytes: plaintext.len() as u64,
                digest: Digest::blake3(plaintext),
            },
        );
        let logical = ArtifactManifestBody {
            seed: seed(),
            files: logical_files,
            total_bytes: plaintext.len() as u64,
        };
        let mut physical = BTreeMap::new();
        physical.insert(
            name.to_owned(),
            EncryptedArtifactFileBinding {
                object_id,
                generation: key().generation.0,
                key_id: KEY_ID.into(),
                logical_bytes: binding.logical_bytes,
                logical_digest: binding.logical_digest,
                physical_bytes: binding.physical_bytes,
                physical_digest: binding.physical_digest,
                header_digest: binding.header_digest,
                terminal_digest: binding.terminal_digest,
                data_frames: binding.data_frames,
            },
        );
        let body = EncryptedArtifactManifestBody {
            format_version: LEGACY_FORMAT_VERSION,
            database_id: DATABASE_ID,
            security_domain: SECURITY_DOMAIN,
            logical,
            physical,
            total_physical_bytes: binding.physical_bytes,
        };
        let manifest_digest = Digest::blake3(&serde_json::to_vec(&body).unwrap());
        let manifest = EncryptedArtifactManifest {
            body,
            manifest_digest: manifest_digest.clone(),
        };
        (
            serde_json::to_vec_pretty(&manifest).unwrap(),
            manifest_digest,
        )
    }

    #[test]
    fn authenticated_manifest_opens_real_multiframe_random_source() {
        let directory = tempfile::tempdir().unwrap();
        let provider = Provider::default();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let manifest_memory = ArtifactLoadMemory::isolated(64 * 1024 * 1024);
        let mut plaintext = vec![0_u8; CHUNK_BYTES + 913];
        for (index, byte) in plaintext.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let marker = b"private-index-marker";
        plaintext[211..211 + marker.len()].copy_from_slice(marker);
        let (ciphertext, binding) = seal(&provider, [21; 16], &plaintext, &memory);
        assert!(!ciphertext.windows(marker.len()).any(|part| part == marker));
        assert_eq!(memory.usage().used, 0);
        let (manifest_bytes, digest) =
            encoded_manifest("vectors.bin.enc", &plaintext, [21; 16], binding);
        let manifest = AuthenticatedEncryptedArtifactManifest::decode(
            &manifest_bytes,
            &key(),
            &digest,
            root(&[]),
            EncryptedArtifactLimits::default(),
            &manifest_memory,
        )
        .unwrap();
        let path = directory.path().join("vectors.bin.enc");
        std::fs::write(&path, &ciphertext).unwrap();
        let source = EncryptedArtifactByteSource::open(
            &path,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            IoContext::maintenance(),
            manifest.file("vectors.bin.enc").unwrap(),
            &provider,
            &memory,
        )
        .unwrap();
        assert_eq!(source.len(), plaintext.len() as u64);
        assert_eq!(source.backend_name(), "encrypted-artifact-positioned");
        let offset = CHUNK_BYTES - 37;
        let mut output = vec![0_u8; 211];
        source.read_exact_at(offset as u64, &mut output).unwrap();
        assert_eq!(output, plaintext[offset..offset + output.len()]);
        let header_bytes = u32::from_le_bytes(ciphertext[10..14].try_into().unwrap()) as usize;
        let mut tampered = ciphertext.clone();
        tampered[14 + header_bytes + 8] ^= 1;
        std::fs::write(&path, tampered).unwrap();
        let mut rejected = vec![0xa5_u8; 211];
        assert_eq!(
            source
                .read_exact_at(offset as u64, &mut rejected)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidData
        );
        assert!(rejected.iter().all(|byte| *byte == 0));
        assert!(source.usage().read_bytes >= binding.physical_bytes);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 1);
        drop(source);
        assert_eq!(memory.usage().used, 0);
        drop(manifest);
        assert_eq!(manifest_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn policy_and_physical_substitution_fail_closed_before_plaintext() {
        let directory = tempfile::tempdir().unwrap();
        let provider = Provider::default();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let manifest_memory = ArtifactLoadMemory::isolated(64 * 1024 * 1024);
        let plaintext = vec![b'a'; CHUNK_BYTES + 17];
        let (ciphertext, binding) = seal(&provider, [31; 16], &plaintext, &memory);
        let (manifest_bytes, digest) =
            encoded_manifest("data.bin.enc", &plaintext, [31; 16], binding);

        let wrong_root = TrustedEncryptedArtifactRoot {
            database_id: [99; 16],
            ..root(&[])
        };
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &manifest_bytes,
                &key(),
                &digest,
                wrong_root,
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        let revoked = TrustedEncryptedArtifactRoot {
            active_key_id: "arn:aws:kms:local:key/other",
            ..root(&[])
        };
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &manifest_bytes,
                &key(),
                &digest,
                revoked,
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);

        let manifest = AuthenticatedEncryptedArtifactManifest::decode(
            &manifest_bytes,
            &key(),
            &digest,
            root(&[]),
            EncryptedArtifactLimits::default(),
            &manifest_memory,
        )
        .unwrap();
        let (substitute, _) = seal(&provider, [32; 16], &plaintext, &memory);
        let path = directory.path().join("data.bin.enc");
        std::fs::write(&path, &substitute).unwrap();
        assert_eq!(
            EncryptedArtifactByteSource::open(
                &path,
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                IoContext::maintenance(),
                manifest.file("data.bin.enc").unwrap(),
                &provider,
                &memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);

        std::fs::write(&path, &ciphertext[..ciphertext.len() - 1]).unwrap();
        assert_eq!(
            EncryptedArtifactByteSource::open(
                &path,
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                IoContext::maintenance(),
                manifest.file("data.bin.enc").unwrap(),
                &provider,
                &memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
        assert_eq!(memory.usage().used, 0);
        drop(manifest);
        assert_eq!(manifest_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn manifest_rejects_untrusted_shape_and_unknown_fields() {
        let provider = Provider::default();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let manifest_memory = ArtifactLoadMemory::isolated(64 * 1024 * 1024);
        let plaintext = b"encrypted artifact";
        let (_, binding) = seal(&provider, [41; 16], plaintext, &memory);
        let (bytes, digest) = encoded_manifest("terms.bin.enc", plaintext, [41; 16], binding);
        let mut value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        value["unexpected"] = serde_json::json!(true);
        let unknown = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &unknown,
                &key(),
                &digest,
                root(&[]),
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );

        let mut nested_value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        nested_value["body"]["logical"]["unexpected"] = serde_json::json!(true);
        let nested_unknown = serde_json::to_vec(&nested_value).unwrap();
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &nested_unknown,
                &key(),
                &digest,
                root(&[]),
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );

        let mut manifest: EncryptedArtifactManifest = serde_json::from_slice(&bytes).unwrap();
        manifest
            .body
            .physical
            .get_mut("terms.bin.enc")
            .unwrap()
            .data_frames += 1;
        manifest.manifest_digest = Digest::blake3(&serde_json::to_vec(&manifest.body).unwrap());
        let changed = serde_json::to_vec(&manifest).unwrap();
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &changed,
                &key(),
                &manifest.manifest_digest,
                root(&[]),
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );

        let mut wrong_generation = key();
        wrong_generation.generation = Generation(8);
        assert_eq!(
            AuthenticatedEncryptedArtifactManifest::decode(
                &bytes,
                &wrong_generation,
                &digest,
                root(&[]),
                EncryptedArtifactLimits::default(),
                &manifest_memory,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(manifest_memory.snapshot().memory.used, 0);
        let starved = ArtifactLoadMemory::isolated(1);
        let error = AuthenticatedEncryptedArtifactManifest::decode(
            &bytes,
            &key(),
            &digest,
            root(&[]),
            EncryptedArtifactLimits::default(),
            &starved,
        )
        .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert!(error.retryable);
        assert_eq!(starved.snapshot().memory.used, 0);
        assert_eq!(provider.decrypt_calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn buffered_publication_installs_only_authenticated_ciphertext() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let encryption_memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            governor.clone(),
            load_memory,
            encryption_memory.clone(),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let first_marker = b"private-vector-payload-marker";
        let second_marker = b"private-term-payload-marker";
        let mut first = vec![0_u8; CHUNK_BYTES + 317];
        for (index, byte) in first.iter_mut().enumerate() {
            *byte = (index % 239) as u8;
        }
        first[101..101 + first_marker.len()].copy_from_slice(first_marker);
        let mut second = vec![b'z'; 911];
        second[17..17 + second_marker.len()].copy_from_slice(second_marker);
        let files = BTreeMap::from([
            ("vectors.bin".to_owned(), first.clone()),
            ("terms.bin".to_owned(), second.clone()),
        ]);
        let receipt = store.publish_buffered(seed(), files.clone()).unwrap();
        assert_eq!(receipt.logical_body().seed.key, key());
        assert!(receipt.total_physical_bytes() > receipt.logical_body().total_bytes);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 2);
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        assert_eq!(
            std::fs::read(artifact_root.join(crate::root_format::FILE)).unwrap(),
            crate::root_format::ENCRYPTED_BYTES
        );
        let generation = store.store.generation_path(&key()).unwrap();
        let manifest_bytes = std::fs::read(generation.join(MANIFEST_FILE)).unwrap();
        let manifest_memory = ArtifactLoadMemory::isolated(64 * 1024 * 1024);
        let manifest = AuthenticatedEncryptedArtifactManifest::decode(
            &manifest_bytes,
            &key(),
            receipt.encrypted_manifest_digest(),
            root(&[]),
            EncryptedArtifactLimits::default(),
            &manifest_memory,
        )
        .unwrap();
        assert_eq!(
            manifest.encrypted_manifest_digest(),
            receipt.encrypted_manifest_digest()
        );
        assert_eq!(
            manifest.logical_manifest_digest(),
            receipt.logical_manifest_digest()
        );
        assert_ne!(
            receipt.encrypted_manifest_digest(),
            receipt.logical_manifest_digest()
        );
        for (name, plaintext) in &files {
            let physical = std::fs::read(generation.join(name)).unwrap();
            for marker in [first_marker.as_slice(), second_marker.as_slice()] {
                assert!(!physical.windows(marker.len()).any(|part| part == marker));
            }
            let source = EncryptedArtifactByteSource::open(
                &generation.join(name),
                store.store.device_io.clone(),
                IoContext::maintenance(),
                manifest.file(name).unwrap(),
                provider.as_ref(),
                &encryption_memory,
            )
            .unwrap();
            let mut opened = vec![0_u8; plaintext.len()];
            source.read_exact_at(0, &mut opened).unwrap();
            assert_eq!(&opened, plaintext);
        }
        assert_eq!(encryption_memory.usage().used, 0);

        let reader_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let reader = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            &artifact_root,
            governor.clone(),
            reader_memory.clone(),
            encryption_memory.clone(),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let decrypt_calls = provider.decrypt_calls.load(Ordering::Relaxed);
        let starved_memory = ArtifactLoadMemory::isolated(1);
        let starved_reader = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            &artifact_root,
            governor.clone(),
            starved_memory.clone(),
            encryption_memory.clone(),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let error = starved_reader
            .open_range(&key(), receipt.encrypted_manifest_digest())
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_MEMORY");
        assert!(error.retryable);
        assert_eq!(starved_memory.snapshot().memory.used, 0);
        assert_eq!(
            provider.decrypt_calls.load(Ordering::Relaxed),
            decrypt_calls
        );
        let generate_calls = provider.generate_calls.load(Ordering::Relaxed);
        assert_eq!(
            reader
                .publish_buffered(seed(), files.clone())
                .unwrap_err()
                .code,
            "ARTIFACT_READ_ONLY"
        );
        assert_eq!(
            provider.generate_calls.load(Ordering::Relaxed),
            generate_calls
        );
        assert_eq!(
            reader
                .open_range(&key(), &Digest::blake3(b"wrong outer digest"))
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(
            provider.decrypt_calls.load(Ordering::Relaxed),
            decrypt_calls
        );
        std::fs::write(generation.join("unknown.bin"), b"unknown").unwrap();
        assert_eq!(
            reader
                .open_range(&key(), receipt.encrypted_manifest_digest())
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        assert_eq!(
            provider.decrypt_calls.load(Ordering::Relaxed),
            decrypt_calls
        );
        std::fs::remove_file(generation.join("unknown.bin")).unwrap();
        let snapshot = reader
            .open_range(&key(), receipt.encrypted_manifest_digest())
            .unwrap();
        assert_eq!(
            snapshot.manifest.manifest_digest,
            *receipt.logical_manifest_digest()
        );
        assert_eq!(
            Digest::blake3(&serde_json::to_vec(&snapshot.manifest.body).unwrap()),
            snapshot.manifest.manifest_digest
        );
        for (name, plaintext) in &files {
            let source = &snapshot.files[name].source;
            let mut opened = vec![0_u8; plaintext.len()];
            source.read_exact_at(0, &mut opened).unwrap();
            assert_eq!(&opened, plaintext);
        }
        let pinned_source = snapshot.files["vectors.bin"].source.clone();
        drop(snapshot);
        assert_eq!(
            store
                .store
                .quarantine(&key(), "must remain pinned")
                .unwrap_err()
                .code,
            "ARTIFACT_GENERATION_BUSY"
        );
        drop(pinned_source);
        assert_eq!(reader_memory.snapshot().memory.used, 0);
        assert_eq!(encryption_memory.usage().used, 0);

        let fenced_candidate = artifact_root
            .join(staging::DIRECTORY)
            .join(format!("build-{}", Uuid::now_v7()));
        std::fs::create_dir(&fenced_candidate).unwrap();
        std::fs::write(
            fenced_candidate.join(".scratch-00000000000000000001.run"),
            b"must-remain",
        )
        .unwrap();
        assert_eq!(
            LocalArtifactStore::open_existing_read_only_with_resources(
                &artifact_root,
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                ArtifactLoadMemory::isolated(64 * 1024 * 1024),
            )
            .unwrap_err()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert_eq!(
            LocalArtifactStore::open(&artifact_root).unwrap_err().code,
            "INCOMPATIBLE_FORMAT"
        );
        assert!(fenced_candidate.exists());
        let generate_calls = provider.generate_calls.load(Ordering::Relaxed);
        assert_eq!(
            store.publish_buffered(seed(), files).unwrap_err().code,
            "ARTIFACT_EXISTS"
        );
        assert_eq!(
            provider.generate_calls.load(Ordering::Relaxed),
            generate_calls
        );
        drop(manifest);
        assert_eq!(manifest_memory.snapshot().memory.used, 0);
        drop(receipt);
        assert_eq!(store.store.load_memory_snapshot().memory.used, 0);
    }

    #[test]
    fn buffered_publication_rejects_resources_and_kms_without_residue() {
        let directory = tempfile::tempdir().unwrap();
        let invalid_path = directory.path().join("invalid-root");
        let invalid = EncryptedArtifactRootConfig {
            database_id: [0; 16],
            ..root_config()
        };
        assert_eq!(
            EncryptedLocalArtifactStore::open_writable_with_resources(
                &invalid_path,
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                ArtifactLoadMemory::isolated(64 * 1024 * 1024),
                SharedMemoryBudget::new(2 * 1024 * 1024),
                Arc::new(Provider::default()),
                invalid,
            )
            .unwrap_err()
            .code,
            "ARTIFACT_CORRUPT"
        );
        assert!(!invalid_path.exists());

        let plaintext_root = directory.path().join("plaintext-root");
        drop(LocalArtifactStore::open(&plaintext_root).unwrap());
        assert_eq!(
            EncryptedLocalArtifactStore::open_writable_with_resources(
                &plaintext_root,
                DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
                ArtifactLoadMemory::isolated(64 * 1024 * 1024),
                SharedMemoryBudget::new(2 * 1024 * 1024),
                Arc::new(Provider::default()),
                root_config(),
            )
            .unwrap_err()
            .code,
            "INCOMPATIBLE_FORMAT"
        );
        assert!(!plaintext_root.join(crate::root_format::FILE).exists());

        let low_memory_root = directory.path().join("low-memory");
        let provider = Arc::new(Provider::default());
        let low_memory = EncryptedLocalArtifactStore::open_writable_with_resources(
            &low_memory_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(64 * 1024 * 1024),
            SharedMemoryBudget::new(1),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let files = BTreeMap::from([("data.bin".into(), b"private".to_vec())]);
        let error = low_memory
            .publish_buffered(seed(), files.clone())
            .unwrap_err();
        assert_eq!(error.code, "ARTIFACT_ENCRYPTION_RETRY");
        assert!(error.retryable);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
        assert!(
            std::fs::read_dir(low_memory_root.join("generations"))
                .unwrap()
                .next()
                .is_none()
        );
        assert!(
            std::fs::read_dir(low_memory_root.join(staging::DIRECTORY))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-"))
        );
        assert_eq!(low_memory.store.load_memory_snapshot().memory.used, 0);

        let kms_root = directory.path().join("kms-unavailable");
        let unavailable = Arc::new(Provider {
            generate_unavailable: true,
            ..Provider::default()
        });
        let kms_store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &kms_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(64 * 1024 * 1024),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            unavailable.clone(),
            root_config(),
        )
        .unwrap();
        let error = kms_store.publish_buffered(seed(), files).unwrap_err();
        assert_eq!(error.code, "ARTIFACT_ENCRYPTION_RETRY");
        assert!(error.retryable);
        assert_eq!(unavailable.generate_calls.load(Ordering::Relaxed), 1);
        assert!(
            std::fs::read_dir(kms_root.join("generations"))
                .unwrap()
                .next()
                .is_none()
        );
        assert!(
            std::fs::read_dir(kms_root.join(staging::DIRECTORY))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-"))
        );
        assert_eq!(kms_store.store.load_memory_snapshot().memory.used, 0);

        let io_root = directory.path().join("file-sync-failure");
        let io_provider = Arc::new(Provider::default());
        let io_store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &io_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(64 * 1024 * 1024),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            io_provider.clone(),
            root_config(),
        )
        .unwrap();
        io_store
            .store
            .inject_once(crate::PublishFailurePoint::FileSync);
        assert_eq!(
            io_store
                .publish_buffered(
                    seed(),
                    BTreeMap::from([("data.bin".into(), b"private".to_vec())]),
                )
                .unwrap_err()
                .code,
            "ARTIFACT_INJECTED_FAILURE"
        );
        assert_eq!(io_provider.generate_calls.load(Ordering::Relaxed), 1);
        assert!(
            std::fs::read_dir(io_root.join("generations"))
                .unwrap()
                .next()
                .is_none()
        );
        assert!(
            std::fs::read_dir(io_root.join(staging::DIRECTORY))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-"))
        );
        assert_eq!(io_store.store.load_memory_snapshot().memory.used, 0);
    }

    #[test]
    fn streaming_publication_encrypts_directly_and_reopens_through_catalog_owner() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            load_memory.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let marker = b"streaming-plaintext-must-not-survive";
        let mut data = vec![0_u8; CHUNK_BYTES + 913];
        for (index, byte) in data.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        data[173..173 + marker.len()].copy_from_slice(marker);
        let metadata = b"{\"format\":1}".to_vec();
        let expected_data = data.clone();
        let expected_metadata = metadata.clone();
        let maximum_total = (data.len() + metadata.len() + 128) as u64;
        let calls = Arc::new(AtomicUsize::new(0));
        let prepared = store
            .publish_streaming_for_catalog(
                seed(),
                streaming_producer(
                    vec![
                        ("data.bin".into(), data, maximum_total - 64),
                        ("meta.json".into(), metadata, 64),
                    ],
                    2,
                    maximum_total,
                    calls.clone(),
                ),
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 2);
        let logical = prepared.receipt().logical_manifest_digest().clone();
        let outer = prepared.receipt().encrypted_manifest_digest().clone();
        assert_eq!(
            prepared.receipt().logical_body().total_bytes,
            (expected_data.len() + expected_metadata.len()) as u64
        );
        let generation = store.store.generation_path(&key()).unwrap();
        for name in ["data.bin", "meta.json"] {
            let physical = std::fs::read(generation.join(name)).unwrap();
            assert!(!physical.windows(marker.len()).any(|bytes| bytes == marker));
        }
        prepared.begin_catalog_commit();

        let decrypts_before_audit = provider.decrypt_calls.load(Ordering::Relaxed);
        let dependencies = store.key_dependency_snapshot(&key(), &outer).unwrap();
        assert_eq!(dependencies.total_files, 2);
        assert_eq!(dependencies.historical_files, 0);
        assert!(dependencies.retirement_ready());
        assert_eq!(
            provider.decrypt_calls.load(Ordering::Relaxed),
            decrypts_before_audit,
            "dependency audit must not decrypt Index payloads"
        );

        let snapshot = store.open_range(&key(), &outer).unwrap();
        assert_eq!(snapshot.manifest.manifest_digest, logical);
        let mut actual_data = vec![0_u8; expected_data.len()];
        snapshot.files["data.bin"]
            .source
            .read_exact_at(0, &mut actual_data)
            .unwrap();
        assert_eq!(actual_data, expected_data);
        let mut actual_metadata = vec![0_u8; expected_metadata.len()];
        snapshot.files["meta.json"]
            .source
            .read_exact_at(0, &mut actual_metadata)
            .unwrap();
        assert_eq!(actual_metadata, expected_metadata);
        drop(snapshot);
        assert_eq!(load_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn streaming_admission_and_contract_failures_leave_no_visible_generation() {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let provider = Arc::new(Provider::default());
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            governor.clone(),
            load_memory.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap()
        .with_capacity_emergency_reserve_bytes(1);
        let calls = Arc::new(AtomicUsize::new(0));
        let held = governor
            .reserve_capacity(u64::MAX, u64::MAX - 1, 0)
            .unwrap();
        let error = store
            .publish_streaming(
                seed(),
                streaming_producer(
                    vec![("data.bin".into(), b"private".to_vec(), 64)],
                    1,
                    64,
                    calls.clone(),
                ),
            )
            .unwrap_err();
        assert_eq!(error.code, "DEVICE_CAPACITY");
        assert!(error.retryable);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 0);
        assert!(!store.store.generation_path(&key()).unwrap().exists());
        drop(held);

        let error = store
            .publish_streaming(
                seed(),
                streaming_producer(
                    vec![("data.bin".into(), b"private".to_vec(), 64)],
                    2,
                    64,
                    calls.clone(),
                ),
            )
            .unwrap_err();
        assert_eq!(error.code, "INVALID_ARTIFACT");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 1);
        assert!(!store.store.generation_path(&key()).unwrap().exists());

        let error = store
            .publish_streaming(
                seed(),
                streaming_producer(
                    vec![("data.bin".into(), b"five!".to_vec(), 4)],
                    1,
                    4,
                    calls.clone(),
                ),
            )
            .unwrap_err();
        assert_eq!(error.code, "TEST_STREAM_IO");
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(provider.generate_calls.load(Ordering::Relaxed), 2);
        assert!(!store.store.generation_path(&key()).unwrap().exists());
        assert!(
            std::fs::read_dir(artifact_root.join(staging::DIRECTORY))
                .unwrap()
                .all(|entry| !entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with("build-"))
        );
        assert_eq!(load_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn encrypted_export_pins_physical_proofs_and_exact_backup_inventory() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let receipt = store
            .publish_buffered(
                seed(),
                BTreeMap::from([("data.bin".into(), b"private-index-data".to_vec())]),
            )
            .unwrap();
        let view = store
            .export_view(&key(), receipt.encrypted_manifest_digest())
            .unwrap();
        assert_eq!(
            view.logical_manifest_digest(),
            receipt.logical_manifest_digest()
        );
        assert_eq!(view.logical_body(), receipt.logical_body());
        assert_eq!(view.files.len(), 2);
        for (path, integrity) in view.files.values() {
            let bytes = std::fs::read(path).unwrap();
            assert_eq!(bytes.len() as u64, integrity.bytes);
            assert_eq!(Digest::blake3(&bytes), integrity.digest);
        }
        let (marker, marker_integrity) = store.namespace_marker_source();
        let marker_bytes = std::fs::read(marker).unwrap();
        assert_eq!(marker_bytes.len() as u64, marker_integrity.bytes);
        assert_eq!(Digest::blake3(&marker_bytes), marker_integrity.digest);

        let source_owner = view.source_owner();
        drop(view);
        let mut installed = store.prepare_catalog_validation_snapshot(1).unwrap();
        installed.bind(&key()).unwrap();
        installed.validate_installed_exact().unwrap();
        std::fs::write(artifact_root.join("quarantine/unexpected"), b"debt").unwrap();
        let mut installed = store.prepare_catalog_validation_snapshot(1).unwrap();
        installed.bind(&key()).unwrap();
        assert_eq!(
            installed.validate_installed_exact().unwrap_err().code,
            "ARTIFACT_CORRUPT"
        );
        std::fs::remove_file(artifact_root.join("quarantine/unexpected")).unwrap();
        assert_eq!(
            store
                .prepare_catalog_snapshot(0)
                .unwrap()
                .reconcile()
                .unwrap_err()
                .code,
            "ARTIFACT_GENERATION_BUSY"
        );
        drop(source_owner);

        let backup_root = directory.path().join("backup-index-artifacts");
        let backup_generations = backup_root.join("generations");
        std::fs::create_dir_all(&backup_generations).unwrap();
        std::fs::copy(
            artifact_root.join(crate::root_format::FILE),
            backup_root.join(crate::root_format::FILE),
        )
        .unwrap();
        let source_generation = store.store.generation_path(&key()).unwrap();
        let target_generation = backup_generations.join(source_generation.file_name().unwrap());
        std::fs::create_dir(&target_generation).unwrap();
        for entry in std::fs::read_dir(&source_generation).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), target_generation.join(entry.file_name())).unwrap();
        }
        let backup = EncryptedLocalArtifactStore::open_existing_read_only_with_resources(
            &backup_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            ArtifactLoadMemory::isolated(128 * 1024 * 1024),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider,
            root_config(),
        )
        .unwrap();
        let mut catalog = backup.prepare_catalog_validation_snapshot(1).unwrap();
        catalog.bind(&key()).unwrap();
        catalog.validate_backup_exact().unwrap();

        let unknown = backup_root.join("generations").join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"unknown-index").value,
            99
        ));
        std::fs::create_dir(&unknown).unwrap();
        let mut catalog = backup.prepare_catalog_validation_snapshot(1).unwrap();
        catalog.bind(&key()).unwrap();
        assert_eq!(
            catalog.validate_backup_exact().unwrap_err().code,
            "ARTIFACT_CORRUPT"
        );
        std::fs::remove_dir(unknown).unwrap();

        let payload = target_generation.join("data.bin");
        let mut damaged = std::fs::read(&payload).unwrap();
        *damaged.last_mut().unwrap() ^= 1;
        std::fs::write(payload, damaged).unwrap();
        assert_eq!(
            backup
                .export_view(&key(), receipt.encrypted_manifest_digest())
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
    }

    #[test]
    fn encrypted_reclamation_authenticates_both_digests_and_purges_opaque_quarantine() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            load_memory.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider,
            root_config(),
        )
        .unwrap();
        let receipt = store
            .publish_buffered(
                seed(),
                BTreeMap::from([("data.bin".into(), b"private-index-data".to_vec())]),
            )
            .unwrap();
        let logical = receipt.logical_manifest_digest().clone();
        let outer = receipt.encrypted_manifest_digest().clone();
        drop(receipt);
        let generation = store.store.generation_path(&key()).unwrap();

        let mut wrong_outer_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let mut session = store
            .begin_reclamation_recovery(&mut wrong_outer_work)
            .unwrap();
        assert!(session.reserved_memory_bytes() > 0);
        assert_eq!(
            session
                .reconcile(
                    &key(),
                    &logical,
                    &Digest::blake3(b"wrong encrypted manifest"),
                    "catalog reclaimed",
                )
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        drop(session);
        assert!(generation.is_dir());

        let mut wrong_logical_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let mut session = store
            .begin_reclamation_recovery(&mut wrong_logical_work)
            .unwrap();
        assert_eq!(
            session
                .reconcile(
                    &key(),
                    &Digest::blake3(b"wrong logical manifest"),
                    &outer,
                    "catalog reclaimed",
                )
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        drop(session);
        assert!(generation.is_dir());

        let unknown = generation.join("not-in-parent-manifest");
        std::fs::write(&unknown, b"untrusted").unwrap();
        let mut inventory_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let mut session = store
            .begin_reclamation_recovery(&mut inventory_work)
            .unwrap();
        assert_eq!(
            session
                .reconcile(&key(), &logical, &outer, "catalog reclaimed")
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        drop(session);
        assert!(generation.is_dir());
        std::fs::remove_file(unknown).unwrap();

        let opened = store.open_range(&key(), &outer).unwrap();
        let source = opened.files["data.bin"].source.clone();
        drop(opened);
        let mut busy_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let mut session = store.begin_reclamation_recovery(&mut busy_work).unwrap();
        assert_eq!(
            session
                .reconcile(&key(), &logical, &outer, "catalog reclaimed")
                .unwrap_err()
                .code,
            "ARTIFACT_GENERATION_BUSY"
        );
        drop(session);
        drop(source);
        assert!(generation.is_dir());

        let mut work = ResourceBudget::new(2, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let mut session = store.begin_reclamation_recovery(&mut work).unwrap();
        let outcome = session
            .reconcile(&key(), &logical, &outer, "catalog reclaimed")
            .unwrap();
        assert!(matches!(
            outcome,
            ArtifactReclamationOutcome::Quarantined(receipt) if receipt.moved_bytes > 0
        ));
        assert_eq!(
            session
                .reconcile(&key(), &logical, &outer, "catalog reclaimed")
                .unwrap(),
            ArtifactReclamationOutcome::AbsentAfterBarrier
        );
        drop(session);
        assert!(!generation.exists());
        assert_eq!(
            std::fs::read_dir(artifact_root.join("quarantine"))
                .unwrap()
                .count(),
            1
        );

        let cutoff = crate::system_time_millis(std::time::SystemTime::now()).unwrap();
        let report = store.sweep_quarantine(cutoff, 1).unwrap();
        assert_eq!((report.scanned, report.purged), (1, 1));
        assert!(report.purged_bytes > 0);
        assert!(
            std::fs::read_dir(artifact_root.join("quarantine"))
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(load_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn prepared_encrypted_reclamation_holds_exact_exclusive_claim_until_consumed() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            load_memory.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let receipt = store
            .publish_buffered(
                seed(),
                BTreeMap::from([("data.bin".into(), b"prepared-private-index".to_vec())]),
            )
            .unwrap();
        let logical = receipt.logical_manifest_digest().clone();
        let outer = receipt.encrypted_manifest_digest().clone();
        drop(receipt);
        let generation = store.store.generation_path(&key()).unwrap();

        let mut wrong =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        assert_eq!(
            store
                .prepare_reclamation(&key(), &logical, &Digest::blake3(b"wrong"), &mut wrong)
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        assert!(generation.is_dir());

        let mut wrong_logical =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        assert_eq!(
            store
                .prepare_reclamation(
                    &key(),
                    &Digest::blake3(b"wrong logical"),
                    &outer,
                    &mut wrong_logical,
                )
                .unwrap_err()
                .code,
            "ARTIFACT_CORRUPT"
        );
        assert!(generation.is_dir());

        let opened = store.open_range(&key(), &outer).unwrap();
        let source = opened.files["data.bin"].source.clone();
        drop(opened);
        let mut busy = ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        assert_eq!(
            store
                .prepare_reclamation(&key(), &logical, &outer, &mut busy)
                .unwrap_err()
                .code,
            "ARTIFACT_GENERATION_BUSY"
        );
        drop(source);

        let mut abandoned_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let abandoned = store
            .prepare_reclamation(&key(), &logical, &outer, &mut abandoned_work)
            .unwrap();
        assert_eq!(abandoned.key(), &key());
        assert_eq!(abandoned.logical_manifest_digest(), &logical);
        assert_eq!(abandoned.encrypted_manifest_digest(), &outer);
        assert!(abandoned.reserved_memory_bytes() > 0);
        drop(abandoned);
        assert!(generation.is_dir());

        let constrained_parent = SharedMemoryBudget::new(128 * 1024 * 1024);
        let constrained_memory = ArtifactLoadMemory::new(constrained_parent.clone());
        let constrained = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            constrained_memory,
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider.clone(),
            root_config(),
        )
        .unwrap();
        let usage = constrained_parent.usage();
        let pressure = constrained_parent
            .reserve(usage.limit - usage.used - 1)
            .unwrap();
        let mut rejected_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        assert_eq!(
            constrained
                .prepare_reclamation(&key(), &logical, &outer, &mut rejected_work)
                .unwrap_err()
                .code,
            "ARTIFACT_MEMORY"
        );
        drop(pressure);
        drop(constrained);

        store
            .store
            .reclamation_faults()
            .arm(
                crate::ReclamationFaultPoint::BeforeRename,
                1,
                FaultAction::Error,
            )
            .unwrap();
        let mut faulted_work =
            ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        assert_eq!(
            store
                .prepare_reclamation(&key(), &logical, &outer, &mut faulted_work)
                .unwrap()
                .quarantine("durable catalog reclaimed")
                .unwrap_err()
                .code,
            "ARTIFACT_IO"
        );
        assert!(generation.is_dir());

        let mut work = ResourceBudget::new(1, MAX_MANIFEST_BYTES as u64 + 1, Deadline::unbounded());
        let prepared = store
            .prepare_reclamation(&key(), &logical, &outer, &mut work)
            .unwrap();
        let moved = prepared.quarantine("durable catalog reclaimed").unwrap();
        assert!(moved.moved_bytes > 0);
        assert!(!generation.exists());
        assert_eq!(load_memory.snapshot().memory.used, 0);
    }

    #[test]
    fn catalog_publication_owner_and_startup_snapshot_compensate_only_unbound_generations() {
        let directory = tempfile::tempdir().unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let provider = Arc::new(Provider::default());
        let load_memory = ArtifactLoadMemory::isolated(128 * 1024 * 1024);
        let store = EncryptedLocalArtifactStore::open_writable_with_resources(
            &artifact_root,
            DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            load_memory.clone(),
            SharedMemoryBudget::new(2 * 1024 * 1024),
            provider,
            root_config(),
        )
        .unwrap();
        let files = || BTreeMap::from([("data.bin".into(), b"private-index-data".to_vec())]);

        let abandoned = store.publish_buffered_for_catalog(seed(), files()).unwrap();
        assert!(store.store.generation_path(&key()).unwrap().is_dir());
        assert!(
            abandoned
                .quarantine("pre-WAL rejection")
                .unwrap()
                .moved_bytes
                > 0
        );
        assert!(!store.store.generation_path(&key()).unwrap().exists());

        let mut bound_seed = seed();
        bound_seed.key.generation = Generation(8);
        let bound_key = bound_seed.key.clone();
        let bound = store
            .publish_buffered_for_catalog(bound_seed, files())
            .unwrap();
        let bound_outer = bound.receipt().encrypted_manifest_digest().clone();
        bound.begin_catalog_commit();
        assert!(store.store.generation_path(&bound_key).unwrap().is_dir());

        let mut orphan_seed = seed();
        orphan_seed.key.generation = Generation(9);
        let orphan_key = orphan_seed.key.clone();
        let orphan = store
            .publish_buffered_for_catalog(orphan_seed, files())
            .unwrap();
        orphan.begin_catalog_commit();
        let mut catalog = store.prepare_catalog_snapshot(1).unwrap();
        catalog.bind(&bound_key).unwrap();
        let report = catalog.reconcile().unwrap();
        assert_eq!(report.examined, 2);
        assert_eq!(report.quarantined, 1);
        assert!(report.quarantined_bytes > 0);
        assert!(store.store.generation_path(&bound_key).unwrap().is_dir());
        assert!(!store.store.generation_path(&orphan_key).unwrap().exists());
        store.open_range(&bound_key, &bound_outer).unwrap();

        let invalid = artifact_root.join("generations/not-canonical");
        std::fs::create_dir(&invalid).unwrap();
        let mut catalog = store.prepare_catalog_snapshot(1).unwrap();
        catalog.bind(&bound_key).unwrap();
        assert_eq!(catalog.reconcile().unwrap_err().code, "ARTIFACT_CORRUPT");
        assert!(store.store.generation_path(&bound_key).unwrap().is_dir());
        assert!(invalid.is_dir());
        std::fs::remove_dir(&invalid).unwrap();

        let mut pinned_seed = seed();
        pinned_seed.key.generation = Generation(10);
        let pinned_key = pinned_seed.key.clone();
        let pinned = store
            .publish_buffered_for_catalog(pinned_seed, files())
            .unwrap();
        let pinned_outer = pinned.receipt().encrypted_manifest_digest().clone();
        pinned.begin_catalog_commit();
        let opened = store.open_range(&pinned_key, &pinned_outer).unwrap();
        let source = opened.files["data.bin"].source.clone();
        drop(opened);
        let mut catalog = store.prepare_catalog_snapshot(1).unwrap();
        catalog.bind(&bound_key).unwrap();
        assert_eq!(
            catalog.reconcile().unwrap_err().code,
            "ARTIFACT_GENERATION_BUSY"
        );
        assert!(store.store.generation_path(&pinned_key).unwrap().is_dir());
        drop(source);
        let mut catalog = store.prepare_catalog_snapshot(1).unwrap();
        catalog.bind(&bound_key).unwrap();
        assert_eq!(catalog.reconcile().unwrap().quarantined, 1);
        assert!(!store.store.generation_path(&pinned_key).unwrap().exists());

        let mut overflow = store.prepare_catalog_snapshot(1).unwrap();
        overflow.bind(&bound_key).unwrap();
        assert_eq!(overflow.bind(&key()).unwrap_err().code, "ARTIFACT_LIMIT");
        drop(overflow);
        assert_eq!(
            store.prepare_catalog_snapshot(usize::MAX).unwrap_err().code,
            "ARTIFACT_MEMORY_SIZE"
        );

        let mut unwind_seed = seed();
        unwind_seed.key.generation = Generation(11);
        let unwind_key = unwind_seed.key.clone();
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _owner = store
                .publish_buffered_for_catalog(unwind_seed, files())
                .unwrap();
            panic!("pre-WAL unwind");
        }));
        assert!(unwound.is_err());
        assert!(!store.store.generation_path(&unwind_key).unwrap().exists());
        assert_eq!(load_memory.snapshot().memory.used, 0);
    }
}
