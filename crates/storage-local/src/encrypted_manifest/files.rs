//! Durable Storage v7 Control publication. The caller holds the database root
//! lock for this owner's entire lifetime; an incomplete write fences the owner.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_common::{
    Result, SharedMemoryBudget, StableError,
    publication::{PublicationPhase, RecoveryFence, RecoveryStatus},
};
use cognivium_envelope_crypto::{
    Header, KeyProvider, MAX_HEADER_BYTES, ObjectIdentity, ObjectKind, new_sealer_for,
};
use cognivium_envelope_immutable::maximum_physical_bytes;
use cognivium_resource_governor::stream_io::{
    GovernedWriter, metadata_operation, metadata_result_operation,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, filesystem_available_bytes};
use cognivium_storage_columnar::{
    ByteSource, ColumnCodecRegistry, RowGroupCachePool, SegmentReader,
};
use cognivium_storage_delta::ImmutableRun;
use cognivium_types::CommitSeq;
use zeroize::Zeroizing;

use super::{EncryptedManifest, head, immutable_writer, root, stream};
use crate::config::LocalStorageConfig;
use crate::encrypted_source::{EncryptedSourceExpectation, EncryptedStorageByteSource};
use crate::file_source::FileByteSource;
use crate::physical_metrics::{ControlFile, ControlWriter, PhysicalMetrics};
use crate::read_view::FileReadView;
use crate::{metadata_io, publisher};

const HEAD_NAME: &str = "MANIFEST.head";
const SLOT_NAMES: [&str; 2] = ["MANIFEST-0.enc", "MANIFEST-1.enc"];
const FILE_METADATA_ALLOWANCE: u64 = 64 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FaultPoint {
    SlotFileSynced,
    SlotReplaced,
    SlotDirectorySynced,
    HeadFileSynced,
    HeadReplaced,
    HeadDirectorySynced,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct VerifiedPublication {
    pub generation: u64,
    pub durable_head: u64,
    pub slot: u8,
}

#[derive(Clone, Copy)]
pub(crate) struct SemanticReaders<'a> {
    pub cache: &'a RowGroupCachePool,
    pub codecs: &'a Arc<ColumnCodecRegistry>,
}

pub(crate) struct EncryptedOwnerDependencies<'a, 'path> {
    pub database_dir: &'path Path,
    pub config: &'a LocalStorageConfig,
    pub readers: SemanticReaders<'a>,
    pub governor: &'a DeviceIoGovernor,
    pub memory: &'a SharedMemoryBudget,
    pub provider: &'a dyn KeyProvider,
    pub root: root::TrustedEncryptedRoot<'a>,
}

#[derive(Debug)]
pub(crate) struct OpenedEncryptedManifest {
    pub manifest: EncryptedManifest,
    pub file_view: Arc<FileReadView>,
    pub head_proof: AuthenticatedHeadProof,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct AuthenticatedHeadProof {
    digest: [u8; 32],
    bytes: u64,
    payload_digest: [u8; 32],
    generation: u64,
    slot: u8,
}

enum OpenedEncryptedFile {
    Base(Arc<SegmentReader>),
    Run(Arc<ImmutableRun>),
}

struct OpenedReaders {
    bases: Vec<Arc<SegmentReader>>,
    runs: Vec<Arc<ImmutableRun>>,
}

struct VerifiedNewFiles {
    view: Arc<FileReadView>,
    coalesce_control_writes: bool,
}

pub(crate) struct EncryptedManifestFiles<'a> {
    database_dir: PathBuf,
    directory: PathBuf,
    config: &'a LocalStorageConfig,
    readers: SemanticReaders<'a>,
    governor: &'a DeviceIoGovernor,
    memory: &'a SharedMemoryBudget,
    provider: &'a dyn KeyProvider,
    root: root::TrustedEncryptedRoot<'a>,
    allowed_keys: Vec<&'a str>,
    fence: Arc<RecoveryFence>,
    head: Option<head::ManifestHead>,
    current_view: Option<Arc<FileReadView>>,
    control: Option<Arc<resident_control::ResidentControlVersion>>,
    reclaim_ready: bool,
    physical_metrics: Arc<PhysicalMetrics>,
    retired: retirement::RetirementLedger,
}

/// Authenticated owner state without borrows into runtime-owned resources.
/// The caller keeps the exclusive database root lock while this is detached.
#[derive(Debug)]
pub(crate) struct DetachedEncryptedManifestFiles {
    database_dir: PathBuf,
    config: LocalStorageConfig,
    database_id: [u8; 16],
    security_domain: [u8; 16],
    active_key_id: String,
    historical_key_ids: Vec<String>,
    fence: Arc<RecoveryFence>,
    head: head::ManifestHead,
    current_view: Arc<FileReadView>,
    control: Arc<resident_control::ResidentControlVersion>,
    reclaim_ready: bool,
    physical_metrics: Arc<PhysicalMetrics>,
    retired: retirement::RetirementLedger,
}

impl DetachedEncryptedManifestFiles {
    pub(crate) fn capture_backup_members(
        &self,
    ) -> Result<(
        Arc<ResidentControlVersion>,
        Arc<FileReadView>,
        u64,
        CommitSeq,
    )> {
        if self.recovery_status().recovery_required || !self.control.matches_head(&self.head) {
            return Err(corrupt());
        }
        Ok((
            self.control.clone(),
            self.current_view.clone(),
            self.head.generation,
            CommitSeq(self.head.durable_head),
        ))
    }
    pub(crate) fn physical_metrics(&self) -> Arc<PhysicalMetrics> {
        self.physical_metrics.clone()
    }
    pub(crate) fn recovery_status(&self) -> RecoveryStatus {
        self.fence.status()
    }
}

impl std::fmt::Debug for EncryptedManifestFiles<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedManifestFiles")
            .field("directory", &self.directory)
            .field("head", &self.head)
            .field("recovery", &self.fence.status())
            .finish_non_exhaustive()
    }
}

impl<'a> EncryptedManifestFiles<'a> {
    pub(crate) fn detach(self) -> Result<DetachedEncryptedManifestFiles> {
        let head = self.head.ok_or_else(corrupt)?;
        let current_view = self.current_view.ok_or_else(corrupt)?;
        let control = self.control.ok_or_else(corrupt)?;
        Ok(DetachedEncryptedManifestFiles {
            database_dir: self.database_dir,
            config: self.config.clone(),
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: self.root.active_key_id.to_owned(),
            historical_key_ids: self
                .root
                .historical_key_ids
                .iter()
                .map(|key| (*key).to_owned())
                .collect(),
            fence: self.fence,
            head,
            current_view,
            control,
            reclaim_ready: self.reclaim_ready,
            physical_metrics: self.physical_metrics,
            retired: self.retired,
        })
    }

    /// Rebinds the same authenticated state to a new short-lived borrow set.
    /// No Control or immutable file is reopened; the root lock remains held.
    pub(crate) fn rebind(
        dependencies: EncryptedOwnerDependencies<'a, '_>,
        detached: &mut Option<DetachedEncryptedManifestFiles>,
    ) -> Result<Self> {
        let EncryptedOwnerDependencies {
            database_dir,
            config,
            readers,
            governor,
            memory,
            provider,
            root,
        } = dependencies;
        let state = detached.as_ref().ok_or_else(corrupt)?;
        if state.database_dir != database_dir
            || state.config != *config
            || state.database_id != root.database_id
            || state.security_domain != root.security_domain
            || state.active_key_id != root.active_key_id
            || state.historical_key_ids.len() != root.historical_key_ids.len()
            || state
                .historical_key_ids
                .iter()
                .zip(root.historical_key_ids)
                .any(|(old, new)| old != new)
        {
            return Err(corrupt());
        }
        let mut owner = Self::new(
            EncryptedOwnerDependencies {
                database_dir,
                config,
                readers,
                governor,
                memory,
                provider,
                root,
            },
            Some(state.physical_metrics.clone()),
        )?;
        if !state.control.matches(&owner) {
            return Err(corrupt());
        }
        let detached = detached.take().ok_or_else(corrupt)?;
        owner.fence = detached.fence;
        owner.head = Some(detached.head);
        owner.current_view = Some(detached.current_view);
        owner.control = Some(detached.control);
        owner.reclaim_ready = detached.reclaim_ready;
        owner.retired = detached.retired;
        Ok(owner)
    }

    fn new(
        dependencies: EncryptedOwnerDependencies<'a, '_>,
        physical_metrics: Option<Arc<PhysicalMetrics>>,
    ) -> Result<Self> {
        let EncryptedOwnerDependencies {
            database_dir,
            config,
            readers,
            governor,
            memory,
            provider,
            root,
        } = dependencies;
        config.validate()?;
        let context = IoContext::commit_recovery();
        let _context = context.enter()?;
        root.validate_disk(database_dir, governor)?;
        let directory = database_dir.join("base");
        if let Some(metadata) =
            metadata_io::optional_symlink_metadata(&directory, governor, context)?
            && !metadata.file_type().is_dir()
        {
            return Err(corrupt());
        }
        if metadata_io::optional_symlink_metadata(
            &directory.join("MANIFEST.json"),
            governor,
            context,
        )?
        .is_some()
        {
            return Err(corrupt());
        }
        let physical_metrics = match physical_metrics {
            Some(metrics) if metrics.shares_account(memory) => metrics,
            Some(_) => return Err(corrupt()),
            None => PhysicalMetrics::new(memory)?,
        };
        Ok(Self {
            database_dir: database_dir.to_owned(),
            directory,
            config,
            readers,
            governor,
            memory,
            provider,
            root,
            allowed_keys: root.allowed_keys()?,
            fence: physical_metrics.fence(),
            head: None,
            current_view: None,
            control: None,
            reclaim_ready: false,
            physical_metrics,
            retired: retirement::RetirementLedger::default(),
        })
    }

    /// Only a separately proved empty encrypted root may initialize Storage.
    pub(crate) fn initialize(
        database_dir: &Path,
        config: &'a LocalStorageConfig,
        readers: SemanticReaders<'a>,
        governor: &'a DeviceIoGovernor,
        memory: &'a SharedMemoryBudget,
        provider: &'a dyn KeyProvider,
        root: root::TrustedEncryptedRoot<'a>,
    ) -> Result<(Self, EncryptedManifest)> {
        let mut owner = Self::new(
            EncryptedOwnerDependencies {
                database_dir,
                config,
                readers,
                governor,
                memory,
                provider,
                root,
            },
            None,
        )?;
        let context = IoContext::commit_recovery();
        let _context = context.enter()?;
        if metadata_io::optional_symlink_metadata(&owner.directory, governor, context)?.is_none() {
            metadata_io::create_dir(&owner.directory, governor, context)?;
            metadata_io::sync_directory(database_dir, governor, context)?;
        }
        let empty = metadata_operation(governor, context, || {
            Ok(fs::read_dir(&owner.directory)?
                .next()
                .transpose()?
                .is_none())
        })?;
        if !empty {
            return Err(corrupt());
        }
        let manifest = EncryptedManifest {
            format_version: 7,
            retired: Default::default(),
            generation: 1,
            database_id: root.database_id,
            security_domain: root.security_domain,
            logical: crate::manifest::Manifest {
                format_version: crate::manifest::CURRENT_FORMAT_VERSION,
                generation: 1,
                base_watermark: cognivium_types::CommitSeq(0),
                durable_delta_watermark: cognivium_types::CommitSeq(0),
                bases: Vec::new(),
                runs: Vec::new(),
                range_watermarks: crate::manifest::uniform_coverage(
                    crate::manifest::CURRENT_FORMAT_VERSION,
                    cognivium_types::CommitSeq(0),
                ),
            },
            physical: Vec::new(),
        };
        owner.publish_from(None, &manifest)?;
        Ok((owner, manifest))
    }

    /// Only the slot named by the authenticated head is opened. A damaged
    /// selected slot never triggers fallback to the other slot.
    pub(crate) fn reopen(
        database_dir: &Path,
        config: &'a LocalStorageConfig,
        readers: SemanticReaders<'a>,
        governor: &'a DeviceIoGovernor,
        memory: &'a SharedMemoryBudget,
        provider: &'a dyn KeyProvider,
        root: root::TrustedEncryptedRoot<'a>,
    ) -> Result<(Self, EncryptedManifest)> {
        let (owner, opened) = Self::reopen_with_view(
            database_dir,
            config,
            readers,
            governor,
            memory,
            provider,
            root,
        )?;
        Ok((owner, opened.manifest))
    }

    pub(crate) fn reopen_with_view(
        database_dir: &Path,
        config: &'a LocalStorageConfig,
        readers: SemanticReaders<'a>,
        governor: &'a DeviceIoGovernor,
        memory: &'a SharedMemoryBudget,
        provider: &'a dyn KeyProvider,
        root: root::TrustedEncryptedRoot<'a>,
    ) -> Result<(Self, OpenedEncryptedManifest)> {
        let mut owner = Self::new(
            EncryptedOwnerDependencies {
                database_dir,
                config,
                readers,
                governor,
                memory,
                provider,
                root,
            },
            None,
        )?;
        let context = IoContext::commit_recovery();
        let _context = context.enter()?;
        let metadata = metadata_io::optional_symlink_metadata(&owner.directory, governor, context)?
            .ok_or_else(corrupt)?;
        if !metadata.file_type().is_dir() {
            return Err(corrupt());
        }
        let pending = resident_control::PendingControlVersion::new(&owner)?;
        let (verified_head, head_input) = owner.read_opened_head()?;
        let head_digest = verified_head.digest;
        let head_bytes = verified_head.bytes;
        let head = verified_head.head;
        let (verified_model, manifest_input) = owner.read_opened_manifest(&head)?;
        let manifest = verified_model.manifest;
        let metadata_owner = crate::read_view::MetadataOwner::reserve(&manifest.logical, memory)?;
        let opened = owner.open_all_files(&manifest)?;
        let file_view = FileReadView::with_metadata_owner(
            manifest.logical.clone(),
            opened.bases,
            opened.runs,
            config,
            None,
            Some(metadata_owner),
        )?;
        let head_proof = AuthenticatedHeadProof {
            digest: head_digest,
            bytes: head_bytes,
            payload_digest: head.payload_digest,
            generation: head.generation,
            slot: head.slot,
        };
        let active_bytes = manifest.physical.iter().try_fold(
            head_bytes.checked_add(head.file_bytes).ok_or_else(limit)?,
            |total, file| total.checked_add(file.physical_bytes).ok_or_else(limit),
        )?;
        let mut namespace = retirement::RetiredNamespace::new(&manifest.retired, memory)?;
        owner.physical_metrics.observe_directory(
            &owner.directory,
            config,
            governor,
            &metadata_io::MetadataMemoryPool::new(memory.clone()),
            active_bytes,
            |name| reclaim::recognized_name(name, &[]) && namespace.observe(name),
        )?;
        namespace.finish()?;
        owner.restore_retirement(&manifest)?;
        let historical_key = owner
            .physical_metrics
            .key_owners
            .lease(head.key_id != root.active_key_id)?;
        owner.control = Some(pending.complete(&head, head_input, manifest_input, historical_key));
        owner.head = Some(head);
        owner.current_view = Some(file_view.clone());
        owner.reclaim_ready = true;
        Ok((
            owner,
            OpenedEncryptedManifest {
                manifest,
                file_view,
                head_proof,
            },
        ))
    }

    pub(crate) fn recovery_status(&self) -> RecoveryStatus {
        self.fence.status()
    }

    /// Staging is allowed only after this owner has authenticated the current
    /// head and only for its immediate successor generation.
    pub(crate) fn stage_file(
        &mut self,
        generation: u64,
        ordinal: usize,
        role: crate::manifest::FileRole,
    ) -> Result<immutable_writer::EncryptedStagedImmutable> {
        self.require_stage_generation(generation)?;
        let control_pair = self.admit_staged_output(role)?;
        self.create_staged_file(generation, ordinal, role)
            .map(|staged| staged.with_control_pair(control_pair))
    }

    pub(crate) fn stage_file_with_creation_hook(
        &mut self,
        generation: u64,
        ordinal: usize,
        role: crate::manifest::FileRole,
        before_create: impl FnOnce()
            -> Result<Option<crate::publisher::staging_cleanup::CleanupTracker>>,
    ) -> Result<immutable_writer::EncryptedStagedImmutable> {
        self.require_stage_generation(generation)?;
        let control_pair = self.admit_staged_output(role)?;
        let staged = immutable_writer::EncryptedStagedImmutable::begin_with_creation_hook(
            self.stage_context(),
            generation,
            ordinal,
            role,
            before_create,
        )?;
        self.reclaim_ready = false;
        Ok(staged.with_control_pair(control_pair))
    }

    fn require_stage_generation(&self, generation: u64) -> Result<()> {
        if !self.fence.is_healthy() {
            return Err(StableError::new(
                "RECOVERY_REQUIRED",
                "encrypted Storage owner is fenced",
            ));
        }
        let head = self.head.as_ref().ok_or_else(corrupt)?;
        if head.generation.checked_add(1) != Some(generation) {
            return Err(corrupt());
        }
        Ok(())
    }

    fn create_staged_file(
        &mut self,
        generation: u64,
        ordinal: usize,
        role: crate::manifest::FileRole,
    ) -> Result<immutable_writer::EncryptedStagedImmutable> {
        self.require_stage_generation(generation)?;
        let staged = immutable_writer::EncryptedStagedImmutable::begin(
            self.stage_context(),
            generation,
            ordinal,
            role,
        )?;
        self.reclaim_ready = false;
        Ok(staged)
    }

    fn stage_context(&self) -> immutable_writer::EncryptedStageContext<'_> {
        immutable_writer::EncryptedStageContext {
            database_dir: &self.database_dir,
            config: self.config,
            governor: self.governor,
            memory: self.memory,
            provider: self.provider,
            root: self.root,
            physical_metrics: &self.physical_metrics,
        }
    }

    fn head_policy(&self) -> head::HeadPolicy<'_> {
        head::HeadPolicy {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            head_key_ids: &self.allowed_keys,
            slot_key_ids: &self.allowed_keys,
            max_manifest_file_bytes: self.config.max_manifest_bytes,
            memory: self.memory,
        }
    }

    fn current_head_for(&self, authenticated: &EncryptedManifest) -> Result<&head::ManifestHead> {
        let head = self.head.as_ref().ok_or_else(corrupt)?;
        let view = self.current_view.as_ref().ok_or_else(corrupt)?;
        let payload = authenticated.encode_plaintext(
            self.config,
            self.root.database_id,
            self.root.security_domain,
            &self.allowed_keys,
        )?;
        if authenticated.generation != head.generation
            || *blake3::hash(&payload).as_bytes() != head.payload_digest
            || authenticated.logical != view.manifest
        {
            return Err(corrupt());
        }
        Ok(head)
    }

    pub(crate) fn physical_metrics(&self) -> Arc<PhysicalMetrics> {
        self.physical_metrics.clone()
    }

    pub(crate) fn publish_from(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
    ) -> Result<VerifiedPublication> {
        self.publish_with_hook(previous, next, &|_| Ok(()))
    }

    fn publish_with_hook(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
    ) -> Result<VerifiedPublication> {
        self.publish_with_metadata(previous, next, hook, None)
    }

    fn publish_with_metadata(
        &mut self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
        metadata_budget: Option<&SharedMemoryBudget>,
    ) -> Result<VerifiedPublication> {
        let prepared = self.prepare_control_publication(previous, next, metadata_budget)?;
        self.publish_prepared_control(prepared, hook)
    }

    fn validate_transition(
        &self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
    ) -> Result<()> {
        match (&self.head, previous) {
            (None, None)
                if next.generation == 1
                    && next.logical.base_watermark.0 == 0
                    && next.logical.durable_delta_watermark.0 == 0
                    && next.logical.bases.is_empty()
                    && next.logical.runs.is_empty()
                    && next.physical.is_empty() =>
            {
                if !next.retired.is_empty() {
                    return Err(corrupt());
                }
                Ok(())
            }
            (Some(head), Some(previous)) => {
                let encoded = previous.encode_plaintext(
                    self.config,
                    self.root.database_id,
                    self.root.security_domain,
                    &self.allowed_keys,
                )?;
                if previous.generation != head.generation
                    || *blake3::hash(&encoded).as_bytes() != head.payload_digest
                    || head.generation.checked_add(1) != Some(next.generation)
                    || next.logical.durable_delta_watermark.0 < head.durable_head
                    || next.format_version < previous.format_version
                {
                    return Err(corrupt());
                }
                Ok(())
            }
            _ => Err(corrupt()),
        }
    }

    fn verify_and_sync_new_files(
        &self,
        previous: Option<&EncryptedManifest>,
        next: &EncryptedManifest,
        context: IoContext,
        metadata_owner: Option<Arc<crate::read_view::MetadataOwner>>,
        outputs: immutable_writer::PreparedDataOutputs<'_>,
    ) -> Result<VerifiedNewFiles> {
        if self.current_view.as_ref().map(|view| &view.manifest)
            != previous.map(|manifest| &manifest.logical)
        {
            return Err(corrupt());
        }
        let mut unsynced_new_files = false;
        let mut saw_new_file = false;
        let mut all_new_files_admitted = true;
        let watermark = crate::manifest::coverage_map(&next.logical, self.config)?.maximum();
        let mut bases = Vec::new();
        let mut runs = Vec::new();
        bases
            .try_reserve_exact(next.logical.bases.len())
            .map_err(|_| allocation_failed())?;
        runs.try_reserve_exact(next.logical.runs.len())
            .map_err(|_| allocation_failed())?;
        for (index, (physical, logical)) in
            next.physical.iter().zip(logical_files(next)).enumerate()
        {
            if let Some(previous) = previous
                && let Some(old_index) = previous
                    .physical
                    .iter()
                    .position(|binding| binding.file_id == physical.file_id)
            {
                let old_physical = &previous.physical[old_index];
                let old_logical = logical_files(previous).nth(old_index).ok_or_else(corrupt)?;
                if old_physical != physical || old_logical != logical {
                    return Err(corrupt());
                }
                let prior = self.current_view.as_ref().ok_or_else(corrupt)?;
                if index < next.logical.bases.len() {
                    bases.push(prior.bases.get(old_index).ok_or_else(corrupt)?.clone());
                } else {
                    let run_index = old_index
                        .checked_sub(previous.logical.bases.len())
                        .ok_or_else(corrupt)?;
                    runs.push(prior.runs.get(run_index).ok_or_else(corrupt)?.clone());
                }
                continue;
            }
            let path = self.directory.join(&logical.name);
            let opened = self.open_bound_file(next, index, watermark)?;
            let already_synced = if let Some(output) = outputs.get(index) {
                // Borrow the exact authenticated-open descriptor, not a second
                // name lookup that might observe a different physical inode.
                let input = match &opened {
                    OpenedEncryptedFile::Base(reader) => reader.physical_backup_input(),
                    OpenedEncryptedFile::Run(reader) => reader.physical_backup_input(),
                }
                .ok_or_else(corrupt)?;
                let metadata = metadata_io::physical_metadata(input.input, self.governor, context)?;
                output.matches(
                    &self.physical_metrics,
                    self.memory,
                    &path,
                    physical.expected_identity(
                        self.root.database_id,
                        self.root.security_domain,
                        logical.role,
                    ),
                    physical.physical_digest,
                    &metadata,
                )
            } else {
                false
            };
            saw_new_file = true;
            all_new_files_admitted &= already_synced
                && outputs
                    .get(index)
                    .is_some_and(|output| output.control_pair_admitted());
            if !already_synced {
                publisher::sync_existing_file_governed(&path, self.governor, context)?;
                unsynced_new_files = true;
            }
            match opened {
                OpenedEncryptedFile::Base(reader) => bases.push(reader),
                OpenedEncryptedFile::Run(reader) => runs.push(reader),
            }
        }
        let view = FileReadView::with_metadata_owner(
            next.logical.clone(),
            bases,
            runs,
            self.config,
            self.current_view.as_deref(),
            metadata_owner,
        )?;
        if unsynced_new_files {
            metadata_io::sync_directory(&self.directory, self.governor, context)?;
        }
        Ok(VerifiedNewFiles {
            view,
            coalesce_control_writes: saw_new_file && all_new_files_admitted,
        })
    }

    fn open_all_files(&self, manifest: &EncryptedManifest) -> Result<OpenedReaders> {
        let watermark = crate::manifest::coverage_map(&manifest.logical, self.config)?.maximum();
        let mut bases = Vec::new();
        let mut runs = Vec::new();
        bases
            .try_reserve_exact(manifest.logical.bases.len())
            .map_err(|_| allocation_failed())?;
        runs.try_reserve_exact(manifest.logical.runs.len())
            .map_err(|_| allocation_failed())?;
        for index in 0..manifest.physical.len() {
            match self.open_bound_file(manifest, index, watermark)? {
                OpenedEncryptedFile::Base(reader) => bases.push(reader),
                OpenedEncryptedFile::Run(reader) => runs.push(reader),
            }
        }
        Ok(OpenedReaders { bases, runs })
    }

    fn open_bound_file(
        &self,
        manifest: &EncryptedManifest,
        index: usize,
        watermark: CommitSeq,
    ) -> Result<OpenedEncryptedFile> {
        let physical = &manifest.physical[index];
        let logical = manifest
            .logical
            .bases
            .get(index)
            .map(|base| &base.file)
            .unwrap_or_else(|| &manifest.logical.runs[index - manifest.logical.bases.len()].file);
        let maximum_logical = match logical.role {
            crate::manifest::FileRole::Base => self.config.columnar.max_segment_bytes as u64,
            crate::manifest::FileRole::DeltaRun => self
                .config
                .columnar
                .max_segment_bytes
                .checked_add(1_024)
                .ok_or_else(limit)? as u64,
        };
        let maximum_physical = maximum_physical_bytes(logical.bytes).map_err(|_| limit())?;
        let historical_key = self
            .physical_metrics
            .key_owners
            .lease(physical.key_id != self.root.active_key_id)?;
        let source: Arc<dyn ByteSource> = Arc::new(
            EncryptedStorageByteSource::open(
                &self.directory.join(&logical.name),
                self.governor.clone(),
                EncryptedSourceExpectation {
                    provider: self.provider,
                    expected_key_id: &physical.key_id,
                    expected_identity: physical.expected_identity(
                        self.root.database_id,
                        self.root.security_domain,
                        logical.role,
                    ),
                    binding: physical.immutable_binding(),
                    max_logical_bytes: maximum_logical,
                    max_physical_bytes: maximum_physical,
                    memory: self.memory,
                },
            )?
            .with_historical_key(historical_key),
        );
        if let Some(base) = manifest.logical.bases.get(index) {
            crate::manifest::open_encrypted_base_source(
                source,
                base,
                watermark,
                self.config,
                self.readers.cache,
                self.readers.codecs,
            )
            .map(|reader| OpenedEncryptedFile::Base(Arc::new(reader)))
        } else {
            crate::manifest::open_encrypted_run_source(
                source,
                &manifest.logical.runs[index - manifest.logical.bases.len()],
                self.config,
                self.readers.cache,
                self.readers.codecs,
            )
            .map(|reader| OpenedEncryptedFile::Run(Arc::new(reader)))
        }
    }
}

fn logical_files(
    manifest: &EncryptedManifest,
) -> impl Iterator<Item = &crate::manifest::FileBinding> {
    manifest
        .logical
        .bases
        .iter()
        .map(|base| &base.file)
        .chain(manifest.logical.runs.iter().map(|run| &run.file))
}

fn create_new(path: &Path, governor: &DeviceIoGovernor, context: IoContext) -> Result<File> {
    metadata_operation(governor, context, || {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
    })
}

fn sync_file(file: &File, governor: &DeviceIoGovernor, context: IoContext) -> Result<()> {
    metadata_operation(governor, context, || file.sync_all())
}

fn reserve_memory(
    memory: &SharedMemoryBudget,
    bytes: usize,
) -> Result<cognivium_common::MemoryReservation> {
    memory.reserve(bytes).map_err(|_| StableError {
        code: "STORAGE_MANIFEST_MEMORY".into(),
        message: "encrypted Storage manifest memory budget exhausted".into(),
        retryable: true,
    })
}

fn source_error(error: io::Error) -> StableError {
    if let Some(stable) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
    {
        return stable.clone();
    }
    if matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
    ) {
        StableError {
            code: "IO_ADMISSION_TIMEOUT".into(),
            message: "encrypted Storage manifest I/O not admitted".into(),
            retryable: true,
        }
    } else if error.kind() == io::ErrorKind::UnexpectedEof {
        corrupt()
    } else {
        StableError::new("IO_ERROR", "encrypted Storage manifest I/O failed")
    }
}

fn corrupt() -> StableError {
    StableError::new(
        "STORAGE_CORRUPT",
        "encrypted Storage manifest files are invalid",
    )
}

fn limit() -> StableError {
    StableError::new(
        "STORAGE_LIMIT",
        "encrypted Storage manifest files exceed limit",
    )
}

fn allocation_failed() -> StableError {
    StableError::new(
        "MEMORY_ALLOCATION_FAILED",
        "encrypted Storage file allocation failed",
    )
}

mod admission;
pub(super) use admission::AdmittedControlPair;
mod backup;
mod compaction;
pub(crate) use compaction::PrepaidCompactionFees;
mod control_publication;
pub(crate) mod control_reader;
mod freeze;
mod history;
mod reclaim;
mod reencryption;
mod resident_control;
mod retirement;
mod unpublished_run;
pub(crate) use reencryption::{ReencryptedStoragePublication, ReencryptionPreparation};
pub(crate) use resident_control::ResidentControlVersion;
pub(crate) use retirement::RetirementAdmission;
#[cfg(test)]
mod tests;
pub(crate) mod usage;
