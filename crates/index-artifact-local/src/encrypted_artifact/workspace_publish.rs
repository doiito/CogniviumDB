//! Governed artifact workspace whose scratch and final files are ciphertext
//! from their first persisted byte.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactSeekableFileEmitter,
    ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ExternalBuildPlan, ExternalIndexBuildOutput, ExternalIndexBuilder, ExternalWorkspaceUsage,
    IndexDeltaSource, ScratchArtifact, ScratchId,
};
use cognivium_resource_governor::IoContext;
use cognivium_resource_governor::durability::FileSyncBackend;
use cognivium_resource_governor::stream_io::GovernedWriter;

use super::*;
use crate::external_workspace::{CheckedDeltaSource, validate_publication_plan};
use crate::pending_final_sync::{PendingFinalSync, StoreFileSync};

#[derive(Debug)]
pub struct EncryptedArtifactWorkspacePublishedArtifacts {
    pub publication: EncryptedArtifactPublicationReceipt,
    pub output: ArtifactWorkspaceBuildOutput,
    pub workspace: ExternalWorkspaceUsage,
}

#[derive(Debug)]
pub struct EncryptedExternalPublishedArtifacts {
    pub publication: EncryptedArtifactPublicationReceipt,
    pub output: ExternalIndexBuildOutput,
    pub workspace: ExternalWorkspaceUsage,
}

pub struct PreparedEncryptedExternalPublication<'a> {
    publication: PreparedEncryptedArtifactPublication<'a>,
    output: ExternalIndexBuildOutput,
    workspace: ExternalWorkspaceUsage,
}

impl std::fmt::Debug for PreparedEncryptedExternalPublication<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedExternalPublication")
            .field("publication", &self.publication)
            .field("workspace", &self.workspace)
            .finish_non_exhaustive()
    }
}

impl<'a> PreparedEncryptedExternalPublication<'a> {
    pub fn receipt(&self) -> &EncryptedArtifactPublicationReceipt {
        self.publication.receipt()
    }

    pub fn output(&self) -> &ExternalIndexBuildOutput {
        &self.output
    }

    pub fn workspace(&self) -> ExternalWorkspaceUsage {
        self.workspace
    }

    pub fn begin_catalog_commit(self) -> (ExternalIndexBuildOutput, ExternalWorkspaceUsage) {
        let Self {
            publication,
            output,
            workspace,
        } = self;
        publication.begin_catalog_commit();
        (output, workspace)
    }

    /// Separates provider output from the common Catalog transaction owner.
    /// The returned publication remains armed until the transaction reaches
    /// its WAL boundary.
    pub fn into_catalog_parts(
        self,
    ) -> (
        PreparedEncryptedArtifactPublication<'a>,
        ExternalIndexBuildOutput,
        ExternalWorkspaceUsage,
    ) {
        let Self {
            publication,
            output,
            workspace,
        } = self;
        (publication, output, workspace)
    }

    pub fn quarantine(
        self,
        reason: &str,
    ) -> Result<cognivium_index_api::ArtifactQuarantineReceipt> {
        self.publication.quarantine(reason)
    }
}

pub struct PreparedEncryptedArtifactWorkspacePublication<'a> {
    publication: PreparedEncryptedArtifactPublication<'a>,
    output: ArtifactWorkspaceBuildOutput,
    workspace: ExternalWorkspaceUsage,
}

impl std::fmt::Debug for PreparedEncryptedArtifactWorkspacePublication<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedArtifactWorkspacePublication")
            .field("publication", &self.publication)
            .field("workspace", &self.workspace)
            .finish_non_exhaustive()
    }
}

impl<'a> PreparedEncryptedArtifactWorkspacePublication<'a> {
    pub fn receipt(&self) -> &EncryptedArtifactPublicationReceipt {
        self.publication.receipt()
    }

    pub fn output(&self) -> &ArtifactWorkspaceBuildOutput {
        &self.output
    }

    pub fn workspace(&self) -> ExternalWorkspaceUsage {
        self.workspace
    }

    pub fn begin_catalog_commit(self) -> (ArtifactWorkspaceBuildOutput, ExternalWorkspaceUsage) {
        let Self {
            publication,
            output,
            workspace,
        } = self;
        publication.begin_catalog_commit();
        (output, workspace)
    }

    /// Separates provider output from the common Catalog transaction owner.
    /// The returned publication remains armed until the transaction reaches
    /// its WAL boundary.
    pub fn into_catalog_parts(
        self,
    ) -> (
        PreparedEncryptedArtifactPublication<'a>,
        ArtifactWorkspaceBuildOutput,
        ExternalWorkspaceUsage,
    ) {
        let Self {
            publication,
            output,
            workspace,
        } = self;
        (publication, output, workspace)
    }

    pub fn quarantine(
        self,
        reason: &str,
    ) -> Result<cognivium_index_api::ArtifactQuarantineReceipt> {
        self.publication.quarantine(reason)
    }
}

#[derive(Debug, Clone)]
struct WorkspaceEntry {
    path: PathBuf,
    logical: ArtifactFile,
    physical: EncryptedArtifactFileBinding,
    allocation: Option<Arc<workspace_plan::resources::Allocation>>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct EncryptedWorkspaceAdmission {
    pub(super) plan: ArtifactWorkspacePlan,
    pub(super) limits: EncryptedArtifactLimits,
    pub(super) final_physical_upper: u64,
    pub(super) workspace_physical_upper: u64,
    pub(super) live_file_count: u64,
}

#[derive(Debug)]
struct EncryptedWorkspace<'a> {
    store: &'a EncryptedLocalArtifactStore,
    directory: &'a Path,
    context: IoContext,
    plan: ArtifactWorkspacePlan,
    generation: u64,
    next_scratch: u64,
    scratch: BTreeMap<ScratchId, WorkspaceEntry>,
    scratch_bytes: u64,
    scratch_peak_bytes: u64,
    scratch_peak_entries: u32,
    workspace_peak_bytes: u64,
    final_declared_bytes: u64,
    final_bytes: u64,
    final_physical_bytes: u64,
    finals: BTreeMap<String, WorkspaceEntry>,
    usage: crate::external_usage::WorkspaceUsageCounters,
    pending_sync: Option<PendingFinalSync>,
    resources: Option<Arc<workspace_plan::resources::WorkspaceResources>>,
}

impl<'a> EncryptedWorkspace<'a> {
    fn new(
        store: &'a EncryptedLocalArtifactStore,
        directory: &'a Path,
        context: IoContext,
        plan: ArtifactWorkspacePlan,
        generation: u64,
        pending_sync: Option<PendingFinalSync>,
        resources: Option<Arc<workspace_plan::resources::WorkspaceResources>>,
    ) -> Self {
        Self {
            store,
            directory,
            context,
            plan,
            generation,
            next_scratch: 0,
            scratch: BTreeMap::new(),
            scratch_bytes: 0,
            scratch_peak_bytes: 0,
            scratch_peak_entries: 0,
            workspace_peak_bytes: 0,
            final_declared_bytes: 0,
            final_bytes: 0,
            final_physical_bytes: 0,
            finals: BTreeMap::new(),
            usage: crate::external_usage::WorkspaceUsageCounters::default(),
            pending_sync,
            resources,
        }
    }

    fn prepare_scratch(
        &mut self,
        maximum: u64,
        extension: &str,
    ) -> Result<(ScratchId, PathBuf, u32)> {
        let admitted_bytes = self
            .scratch_bytes
            .checked_add(maximum)
            .ok_or_else(|| limit("encrypted scratch byte admission overflows"))?;
        let admitted_workspace_bytes = admitted_bytes
            .checked_add(self.final_declared_bytes)
            .ok_or_else(|| limit("encrypted workspace byte admission overflows"))?;
        let admitted_entries = u32::try_from(self.scratch.len())
            .ok()
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| limit("encrypted scratch entry admission overflows"))?;
        if maximum == 0
            || maximum > self.store.store.max_file_bytes
            || admitted_bytes > self.plan.maximum_scratch_bytes
            || admitted_workspace_bytes > self.plan.maximum_workspace_bytes
            || admitted_entries > self.plan.maximum_scratch_entries
        {
            return Err(limit(
                "encrypted scratch emitter exceeds its frozen workspace plan",
            ));
        }
        self.next_scratch = self
            .next_scratch
            .checked_add(1)
            .ok_or_else(|| limit("encrypted scratch identity exhausted"))?;
        let id = ScratchId::from_workspace(self.next_scratch);
        let path = self
            .directory
            .join(format!(".scratch-{:020}.{extension}", id.value()));
        Ok((id, path, admitted_entries))
    }

    fn register_scratch(
        &mut self,
        id: ScratchId,
        entry: WorkspaceEntry,
        admitted_entries: u32,
    ) -> Result<ScratchArtifact> {
        self.scratch_bytes = self
            .scratch_bytes
            .checked_add(entry.logical.bytes)
            .ok_or_else(|| limit("encrypted scratch byte count overflows"))?;
        self.scratch_peak_bytes = self.scratch_peak_bytes.max(self.scratch_bytes);
        self.workspace_peak_bytes = self.workspace_peak_bytes.max(
            self.scratch_bytes
                .checked_add(self.final_bytes)
                .ok_or_else(|| limit("encrypted workspace byte count overflows"))?,
        );
        self.scratch_peak_entries = self.scratch_peak_entries.max(admitted_entries);
        self.scratch.insert(id, entry.clone());
        let source = self.open_scratch(id)?.source;
        self.usage.record_scratch_write(entry.logical.bytes);
        Ok(ScratchArtifact {
            id,
            bytes: entry.logical.bytes,
            digest: entry.logical.digest,
            source,
        })
    }

    fn identity(&self, object_id: [u8; 16]) -> ObjectIdentity {
        ObjectIdentity {
            database_id: self.store.root.database_id,
            security_domain: self.store.root.security_domain,
            object_id,
            generation: self.generation,
            kind: ObjectKind::Index,
        }
    }

    fn emit(
        &self,
        path: &Path,
        maximum: u64,
        rewrite_lag: u64,
        emit: impl FnOnce(
            &mut cognivium_envelope_immutable::EncryptedSink<GovernedWriter<File>>,
        ) -> Result<()>,
        durable: bool,
    ) -> Result<(WorkspaceEntry, File)> {
        let allocation = self
            .resources
            .as_ref()
            .map(|r| {
                let maximum = maximum_physical_bytes(maximum)
                    .map_err(|_| limit("workspace file physical bound overflows"))?;
                r.allocate(maximum)
            })
            .transpose()?;
        let mut emission = self.resources.as_ref().map(|r| r.emission());
        let result = (|| {
            let object_id = uuid::Uuid::now_v7().into_bytes();
            if object_id == [0; 16] {
                return Err(corrupt("encrypted workspace object ID is invalid"));
            }
            let file = artifact_io::metadata(&self.store.store.device_io, self.context, || {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .open(path)
            })?;
            let governed =
                GovernedWriter::new(file, self.store.store.device_io.clone(), self.context);
            let mut encrypted = cognivium_envelope_immutable::EncryptedSink::new_with_rewrite_lag(
                governed,
                self.store.provider.as_ref(),
                &self.store.root.active_key_id,
                self.identity(object_id),
                maximum,
                rewrite_lag,
                &self.store.encryption_memory,
            )
            .map_err(encrypted_write_error)?;
            emit(&mut encrypted)?;
            encrypted.flush().map_err(encrypted_write_error)?;
            let (governed, binding) = encrypted.finish().map_err(encrypted_write_error)?;
            let file = governed.into_inner();
            if durable {
                #[cfg(any(test, feature = "fault-injection"))]
                self.store
                    .store
                    .maybe_fail(crate::PublishFailurePoint::FileSync)?;
                artifact_io::metadata(&self.store.store.device_io, self.context, || {
                    file.sync_all()
                })?;
            }
            let logical = ArtifactFile {
                bytes: binding.logical_bytes,
                digest: Digest::from_blake3_bytes(binding.logical_digest),
            };
            let physical = EncryptedArtifactFileBinding {
                object_id,
                generation: self.generation,
                key_id: self.store.root.active_key_id.clone(),
                logical_bytes: binding.logical_bytes,
                logical_digest: binding.logical_digest,
                physical_bytes: binding.physical_bytes,
                physical_digest: binding.physical_digest,
                header_digest: binding.header_digest,
                terminal_digest: binding.terminal_digest,
                data_frames: binding.data_frames,
            };
            if let Some(allocation) = &allocation {
                allocation.shrink(physical.physical_bytes)?;
            }
            Ok((
                WorkspaceEntry {
                    path: path.to_owned(),
                    logical,
                    physical,
                    allocation,
                },
                file,
            ))
        })();
        if result.is_err() {
            let _ = artifact_io::metadata(&self.store.store.device_io, self.context, || {
                fs::remove_file(path)
            });
        }
        if result.is_ok()
            && let Some(emission) = &mut emission
        {
            emission.completed = true;
        }
        result
    }

    fn open_entry(
        &self,
        entry: &WorkspaceEntry,
        final_file: bool,
    ) -> Result<Arc<dyn ArtifactByteSource>> {
        let lease = self
            .resources
            .as_ref()
            .map(|r| r.acquire_reader(entry.allocation.clone()))
            .transpose()?;
        let expected = EncryptedArtifactFileExpectation {
            logical: &entry.logical,
            physical: &entry.physical,
            database_id: self.store.root.database_id,
            security_domain: self.store.root.security_domain,
        };
        let mut source = EncryptedArtifactByteSource::open_with_metrics(
            &entry.path,
            self.store.store.device_io.clone(),
            self.context,
            self.store.store.range_read_metrics.clone(),
            expected,
            self.store.provider.as_ref(),
            &self.store.encryption_memory,
        )?;
        if let Some(lease) = lease {
            source = source.with_workspace_lease(lease);
        }
        if final_file {
            self.usage.record_verified_final_source(source.usage());
            Ok(self.usage.meter_final(Arc::new(source)))
        } else {
            self.usage.record_verified_source(source.usage());
            Ok(self.usage.meter(Arc::new(source)))
        }
    }

    fn finish_workspace(
        self,
        output: &ArtifactWorkspaceBuildOutput,
        backend: &dyn FileSyncBackend,
    ) -> Result<(EncryptedPublicationInventory, ExternalWorkspaceUsage)> {
        if let Some(resources) = &self.resources {
            resources.check()?;
        }
        output.verification.validate(self.plan)?;
        if !self.scratch.is_empty()
            || self.scratch_bytes != 0
            || self.finals.len() != self.plan.final_file_count as usize
            || output.verification.checked_files > self.plan.final_file_count
        {
            return Err(error(
                "ARTIFACT_WORKSPACE_CONTRACT",
                "encrypted workspace output does not match workspace ownership",
            ));
        }
        let mut usage = self.usage.snapshot();
        usage.workspace_peak_bytes = self.workspace_peak_bytes;
        usage.scratch_peak_bytes = self.scratch_peak_bytes;
        usage.scratch_peak_entries = self.scratch_peak_entries;
        let usage = usage.validate_workspace_plan(self.plan)?;
        self.finish_inventory(usage, backend)
    }

    fn finish_external(
        self,
        output: &ExternalIndexBuildOutput,
        plan: ExternalBuildPlan,
        backend: &dyn FileSyncBackend,
    ) -> Result<(EncryptedPublicationInventory, ExternalWorkspaceUsage)> {
        if !self.scratch.is_empty()
            || self.scratch_bytes != 0
            || self.finals.len() != self.plan.final_file_count as usize
            || self.final_bytes != output.receipt.final_bytes
            || self.finals.len() as u32 != output.receipt.final_file_count
            || self.scratch_peak_bytes != output.receipt.scratch_peak_bytes
            || self.scratch_peak_entries != output.receipt.scratch_peak_entries
            || output.verification.checked_files != self.plan.final_file_count
        {
            return Err(error(
                "ARTIFACT_EXTERNAL_BUILD_CONTRACT",
                "encrypted external builder receipt does not match workspace ownership",
            ));
        }
        let mut usage = self.usage.snapshot();
        usage.workspace_peak_bytes = self.workspace_peak_bytes;
        usage.scratch_peak_bytes = self.scratch_peak_bytes;
        usage.scratch_peak_entries = self.scratch_peak_entries;
        let usage = usage.validate(&output.receipt)?.validate_plan(plan)?;
        self.finish_inventory(usage, backend)
    }

    fn finish_inventory(
        self,
        usage: ExternalWorkspaceUsage,
        backend: &dyn FileSyncBackend,
    ) -> Result<(EncryptedPublicationInventory, ExternalWorkspaceUsage)> {
        if let Some(pending) = self.pending_sync {
            pending.finish(backend)?;
        }
        let mut logical_files = BTreeMap::new();
        let mut physical = BTreeMap::new();
        for (name, entry) in self.finals {
            logical_files.insert(name.clone(), entry.logical);
            physical.insert(name, entry.physical);
        }
        Ok((
            EncryptedPublicationInventory {
                format_version: LEGACY_FORMAT_VERSION,
                logical_files,
                physical,
                total_logical_bytes: self.final_bytes,
                total_physical_bytes: self.final_physical_bytes,
            },
            usage,
        ))
    }
}

impl ArtifactBuildWorkspace for EncryptedWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let maximum = emitter.maximum_bytes();
        let (id, path, admitted_entries) = self.prepare_scratch(maximum, "run.enc")?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .store
            .maybe_fail(crate::PublishFailurePoint::ScratchWrite)?;
        let (entry, _file) = self.emit(&path, maximum, 0, |sink| emitter.emit(sink), false)?;
        self.register_scratch(id, entry, admitted_entries)
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        let maximum = emitter.maximum_bytes();
        let rewrite_lag = emitter.maximum_rewrite_lag_bytes().ok_or_else(|| {
            error(
                "ARTIFACT_SEEKABLE_SCRATCH_UNSUPPORTED",
                "encrypted workspace requires a bounded rewrite declaration",
            )
        })?;
        if self
            .resources
            .as_ref()
            .is_some_and(|r| rewrite_lag > r.limits.maximum_rewrite_lag_bytes)
        {
            return Err(limit(
                "encrypted workspace rewrite exceeds its bound resource quote",
            ));
        }
        let (id, path, admitted_entries) = self.prepare_scratch(maximum, "seek.enc")?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .store
            .maybe_fail(crate::PublishFailurePoint::ScratchWrite)?;
        let (entry, _file) = self.emit(
            &path,
            maximum,
            rewrite_lag,
            |sink| emitter.emit(sink),
            false,
        )?;
        self.register_scratch(id, entry, admitted_entries)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let entry = self.scratch.get(&id).ok_or_else(|| {
            error(
                "ARTIFACT_SCRATCH_NOT_OWNED",
                "encrypted scratch artifact is not owned by this workspace",
            )
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .store
            .maybe_fail(crate::PublishFailurePoint::ScratchOpen)?;
        let source = self.open_entry(entry, false)?;
        self.usage.record_scratch_open();
        Ok(ScratchArtifact {
            id,
            bytes: entry.logical.bytes,
            digest: entry.logical.digest.clone(),
            source,
        })
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        let entry = self.scratch.get(&id).ok_or_else(|| {
            error(
                "ARTIFACT_SCRATCH_NOT_OWNED",
                "encrypted scratch artifact is not owned by this workspace",
            )
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .store
            .maybe_fail(crate::PublishFailurePoint::ScratchRemove)?;
        artifact_io::metadata(&self.store.store.device_io, self.context, || {
            fs::remove_file(&entry.path)
        })?;
        let entry = self
            .scratch
            .remove(&id)
            .expect("encrypted scratch ownership was checked before removal");
        self.scratch_bytes = self
            .scratch_bytes
            .checked_sub(entry.logical.bytes)
            .ok_or_else(|| corrupt("encrypted scratch byte accounting underflows"))?;
        self.usage.record_scratch_remove();
        Ok(())
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        validate_filename(name)?;
        if name == MANIFEST_FILE
            || self.finals.contains_key(name)
            || self.finals.len() >= self.plan.final_file_count as usize
        {
            return Err(error(
                "INVALID_ARTIFACT",
                "encrypted final artifact count or identity is invalid",
            ));
        }
        let maximum = emitter.maximum_bytes();
        self.final_declared_bytes = self
            .final_declared_bytes
            .checked_add(maximum)
            .ok_or_else(|| limit("encrypted final byte admission overflows"))?;
        let admitted_workspace_bytes = self
            .scratch_bytes
            .checked_add(self.final_declared_bytes)
            .ok_or_else(|| limit("encrypted workspace byte admission overflows"))?;
        if maximum == 0
            || maximum > self.store.store.max_file_bytes
            || self.final_declared_bytes > self.plan.maximum_final_bytes
            || admitted_workspace_bytes > self.plan.maximum_workspace_bytes
        {
            return Err(limit(
                "encrypted final emitter exceeds its frozen workspace plan",
            ));
        }
        let durable = self.pending_sync.is_none();
        let (entry, file) = self.emit(
            &self.directory.join(name),
            maximum,
            0,
            |sink| emitter.emit(sink),
            durable,
        )?;
        if let Some(pending) = &mut self.pending_sync {
            pending.push(file)?;
        }
        self.final_bytes = self
            .final_bytes
            .checked_add(entry.logical.bytes)
            .ok_or_else(|| limit("encrypted final byte count overflows"))?;
        self.final_physical_bytes = self
            .final_physical_bytes
            .checked_add(entry.physical.physical_bytes)
            .ok_or_else(|| limit("encrypted final physical byte count overflows"))?;
        if self.final_bytes > self.plan.maximum_final_bytes {
            return Err(limit("encrypted final bytes exceed the frozen plan"));
        }
        self.workspace_peak_bytes = self.workspace_peak_bytes.max(
            self.scratch_bytes
                .checked_add(self.final_bytes)
                .ok_or_else(|| limit("encrypted workspace byte count overflows"))?,
        );
        let logical = entry.logical.clone();
        self.finals.insert(name.to_owned(), entry);
        self.usage.record_final_write(logical.bytes);
        Ok(logical)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        validate_filename(name)?;
        let entry = self.finals.get(name).ok_or_else(|| {
            error(
                "ARTIFACT_FINAL_NOT_OWNED",
                "encrypted final artifact is not owned by this workspace",
            )
        })?;
        let source = self.open_entry(entry, true)?;
        self.usage.record_final_open();
        Ok(ArtifactRangeFile::new(entry.logical.clone(), source))
    }
}

impl EncryptedLocalArtifactStore {
    pub(super) fn encrypted_workspace_admission(
        &self,
        plan: ArtifactWorkspacePlan,
    ) -> Result<EncryptedWorkspaceAdmission> {
        let plan = validate_publication_plan(&self.store, plan)?;
        let limits = EncryptedArtifactLimits::for_logical_limits(
            self.store.max_file_bytes,
            self.store.max_generation_bytes,
        )?;
        let final_count = usize::try_from(plan.final_file_count)
            .map_err(|_| limit("encrypted final file count exceeds address space"))?;
        let final_physical_upper =
            encrypted_aggregate_physical_upper(plan.maximum_final_bytes, final_count)?;
        if final_physical_upper > limits.max_physical_generation_bytes {
            return Err(limit(
                "encrypted workspace final physical upper exceeds generation limit",
            ));
        }
        let live_file_count = u64::from(plan.maximum_scratch_entries)
            .checked_add(u64::from(plan.final_file_count))
            .ok_or_else(|| limit("encrypted workspace live file count overflows"))?;
        let workspace_physical_upper = encrypted_aggregate_physical_upper(
            plan.maximum_workspace_bytes,
            usize::try_from(live_file_count)
                .map_err(|_| limit("encrypted workspace file count exceeds address space"))?,
        )?;
        Ok(EncryptedWorkspaceAdmission {
            plan,
            limits,
            final_physical_upper,
            workspace_physical_upper,
            live_file_count,
        })
    }

    fn require_unpublished_generation(
        &self,
        key: &cognivium_index_api::ArtifactKey,
        context: IoContext,
    ) -> Result<()> {
        let final_path = self.store.generation_path(key)?;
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
        Ok(())
    }

    pub fn publish_external(
        &self,
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
        plan: ExternalBuildPlan,
        builder: Box<dyn ExternalIndexBuilder>,
    ) -> Result<EncryptedExternalPublishedArtifacts> {
        self.store.require_writable()?;
        self.root.validate()?;
        crate::bound_manifest::ManifestBinding::Seed(&seed).validate()?;
        let source_shape = source.shape().validate()?;
        source_shape.validate_watermark(seed.watermark)?;
        let plan = plan.validate(source_shape)?;
        let admission = self.encrypted_workspace_admission(plan.workspace_plan())?;
        let context = self.store.io_context();
        self.require_unpublished_generation(&seed.key, context)?;
        let manifest_memory =
            self.store
                .load_memory
                .reserve_manifest(encrypted_manifest_memory_charge(
                    admission.limits.max_manifest_bytes,
                )?)?;
        let _capacity = capacity::reserve_external(
            admission.workspace_physical_upper,
            admission.live_file_count,
            &self.store.root,
            &self.store.device_io,
            context,
            self.store.capacity_emergency_reserve_bytes,
            &self.store.capacity_counters,
        )?;
        let staging = staging::OwnedStaging::create(&self.store, context)?;
        let mut checked_source = CheckedDeltaSource::new(source, source_shape);
        let mut workspace = EncryptedWorkspace::new(
            self,
            &staging.path,
            context,
            admission.plan,
            seed.key.generation.0,
            None,
            None,
        );
        let output = builder.build(seed.watermark, &mut checked_source, &mut workspace)?;
        checked_source.validate_output(&seed, plan, &output)?;
        let (inventory, workspace_usage) =
            workspace.finish_external(&output, plan, &StoreFileSync(&self.store))?;
        if inventory.total_physical_bytes > admission.final_physical_upper {
            return Err(limit(
                "encrypted external final physical bytes exceed admitted upper",
            ));
        }
        let publication = self.finish_publication(
            staging,
            seed,
            inventory,
            admission.limits,
            manifest_memory,
            context,
        )?;
        Ok(EncryptedExternalPublishedArtifacts {
            publication,
            output,
            workspace: workspace_usage,
        })
    }

    pub fn publish_external_for_catalog(
        &self,
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
        plan: ExternalBuildPlan,
        builder: Box<dyn ExternalIndexBuilder>,
    ) -> Result<PreparedEncryptedExternalPublication<'_>> {
        let key = seed.key.clone();
        let mut completed = None;
        let publication = self.prepare_publication_for_catalog(&key, || {
            let published = self.publish_external(seed, source, plan, builder)?;
            completed = Some((published.output, published.workspace));
            Ok(published.publication)
        })?;
        let (output, workspace) = completed.ok_or_else(|| {
            corrupt("encrypted external publication output disappeared before catalog handoff")
        })?;
        Ok(PreparedEncryptedExternalPublication {
            publication,
            output,
            workspace,
        })
    }

    pub fn workspace_sync_memory_bytes(
        &self,
        plan: ArtifactWorkspacePlan,
        participants: usize,
    ) -> Result<usize> {
        crate::pending_final_sync::required_memory_bytes(
            validate_publication_plan(&self.store, plan)?,
            participants,
        )
    }

    pub fn publish_workspace(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<EncryptedArtifactWorkspacePublishedArtifacts> {
        self.publish_workspace_core(seed, producer, None, &StoreFileSync(&self.store))
    }

    pub fn publish_workspace_with_sync(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        memory: &SharedMemoryBudget,
        participants: usize,
    ) -> Result<EncryptedArtifactWorkspacePublishedArtifacts> {
        self.publish_workspace_core(
            seed,
            producer,
            Some((memory, participants)),
            &StoreFileSync(&self.store),
        )
    }

    pub fn publish_workspace_for_catalog(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<PreparedEncryptedArtifactWorkspacePublication<'_>> {
        self.prepare_workspace_for_catalog(seed, producer, None)
    }

    /// Retains compensating ownership through joined final-file sync and the
    /// authenticated final reopen, exactly as the immediate publication does.
    pub fn publish_workspace_for_catalog_with_sync(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        memory: &SharedMemoryBudget,
        participants: usize,
    ) -> Result<PreparedEncryptedArtifactWorkspacePublication<'_>> {
        self.prepare_workspace_for_catalog(seed, producer, Some((memory, participants)))
    }

    fn prepare_workspace_for_catalog(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        sync: Option<(&SharedMemoryBudget, usize)>,
    ) -> Result<PreparedEncryptedArtifactWorkspacePublication<'_>> {
        self.prepare_workspace_for_catalog_with_resources(seed, producer, sync, None)
    }

    pub(super) fn prepare_workspace_for_catalog_with_resources(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        sync: Option<(&SharedMemoryBudget, usize)>,
        resources: Option<&Arc<workspace_plan::resources::WorkspaceResources>>,
    ) -> Result<PreparedEncryptedArtifactWorkspacePublication<'_>> {
        let key = seed.key.clone();
        let mut completed = None;
        let publication = self.prepare_publication_with_opener(
            &key,
            || {
                let published = self.publish_workspace_core_with_resources(
                    seed,
                    producer,
                    sync,
                    &StoreFileSync(&self.store),
                    resources,
                )?;
                completed = Some((published.output, published.workspace));
                Ok(published.publication)
            },
            |prepared| {
                let binding = EncryptedArtifactPhysicalBinding::new(
                    prepared.receipt().manifest.body.format_version,
                    prepared.receipt().encrypted_manifest_digest().clone(),
                )?;
                self.open_range_bound_with_resources(
                    &key,
                    &binding,
                    resources.map(|r| r.deadline()),
                    resources,
                )
            },
        )?;
        let (output, workspace) = completed.ok_or_else(|| {
            corrupt("encrypted workspace publication output disappeared before catalog handoff")
        })?;
        Ok(PreparedEncryptedArtifactWorkspacePublication {
            publication,
            output,
            workspace,
        })
    }

    fn publish_workspace_core(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        sync: Option<(&SharedMemoryBudget, usize)>,
        backend: &dyn FileSyncBackend,
    ) -> Result<EncryptedArtifactWorkspacePublishedArtifacts> {
        self.publish_workspace_core_with_resources(seed, producer, sync, backend, None)
    }

    fn publish_workspace_core_with_resources(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        sync: Option<(&SharedMemoryBudget, usize)>,
        backend: &dyn FileSyncBackend,
        resources: Option<&Arc<workspace_plan::resources::WorkspaceResources>>,
    ) -> Result<EncryptedArtifactWorkspacePublishedArtifacts> {
        self.store.require_writable()?;
        self.root.validate()?;
        crate::bound_manifest::ManifestBinding::Seed(&seed).validate()?;
        producer.validate_seed(&seed)?;
        let mut admission = self.encrypted_workspace_admission(producer.plan())?;
        if let Some(resources) = resources {
            resources.check()?;
            admission.limits.max_manifest_bytes = admission
                .limits
                .max_manifest_bytes
                .min(resources.manifest_bytes);
        }
        let plan = admission.plan;
        let context = self.store.io_context();
        self.require_unpublished_generation(&seed.key, context)?;
        let manifest_memory =
            self.store
                .load_memory
                .reserve_manifest(encrypted_manifest_memory_charge(
                    admission.limits.max_manifest_bytes,
                )?)?;
        let pending_sync = sync
            .map(|(memory, participants)| {
                PendingFinalSync::new(plan, participants, memory, &self.store.device_io, context)
            })
            .transpose()?;
        let _capacity = capacity::reserve_external(
            resources.map_or(admission.workspace_physical_upper, |r| r.payload_limit()),
            admission.live_file_count,
            &self.store.root,
            &self.store.device_io,
            context,
            self.store.capacity_emergency_reserve_bytes,
            &self.store.capacity_counters,
        )?;
        let staging = staging::OwnedStaging::create(&self.store, context)?;
        let mut workspace = EncryptedWorkspace::new(
            self,
            &staging.path,
            context,
            plan,
            seed.key.generation.0,
            pending_sync,
            resources.cloned(),
        );
        let output = producer.produce(&mut workspace)?;
        let (inventory, workspace_usage) = workspace.finish_workspace(&output, backend)?;
        if inventory.total_physical_bytes > admission.final_physical_upper {
            return Err(limit(
                "encrypted workspace final physical bytes exceed admitted upper",
            ));
        }
        let publication = self.finish_publication(
            staging,
            seed,
            inventory,
            admission.limits,
            manifest_memory,
            context,
        )?;
        Ok(EncryptedArtifactWorkspacePublishedArtifacts {
            publication,
            output,
            workspace: workspace_usage,
        })
    }
}
