use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::emitter_io::{BoundedSeekable, BoundedWriter};
use crate::file_source::GovernedArtifactSource;
use crate::pending_final_sync::{PendingFinalSync, StoreFileSync};
use crate::staging::OwnedStaging;
use crate::{
    LocalArtifactStore, MANIFEST_FILE, MAX_ARTIFACT_FILES, MAX_MANIFEST_BYTES, error, io_error,
    json_error, validate_digest, validate_filename, validate_key,
};
use cognivium_common::stream_io::DigestingWriter;
use cognivium_common::{Digest, Result, SharedMemoryBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactManifest, ArtifactManifestBody, ArtifactManifestSeed, ArtifactRangeFile,
    ArtifactSeekableFileEmitter, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan,
    ArtifactWorkspaceProducer, ArtifactWorkspacePublishedArtifacts, ExternalBuildPlan,
    ExternalBuildSourceShape, ExternalIndexBuildOutput, ExternalIndexBuilder,
    ExternalPublishedArtifacts, ExternalWorkspaceUsage, IndexDelta, IndexDeltaSource,
    ScratchArtifact, ScratchId,
};
use cognivium_resource_governor::IoContext;
use cognivium_resource_governor::durability::FileSyncBackend;
use cognivium_resource_governor::stream_io::GovernedWriter;
use cognivium_types::CommitSeq;

#[derive(Debug, Clone)]
struct ScratchEntry {
    path: PathBuf,
    metadata: ArtifactFile,
}

#[derive(Debug)]
struct LocalExternalWorkspace<'a> {
    store: &'a LocalArtifactStore,
    directory: &'a Path,
    context: IoContext,
    plan: ArtifactWorkspacePlan,
    next_scratch: u64,
    scratch: BTreeMap<ScratchId, ScratchEntry>,
    scratch_bytes: u64,
    scratch_peak_bytes: u64,
    scratch_peak_entries: u32,
    workspace_peak_bytes: u64,
    final_declared_bytes: u64,
    final_bytes: u64,
    finals: BTreeMap<String, ArtifactFile>,
    usage: crate::external_usage::WorkspaceUsageCounters,
    pending_sync: Option<PendingFinalSync>,
}

impl<'a> LocalExternalWorkspace<'a> {
    fn new(
        store: &'a LocalArtifactStore,
        directory: &'a Path,
        context: IoContext,
        plan: ArtifactWorkspacePlan,
    ) -> Self {
        Self {
            store,
            directory,
            context,
            plan,
            next_scratch: 0,
            scratch: BTreeMap::new(),
            scratch_bytes: 0,
            scratch_peak_bytes: 0,
            scratch_peak_entries: 0,
            workspace_peak_bytes: 0,
            final_declared_bytes: 0,
            final_bytes: 0,
            finals: BTreeMap::new(),
            usage: crate::external_usage::WorkspaceUsageCounters::default(),
            pending_sync: None,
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
            .ok_or_else(|| error("ARTIFACT_LIMIT", "scratch byte admission overflow"))?;
        let admitted_workspace_bytes = admitted_bytes
            .checked_add(self.final_declared_bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace byte admission overflow"))?;
        let admitted_entries = u32::try_from(self.scratch.len())
            .ok()
            .and_then(|count| count.checked_add(1))
            .ok_or_else(|| error("ARTIFACT_LIMIT", "scratch entry admission overflow"))?;
        if maximum == 0
            || maximum > self.store.max_file_bytes
            || admitted_bytes > self.plan.maximum_scratch_bytes
            || admitted_workspace_bytes > self.plan.maximum_workspace_bytes
            || admitted_entries > self.plan.maximum_scratch_entries
        {
            return Err(error(
                "ARTIFACT_LIMIT",
                "scratch emitter exceeds its frozen external build plan",
            ));
        }
        self.next_scratch = self
            .next_scratch
            .checked_add(1)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "scratch identity exhausted"))?;
        let id = ScratchId::from_workspace(self.next_scratch);
        let path = self
            .directory
            .join(format!(".scratch-{:020}.{extension}", id.value()));
        Ok((id, path, admitted_entries))
    }

    fn register_scratch(
        &mut self,
        id: ScratchId,
        path: PathBuf,
        metadata: ArtifactFile,
        admitted_entries: u32,
    ) -> Result<ScratchArtifact> {
        self.scratch_bytes = self
            .scratch_bytes
            .checked_add(metadata.bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "scratch byte count overflow"))?;
        self.scratch_peak_bytes = self.scratch_peak_bytes.max(self.scratch_bytes);
        self.workspace_peak_bytes = self.workspace_peak_bytes.max(
            self.scratch_bytes
                .checked_add(self.final_bytes)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace byte count overflow"))?,
        );
        self.scratch_peak_entries = self.scratch_peak_entries.max(admitted_entries);
        self.scratch.insert(
            id,
            ScratchEntry {
                path,
                metadata: metadata.clone(),
            },
        );
        let source = self.open_scratch(id)?.source;
        self.usage.record_scratch_write(metadata.bytes);
        Ok(ScratchArtifact {
            id,
            bytes: metadata.bytes,
            digest: metadata.digest,
            source,
        })
    }

    fn emit(
        &self,
        path: &Path,
        maximum: u64,
        emitter: &mut dyn ArtifactFileEmitter,
        durable: bool,
    ) -> Result<ArtifactFile> {
        self.emit_owned(path, maximum, emitter, durable)
            .map(|(metadata, _file)| metadata)
    }

    fn emit_owned(
        &self,
        path: &Path,
        maximum: u64,
        emitter: &mut dyn ArtifactFileEmitter,
        durable: bool,
    ) -> Result<(ArtifactFile, File)> {
        let result = (|| {
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(io_error)?;
            let governed = GovernedWriter::new(file, self.store.device_io.clone(), self.context);
            let digesting = DigestingWriter::new(governed);
            let mut bounded = BoundedWriter::new(digesting, maximum);
            emitter.emit(&mut bounded)?;
            bounded.flush().map_err(io_error)?;
            let (governed, digest, bytes) = bounded.finish().finish();
            let file: File = governed.into_inner();
            if durable {
                #[cfg(any(test, feature = "fault-injection"))]
                self.store
                    .maybe_fail(crate::PublishFailurePoint::FileSync)?;
                crate::io::metadata(&self.store.device_io, self.context, || file.sync_all())?;
            }
            Ok((
                ArtifactFile {
                    bytes,
                    digest: Digest::from_blake3_bytes(digest),
                },
                file,
            ))
        })();
        if result.is_err() {
            let _ = crate::io::metadata(&self.store.device_io, self.context, || {
                fs::remove_file(path)
            });
        }
        result
    }

    fn emit_seekable(
        &self,
        path: &Path,
        maximum: u64,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ArtifactFile> {
        let result = (|| {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(io_error)?;
            let governed = GovernedWriter::new(file, self.store.device_io.clone(), self.context);
            let mut bounded = BoundedSeekable::new(governed, maximum);
            emitter.emit(&mut bounded)?;
            bounded.flush().map_err(io_error)?;
            let bytes = bounded.seek(SeekFrom::End(0)).map_err(io_error)?;
            bounded.seek(SeekFrom::Start(0)).map_err(io_error)?;
            let mut remaining = bytes;
            let mut buffer = vec![0_u8; 64 * 1024];
            let mut hasher = blake3::Hasher::new();
            while remaining != 0 {
                let count = usize::try_from(remaining.min(buffer.len() as u64))
                    .map_err(|_| error("ARTIFACT_LIMIT", "seekable readback exceeds usize"))?;
                bounded.read_exact(&mut buffer[..count]).map_err(io_error)?;
                hasher.update(&buffer[..count]);
                remaining -= count as u64;
            }
            let (governed, tracked_bytes) = bounded.finish();
            if tracked_bytes != bytes {
                return Err(error(
                    "ARTIFACT_EXTERNAL_BUILD_CONTRACT",
                    "seekable scratch tracked length disagrees with its file",
                ));
            }
            let _file: File = governed.into_inner();
            Ok(ArtifactFile {
                bytes,
                digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
            })
        })();
        if result.is_err() {
            let _ = crate::io::metadata(&self.store.device_io, self.context, || {
                fs::remove_file(path)
            });
        }
        result
    }

    fn finish_external(
        self,
        output: &ExternalIndexBuildOutput,
        plan: ExternalBuildPlan,
    ) -> Result<(BTreeMap<String, ArtifactFile>, u64, ExternalWorkspaceUsage)> {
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
                "external builder receipt does not match workspace ownership",
            ));
        }
        let mut usage = self.usage.snapshot();
        usage.workspace_peak_bytes = self.workspace_peak_bytes;
        usage.scratch_peak_bytes = self.scratch_peak_bytes;
        usage.scratch_peak_entries = self.scratch_peak_entries;
        let usage = usage.validate(&output.receipt)?.validate_plan(plan)?;
        Ok((self.finals, self.final_bytes, usage))
    }

    fn finish_workspace(
        self,
        output: &ArtifactWorkspaceBuildOutput,
        backend: &dyn FileSyncBackend,
    ) -> Result<(BTreeMap<String, ArtifactFile>, u64, ExternalWorkspaceUsage)> {
        output.verification.validate(self.plan)?;
        if !self.scratch.is_empty()
            || self.scratch_bytes != 0
            || self.finals.len() != self.plan.final_file_count as usize
            || output.verification.checked_files > self.plan.final_file_count
        {
            return Err(error(
                "ARTIFACT_WORKSPACE_CONTRACT",
                "workspace producer output does not match workspace ownership",
            ));
        }
        let mut usage = self.usage.snapshot();
        usage.workspace_peak_bytes = self.workspace_peak_bytes;
        usage.scratch_peak_bytes = self.scratch_peak_bytes;
        usage.scratch_peak_entries = self.scratch_peak_entries;
        let usage = usage.validate_workspace_plan(self.plan)?;
        if let Some(pending) = self.pending_sync {
            pending.finish(backend)?;
        }
        Ok((self.finals, self.final_bytes, usage))
    }
}

impl ArtifactBuildWorkspace for LocalExternalWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let maximum = emitter.maximum_bytes();
        let (id, path, admitted_entries) = self.prepare_scratch(maximum, "run")?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .maybe_fail(crate::PublishFailurePoint::ScratchWrite)?;
        let metadata = self.emit(&path, maximum, emitter, false)?;
        self.register_scratch(id, path, metadata, admitted_entries)
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        let maximum = emitter.maximum_bytes();
        let (id, path, admitted_entries) = self.prepare_scratch(maximum, "seek")?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .maybe_fail(crate::PublishFailurePoint::ScratchWrite)?;
        let metadata = self.emit_seekable(&path, maximum, emitter)?;
        self.register_scratch(id, path, metadata, admitted_entries)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let entry = self.scratch.get(&id).ok_or_else(|| {
            error(
                "ARTIFACT_SCRATCH_NOT_OWNED",
                "scratch artifact is not owned by this workspace",
            )
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .maybe_fail(crate::PublishFailurePoint::ScratchOpen)?;
        let source = GovernedArtifactSource::open(
            &entry.path,
            entry.metadata.bytes,
            self.store.device_io.clone(),
            self.context,
            self.store.range_read_metrics.clone(),
        )?;
        let verified = source.verify_digest(&entry.metadata.digest);
        self.usage.record_verified_source(source.usage());
        verified?;
        self.usage.record_scratch_open();
        let source = self.usage.meter(Arc::new(source));
        Ok(ScratchArtifact {
            id,
            bytes: entry.metadata.bytes,
            digest: entry.metadata.digest.clone(),
            source,
        })
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        let entry = self.scratch.get(&id).ok_or_else(|| {
            error(
                "ARTIFACT_SCRATCH_NOT_OWNED",
                "scratch artifact is not owned by this workspace",
            )
        })?;
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .maybe_fail(crate::PublishFailurePoint::ScratchRemove)?;
        crate::io::metadata(&self.store.device_io, self.context, || {
            fs::remove_file(&entry.path)
        })?;
        let entry = self
            .scratch
            .remove(&id)
            .expect("scratch ownership was checked before removal");
        self.scratch_bytes = self
            .scratch_bytes
            .checked_sub(entry.metadata.bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "scratch byte accounting underflow"))?;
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
                "external final artifact count or identity is invalid",
            ));
        }
        let maximum = emitter.maximum_bytes();
        self.final_declared_bytes = self
            .final_declared_bytes
            .checked_add(maximum)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "final byte admission overflow"))?;
        let admitted_workspace_bytes = self
            .scratch_bytes
            .checked_add(self.final_declared_bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace byte admission overflow"))?;
        if maximum == 0
            || maximum > self.store.max_file_bytes
            || self.final_declared_bytes > self.plan.maximum_final_bytes
            || admitted_workspace_bytes > self.plan.maximum_workspace_bytes
        {
            return Err(error(
                "ARTIFACT_LIMIT",
                "final emitter exceeds its frozen external build plan",
            ));
        }
        let (metadata, file) = self.emit_owned(
            &self.directory.join(name),
            maximum,
            emitter,
            self.pending_sync.is_none(),
        )?;
        if let Some(pending) = &mut self.pending_sync {
            pending.push(file)?;
        }
        self.final_bytes = self
            .final_bytes
            .checked_add(metadata.bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "final byte count overflow"))?;
        if self.final_bytes > self.plan.maximum_final_bytes {
            return Err(error(
                "ARTIFACT_LIMIT",
                "external final bytes exceed the frozen plan",
            ));
        }
        self.workspace_peak_bytes = self.workspace_peak_bytes.max(
            self.scratch_bytes
                .checked_add(self.final_bytes)
                .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace byte count overflow"))?,
        );
        self.finals.insert(name.to_owned(), metadata.clone());
        self.usage.record_final_write(metadata.bytes);
        Ok(metadata)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        validate_filename(name)?;
        let metadata = self.finals.get(name).cloned().ok_or_else(|| {
            error(
                "ARTIFACT_FINAL_NOT_OWNED",
                "final artifact is not owned by this workspace",
            )
        })?;
        let source = GovernedArtifactSource::open(
            &self.directory.join(name),
            metadata.bytes,
            self.store.device_io.clone(),
            self.context,
            self.store.range_read_metrics.clone(),
        )?;
        let _verification_memory = self
            .store
            .load_memory
            .reserve_verification(crate::file_source::VERIFY_WORKING_MEMORY_BYTES)?;
        let verified = source.verify_digest(&metadata.digest);
        self.usage.record_verified_final_source(source.usage());
        self.usage.record_final_open();
        let source = self.usage.meter_final(Arc::new(source));
        verified?;
        Ok(ArtifactRangeFile::new(metadata, source))
    }
}

pub(crate) struct CheckedDeltaSource<'a> {
    inner: &'a mut dyn IndexDeltaSource,
    shape: ExternalBuildSourceShape,
    records: u64,
    bytes: u64,
    previous_commit: Option<CommitSeq>,
    exhausted: bool,
}

impl<'a> CheckedDeltaSource<'a> {
    pub(crate) fn new(
        inner: &'a mut dyn IndexDeltaSource,
        shape: ExternalBuildSourceShape,
    ) -> Self {
        Self {
            inner,
            shape,
            records: 0,
            bytes: 0,
            previous_commit: None,
            exhausted: false,
        }
    }

    pub(crate) fn validate_output(
        &self,
        seed: &ArtifactManifestSeed,
        plan: ExternalBuildPlan,
        output: &ExternalIndexBuildOutput,
    ) -> Result<()> {
        if !self.exhausted
            || output.receipt.source_records != self.records
            || output.receipt.source_bytes != self.bytes
            || output.watermark.base_seq != self.shape.snapshot
            || output.watermark.delta_seq != self.shape.snapshot
            || seed.watermark != output.watermark
        {
            return Err(error(
                "ARTIFACT_EXTERNAL_BUILD_CONTRACT",
                "external builder did not consume its frozen source exactly",
            ));
        }
        output.receipt.validate(self.shape, plan)?;
        validate_digest(&output.receipt.run_chain_digest)
    }
}

impl IndexDeltaSource for CheckedDeltaSource<'_> {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&cognivium_index_api::ExternalBuildProjection> {
        self.inner.projection()
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        if self.exhausted {
            return Ok(None);
        }
        let Some(delta) = self.inner.next()? else {
            self.exhausted = true;
            return Ok(None);
        };
        if delta.commit_seq > self.shape.snapshot
            || self
                .previous_commit
                .is_some_and(|previous| delta.commit_seq < previous)
        {
            return Err(error(
                "ARTIFACT_EXTERNAL_SOURCE",
                "external build source watermark is invalid",
            ));
        }
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external source record count overflow"))?;
        let record_bytes = index_delta_memory_bytes(&delta)?;
        self.bytes = self
            .bytes
            .checked_add(record_bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external source byte count overflow"))?;
        let text_bytes =
            u64::try_from(delta.text.as_ref().map_or(0, String::len)).unwrap_or(u64::MAX);
        if self.records > self.shape.maximum_records
            || self.bytes > self.shape.maximum_input_bytes
            || record_bytes > self.shape.maximum_record_bytes
            || text_bytes > self.shape.maximum_text_bytes
        {
            return Err(error(
                "ARTIFACT_EXTERNAL_SOURCE",
                "external build source exceeds its declared shape",
            ));
        }
        self.previous_commit = Some(delta.commit_seq);
        Ok(Some(delta))
    }

    fn next_sparse(&mut self) -> Result<Option<cognivium_index_api::sparse::SparseDocument>> {
        if self.exhausted {
            return Ok(None);
        }
        let Some(document) = self.inner.next_sparse()? else {
            self.exhausted = true;
            return Ok(None);
        };
        if document.source_commit > self.shape.snapshot {
            return Err(error(
                "ARTIFACT_EXTERNAL_SOURCE",
                "external sparse source watermark is invalid",
            ));
        }
        self.records = self
            .records
            .checked_add(1)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external source record count overflow"))?;
        let record_bytes = document
            .embedding
            .usage
            .input_bytes
            .checked_add(document.key.tenant.as_str().len() as u64)
            .and_then(|bytes| bytes.checked_add(document.key.resource_id.as_str().len() as u64))
            .and_then(|bytes| {
                (document.embedding.entries.len() as u64)
                    .checked_mul(8)
                    .and_then(|entries| bytes.checked_add(entries))
            })
            .and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external sparse record bytes overflow"))?;
        self.bytes = self
            .bytes
            .checked_add(record_bytes)
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external source byte count overflow"))?;
        if self.records > self.shape.maximum_records
            || self.bytes > self.shape.maximum_input_bytes
            || record_bytes > self.shape.maximum_record_bytes
            || document.embedding.usage.input_bytes > self.shape.maximum_text_bytes
        {
            return Err(error(
                "ARTIFACT_EXTERNAL_SOURCE",
                "external sparse source exceeds its declared shape",
            ));
        }
        Ok(Some(document))
    }
}

impl LocalArtifactStore {
    pub(crate) fn publish_external_generation(
        &self,
        seed: ArtifactManifestSeed,
        source: &mut dyn IndexDeltaSource,
        plan: ExternalBuildPlan,
        builder: Box<dyn ExternalIndexBuilder>,
    ) -> Result<ExternalPublishedArtifacts> {
        let context = self.io_context();
        validate_key(&seed.key)?;
        validate_digest(&seed.descriptor_digest)?;
        validate_digest(&seed.config_digest)?;
        let source_shape = source.shape().validate()?;
        source_shape.validate_watermark(seed.watermark)?;
        let plan = plan.validate(source_shape)?;
        let entry_limit = u64::from(plan.maximum_scratch_entries)
            .checked_add(u64::from(plan.final_file_count))
            .and_then(|entries| entries.checked_add(1))
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external build entry count overflow"))?;
        let byte_limit = plan.maximum_workspace_bytes;
        if plan.final_file_count as usize > MAX_ARTIFACT_FILES
            || entry_limit > MAX_ARTIFACT_FILES as u64
            || plan.maximum_final_bytes > self.max_generation_bytes
            || byte_limit > self.max_generation_bytes
        {
            return Err(error(
                "ARTIFACT_LIMIT",
                "external build plan exceeds local store limits",
            ));
        }
        let final_path = self.generation_path(&seed.key)?;
        if final_path.exists() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let live_file_count = u64::from(plan.maximum_scratch_entries)
            .checked_add(u64::from(plan.final_file_count))
            .ok_or_else(|| error("ARTIFACT_LIMIT", "external live file count overflow"))?;
        let _capacity = crate::capacity::reserve_external(
            byte_limit,
            live_file_count,
            &self.root,
            &self.device_io,
            context,
            self.capacity_emergency_reserve_bytes,
            &self.capacity_counters,
        )?;
        let staging = OwnedStaging::create(self, context)?;
        (|| {
            let mut checked_source = CheckedDeltaSource::new(source, source_shape);
            let mut workspace =
                LocalExternalWorkspace::new(self, &staging.path, context, plan.workspace_plan());
            let output = builder.build(seed.watermark, &mut checked_source, &mut workspace)?;
            checked_source.validate_output(&seed, plan, &output)?;
            let (files, total_bytes, workspace_usage) = workspace.finish_external(&output, plan)?;
            let body = ArtifactManifestBody {
                seed,
                files,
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
                    "external artifact manifest exceeds byte limit",
                ));
            }
            crate::io::write_new_synced(
                &staging.path.join(MANIFEST_FILE),
                &manifest_bytes,
                &self.device_io,
                context,
            )?;
            staging.install(&final_path)?;
            Ok(ExternalPublishedArtifacts {
                manifest,
                output,
                workspace: workspace_usage,
            })
        })()
    }

    pub(crate) fn publish_workspace_generation(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        self.publish_workspace_core(seed, producer, None, &StoreFileSync(self))
    }

    pub(crate) fn publish_workspace_generation_synced(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        memory: &SharedMemoryBudget,
        participants: usize,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        self.publish_workspace_core(
            seed,
            producer,
            Some((memory, participants)),
            &StoreFileSync(self),
        )
    }

    fn publish_workspace_core(
        &self,
        seed: ArtifactManifestSeed,
        producer: Box<dyn ArtifactWorkspaceProducer>,
        sync: Option<(&SharedMemoryBudget, usize)>,
        backend: &dyn FileSyncBackend,
    ) -> Result<ArtifactWorkspacePublishedArtifacts> {
        let context = self.io_context();
        validate_key(&seed.key)?;
        validate_digest(&seed.descriptor_digest)?;
        validate_digest(&seed.config_digest)?;
        producer.validate_seed(&seed)?;
        let plan = validate_publication_plan(self, producer.plan())?;
        let pending_sync = sync
            .map(|(memory, participants)| {
                PendingFinalSync::new(plan, participants, memory, &self.device_io, context)
            })
            .transpose()?;
        let final_path = self.generation_path(&seed.key)?;
        if final_path.exists() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let live_file_count = u64::from(plan.maximum_scratch_entries)
            .checked_add(u64::from(plan.final_file_count))
            .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace live file count overflow"))?;
        let _capacity = crate::capacity::reserve_external(
            plan.maximum_workspace_bytes,
            live_file_count,
            &self.root,
            &self.device_io,
            context,
            self.capacity_emergency_reserve_bytes,
            &self.capacity_counters,
        )?;
        let staging = OwnedStaging::create(self, context)?;
        (|| {
            let mut workspace = LocalExternalWorkspace::new(self, &staging.path, context, plan);
            workspace.pending_sync = pending_sync;
            let output = producer.produce(&mut workspace)?;
            let (files, total_bytes, workspace_usage) =
                workspace.finish_workspace(&output, backend)?;
            let body = ArtifactManifestBody {
                seed,
                files,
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
                    "workspace artifact manifest exceeds byte limit",
                ));
            }
            crate::io::write_new_synced(
                &staging.path.join(MANIFEST_FILE),
                &manifest_bytes,
                &self.device_io,
                context,
            )?;
            staging.install(&final_path)?;
            Ok(ArtifactWorkspacePublishedArtifacts {
                manifest,
                output,
                workspace: workspace_usage,
            })
        })()
    }
}

#[cfg(test)]
#[path = "external_workspace_tests.rs"]
mod tests;

#[cfg(test)]
mod sync_tests;

pub(crate) fn validate_publication_plan(
    store: &LocalArtifactStore,
    plan: ArtifactWorkspacePlan,
) -> Result<ArtifactWorkspacePlan> {
    let plan = plan.validate()?;
    let entry_limit = u64::from(plan.maximum_scratch_entries)
        .checked_add(u64::from(plan.final_file_count))
        .and_then(|entries| entries.checked_add(1))
        .ok_or_else(|| error("ARTIFACT_LIMIT", "workspace entry count overflow"))?;
    if plan.final_file_count as usize > MAX_ARTIFACT_FILES
        || entry_limit > MAX_ARTIFACT_FILES as u64
        || plan.maximum_final_bytes > store.max_generation_bytes
        || plan.maximum_workspace_bytes > store.max_generation_bytes
    {
        return Err(error(
            "ARTIFACT_LIMIT",
            "workspace publication plan exceeds local store limits",
        ));
    }
    Ok(plan)
}
