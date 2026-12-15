use std::fs::{self, File, OpenOptions};
use std::path::PathBuf;
use std::sync::Arc;

use cognivium_common::stream_io::BorrowedBufWriter;
use cognivium_common::{Deadline, MemoryReservation, Result, SharedMemoryBudget};
use cognivium_envelope_immutable::ImmutableBinding;
use cognivium_page_codec::PageCodecRuntime;
use cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES;
use cognivium_resource_governor::stream_io::{metadata_operation, metadata_result_operation};
use cognivium_resource_governor::{DeviceCapacityPermit, DeviceIoGovernor, IoContext};

use crate::block_format::{BlockedRunReader, BlockedStreamingRunWriter};
use crate::buffer::{BufferedRecord, SourceProgress, sort_and_compact};
use crate::codec_runtime::RunCodecCapability;
use crate::faults::FaultPoint;
use crate::merge::merge_all;
use crate::namespace::{ScratchPermit, sync_directory};
use crate::protection::{
    EncryptedWorkspace, RunIo, RunReader, RunWriter, ScratchEncryption, encrypted_scratch_bytes,
};
use crate::telemetry::ExternalSortIoTelemetry;
use crate::{
    ExternalSortAdmissionPlan, ExternalSortRuntimeAdmission, ScratchRoot, ScratchRunDurability,
    SortPlan, SortRecord, corrupt, invalid, io_error, limit,
};

pub type SortedRecordVisitor<'a> = dyn FnMut(&[SortRecord]) -> Result<bool> + 'a;
type WorkspaceRunWriter<'a> = BlockedStreamingRunWriter<BorrowedBufWriter<'a, RunWriter>>;
type WorkspaceRunReader = BlockedRunReader<RunReader>;

#[cfg(test)]
#[path = "workspace/drop_sync_tests.rs"]
mod drop_sync_tests;
#[cfg(test)]
#[path = "workspace/protection_tests.rs"]
mod protection_tests;

pub trait SortedRecordMapper {
    fn map(&mut self, source: &SortRecord, sink: &mut TransformSink<'_>) -> Result<()>;

    fn finish(&mut self, _sink: &mut TransformSink<'_>) -> Result<()> {
        Ok(())
    }
}

impl<F> SortedRecordMapper for F
where
    F: FnMut(&SortRecord, &mut TransformSink<'_>) -> Result<()>,
{
    fn map(&mut self, source: &SortRecord, sink: &mut TransformSink<'_>) -> Result<()> {
        self(source, sink)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RunMeta {
    path: PathBuf,
    bytes: u64,
    ordinal: u64,
    binding: Option<ImmutableBinding>,
    pub(crate) first_source_ordinal: u64,
    pub(crate) last_source_ordinal: u64,
}

#[derive(Debug)]
pub(crate) struct OwnedWorkspace {
    pub(crate) deadline: Option<Deadline>,
    scratch: ScratchRoot,
    root: PathBuf,
    directory: PathBuf,
    id: uuid::Uuid,
    plan: SortPlan,
    maximum_live_files: u32,
    maximum_live_bytes: u64,
    governor: DeviceIoGovernor,
    context: IoContext,
    next_run: u64,
    live_files: u32,
    live_bytes: u64,
    capacity: Vec<DeviceCapacityPermit>,
    telemetry: ExternalSortIoTelemetry,
    codecs: RunCodecCapability,
    cleanup_memory: SharedMemoryBudget,
    encrypted: Option<EncryptedWorkspace>,
    _exclusive: ScratchPermit,
}

impl OwnedWorkspace {
    fn create(
        scratch: &ScratchRoot,
        plan: SortPlan,
        emergency_reserve_bytes: u64,
        telemetry: ExternalSortIoTelemetry,
        codecs: RunCodecCapability,
        cleanup_memory: SharedMemoryBudget,
        encrypted: Option<EncryptedWorkspace>,
    ) -> Result<Self> {
        let context = IoContext::maintenance();
        let exclusive = scratch.acquire()?;
        if !exclusive.belongs_to(scratch) {
            return Err(invalid("external sort scratch permit has the wrong owner"));
        }
        if plan
            .maximum_live_files
            .checked_add(1)
            .is_none_or(|entries| entries > scratch.limits().maximum_entries_per_workspace)
        {
            return Err(limit(
                "external sort plan exceeds the scratch workspace entry limit",
            ));
        }
        let root = scratch.root();
        let governor = scratch.governor().clone();
        let filesystem = telemetry.metadata(|| {
            metadata_result_operation(&governor, context, || {
                cognivium_resource_governor::filesystem_capacity(root)
            })
        })?;
        let maximum_live_bytes = if encrypted.is_some() {
            encrypted_scratch_bytes(plan)?
        } else {
            plan.maximum_scratch_bytes
        };
        let requested = capacity_upper(plan, maximum_live_bytes, filesystem.allocation_unit_bytes)?;
        let capacity = governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            emergency_reserve_bytes,
        )?;
        let id = uuid::Uuid::now_v7();
        let directory = scratch.create_workspace_directory(id, &telemetry)?;
        if let Err(error) = scratch.sync_root(context, &telemetry) {
            let _ = telemetry
                .metadata(|| metadata_operation(&governor, context, || fs::remove_dir(&directory)));
            let _ = telemetry.directory_sync(|| sync_directory(root, &governor, context));
            return Err(error);
        }
        if let Err(error) = scratch.publish_owner(&directory, id, plan, &telemetry) {
            let _ =
                scratch.cleanup_owned_workspace(&directory, &cleanup_memory, context, &telemetry);
            return Err(error);
        }
        Ok(Self {
            scratch: scratch.clone(),
            deadline: None,
            root: root.to_owned(),
            directory,
            id,
            plan,
            maximum_live_files: plan.maximum_live_files,
            maximum_live_bytes,
            governor,
            context,
            next_run: 0,
            live_files: 0,
            live_bytes: 0,
            capacity: vec![capacity],
            telemetry,
            codecs,
            cleanup_memory,
            encrypted,
            _exclusive: exclusive,
        })
    }

    pub(crate) fn write_stream(
        &mut self,
        first_source_ordinal: u64,
        last_source_ordinal: u64,
        produce: impl FnOnce(&mut WorkspaceRunWriter<'_>) -> Result<()>,
    ) -> Result<RunMeta> {
        self.check_deadline()?;
        if first_source_ordinal == 0 || first_source_ordinal > last_source_ordinal {
            return Err(invalid("external run source ordinal range is invalid"));
        }
        let next_live = self
            .live_files
            .checked_add(1)
            .ok_or_else(|| limit("external sort live file count overflows"))?;
        if next_live > self.maximum_live_files {
            return Err(limit("external sort exceeded its live file plan"));
        }
        self.next_run = self
            .next_run
            .checked_add(1)
            .ok_or_else(|| limit("external sort run identity exhausted"))?;
        let path = self
            .directory
            .join(format!("run-{:020}.cgs", self.next_run));
        let result = (|| {
            let io = self.run_io(self.deadline);
            let file = self.telemetry.metadata(|| {
                io.metadata(|| {
                    OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create_new(true)
                        .open(&path)
                })
            })?;
            self.telemetry.run_created()?;
            self.workspace_hit(FaultPoint::RunCreated)?;
            let mut buffer = Vec::new();
            buffer
                .try_reserve_exact(self.plan.policy.io_buffer_bytes)
                .map_err(|_| limit("external sort I/O buffer allocation failed"))?;
            buffer.resize(self.plan.policy.io_buffer_bytes, 0);
            let file = io.writer(file);
            let run_writer = match &self.encrypted {
                Some(encrypted) => encrypted.writer(file, self.id, self.next_run, self.plan)?,
                None => RunWriter::Plain(file),
            };
            let borrowed = BorrowedBufWriter::new(run_writer, &mut buffer).map_err(io_error)?;
            let mut writer = BlockedStreamingRunWriter::new_with_codecs(
                borrowed,
                self.plan,
                self.codecs.clone(),
            )?;
            produce(&mut writer)?;
            self.check_deadline()?;
            let (borrowed, _, _) = writer.finish()?;
            let run_writer = borrowed.finish().map_err(io_error)?;
            let (file, binding) = run_writer.finish()?;
            self.workspace_hit(FaultPoint::RunWritten)?;
            match self.plan.policy.scratch_run_durability {
                ScratchRunDurability::Durable => {
                    self.telemetry
                        .file_sync(|| io.metadata(|| file.sync_all()))?;
                    self.workspace_hit(FaultPoint::RunFileSynced)?;
                }
                ScratchRunDurability::Recomputable => {
                    self.telemetry.recomputable_run_sync_skipped()?;
                }
            }
            let bytes = self
                .telemetry
                .metadata(|| io.metadata(|| file.metadata().map(|metadata| metadata.len())))?;
            let next_bytes = self
                .live_bytes
                .checked_add(bytes)
                .ok_or_else(|| limit("external sort live bytes overflow"))?;
            if next_bytes > self.maximum_live_bytes {
                return Err(limit("external sort exceeded its scratch byte plan"));
            }
            let run = RunMeta {
                path: path.clone(),
                bytes,
                ordinal: self.next_run,
                binding,
                first_source_ordinal,
                last_source_ordinal,
            };
            self.verify_run(&run)?;
            self.telemetry.run_verified()?;
            self.workspace_hit(FaultPoint::RunVerified)?;
            self.live_files = next_live;
            self.live_bytes = next_bytes;
            self.telemetry.observe_live(next_live, next_bytes)?;
            Ok(run)
        })();
        if result.is_err() {
            let _ = self.telemetry.metadata(|| {
                metadata_operation(&self.governor, self.context, || fs::remove_file(&path))
            });
        }
        result
    }

    pub(crate) fn open_run(&self, run: &RunMeta) -> Result<WorkspaceRunReader> {
        self.open_run_for(run, self.plan, self.codecs.clone(), self.deadline)
    }

    fn open_run_for(
        &self,
        run: &RunMeta,
        plan: SortPlan,
        codecs: RunCodecCapability,
        deadline: Option<Deadline>,
    ) -> Result<WorkspaceRunReader> {
        let io = self.run_io(deadline);
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let file = self
            .telemetry
            .metadata(|| io.metadata(|| File::open(&run.path)))?;
        let reader = match (&self.encrypted, run.binding) {
            (Some(encrypted), Some(binding)) => {
                encrypted.reader(file, io, self.id, run.ordinal, plan, binding)?
            }
            (None, None) => RunReader::Plain(io.reader(file)),
            _ => {
                return Err(corrupt(
                    "external sort run protection differs from its workspace",
                ));
            }
        };
        BlockedRunReader::open_with_codecs(reader, plan, deadline, codecs)
    }

    fn verify_run(&self, run: &RunMeta) -> Result<()> {
        let mut reader = self.open_run(run)?;
        while reader.next_record()?.is_some() {
            self.check_deadline()?;
        }
        let bytes = reader
            .into_inner()
            .physical_len(&self.run_io(self.deadline))?;
        if bytes != run.bytes {
            return Err(corrupt("external run changed during verified open"));
        }
        Ok(())
    }
    pub(crate) fn check_deadline(&self) -> Result<()> {
        if let Some(deadline) = self.deadline {
            deadline.check()?;
        }
        Ok(())
    }
    fn task_deadline(&self, deadline: Deadline) -> Deadline {
        self.deadline
            .map_or(deadline, |original| original.min(deadline))
    }

    pub(crate) fn remove_run(&mut self, run: &RunMeta) -> Result<()> {
        self.workspace_hit(FaultPoint::BeforeRunRemove)?;
        self.telemetry.metadata(|| {
            metadata_operation(&self.governor, self.context, || fs::remove_file(&run.path))
        })?;
        self.telemetry.run_removed()?;
        self.workspace_hit(FaultPoint::RunRemoved)?;
        self.live_files = self
            .live_files
            .checked_sub(1)
            .ok_or_else(|| corrupt("external sort live file accounting underflow"))?;
        self.live_bytes = self
            .live_bytes
            .checked_sub(run.bytes)
            .ok_or_else(|| corrupt("external sort live byte accounting underflow"))?;
        Ok(())
    }

    fn workspace_hit(&self, point: FaultPoint) -> Result<()> {
        self.scratch.hit(point)
    }

    fn run_io(&self, deadline: Option<Deadline>) -> RunIo {
        RunIo {
            governor: self.governor.clone(),
            context: self.context,
            deadline: if self.encrypted.is_some() {
                deadline
            } else {
                None
            },
            telemetry: self.telemetry.clone(),
        }
    }

    fn extend_for_pipeline(
        &mut self,
        next: SortPlan,
        next_codecs: RunCodecCapability,
        scratch: &ScratchRoot,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
    ) -> Result<Option<EncryptedWorkspace>> {
        if self.root != scratch.root() {
            return Err(invalid("pipeline scratch root has the wrong owner"));
        }
        let next = next.validate()?;
        if !next_codecs.belongs_to(next) {
            return Err(invalid("pipeline codec capability has the wrong plan"));
        }
        let maximum_live_files = self
            .maximum_live_files
            .checked_add(next.maximum_live_files)
            .ok_or_else(|| limit("pipeline live file plan overflows"))?;
        if maximum_live_files
            .checked_add(1)
            .is_none_or(|entries| entries > scratch.limits().maximum_entries_per_workspace)
        {
            return Err(limit(
                "pipeline plan exceeds the scratch workspace entry limit",
            ));
        }
        let next_scratch_bytes = if self.encrypted.is_some() {
            encrypted_scratch_bytes(next)?
        } else {
            next.maximum_scratch_bytes
        };
        let maximum_live_bytes = self
            .maximum_live_bytes
            .checked_add(next_scratch_bytes)
            .ok_or_else(|| limit("pipeline scratch byte plan overflows"))?;
        let next_encryption = self
            .encrypted
            .as_ref()
            .map(|encrypted| encrypted.admit_next(next, memory))
            .transpose()?;
        let filesystem = self.telemetry.metadata(|| {
            metadata_result_operation(&self.governor, self.context, || {
                cognivium_resource_governor::filesystem_capacity(&self.root)
            })
        })?;
        let requested = capacity_upper(next, next_scratch_bytes, filesystem.allocation_unit_bytes)?;
        let capacity = self.governor.reserve_capacity(
            filesystem.available_bytes,
            requested,
            emergency_reserve_bytes,
        )?;
        self.capacity
            .try_reserve_exact(1)
            .map_err(|_| limit("pipeline capacity permit allocation failed"))?;
        self.capacity.push(capacity);
        self.maximum_live_files = maximum_live_files;
        self.maximum_live_bytes = maximum_live_bytes;
        self.plan = next;
        self.codecs = next_codecs;
        Ok(next_encryption)
    }
}

impl Drop for OwnedWorkspace {
    fn drop(&mut self) {
        let cleanup = self.telemetry.metadata(|| {
            self.scratch.cleanup_owned_workspace(
                &self.directory,
                &self.cleanup_memory,
                self.context,
                &self.telemetry,
            )
        });
        // Successful common cleanup already completed ParentSynced. Keep the
        // original best-effort repair only for interrupted/failed cleanup.
        if cleanup.is_err() {
            let _ = self
                .telemetry
                .directory_sync(|| sync_directory(&self.root, &self.governor, self.context));
        }
    }
}

#[derive(Debug)]
pub struct ExternalSorter {
    plan: SortPlan,
    workspace: OwnedWorkspace,
    buffer: Vec<BufferedRecord>,
    buffer_bytes: usize,
    runs: Vec<RunMeta>,
    progress: SourceProgress,
    _memory: MemoryReservation,
}

impl ExternalSorter {
    pub fn create(
        scratch: &ScratchRoot,
        plan: SortPlan,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
    ) -> Result<Self> {
        let plan = plan.validate()?;
        if plan.policy.run_compression != crate::RunCompression::Raw {
            return Err(invalid(
                "adaptive external sort requires an explicit codec runtime",
            ));
        }
        let admission = ExternalSortAdmissionPlan::build(plan, None)?;
        Self::create_admitted(
            scratch,
            admission,
            None,
            memory,
            emergency_reserve_bytes,
            None,
            None,
        )
    }

    pub fn create_with_runtime(
        scratch: &ScratchRoot,
        admission: ExternalSortAdmissionPlan,
        runtime: &PageCodecRuntime,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
    ) -> Result<Self> {
        Self::create_admitted(
            scratch,
            admission,
            Some(runtime),
            memory,
            emergency_reserve_bytes,
            None,
            None,
        )
    }

    /// Creates a sorter whose entire owned workspace uses authenticated runs,
    /// including all later transformations and output cursors.
    pub fn create_encrypted_with_runtime(
        scratch: &ScratchRoot,
        admission: ExternalSortRuntimeAdmission<'_>,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
        encryption: ScratchEncryption,
        deadline: Deadline,
    ) -> Result<Self> {
        Self::create_admitted(
            scratch,
            admission.admission(),
            Some(admission.runtime()),
            memory,
            emergency_reserve_bytes,
            Some(encryption),
            Some(deadline),
        )
    }

    fn create_admitted(
        scratch: &ScratchRoot,
        admission: ExternalSortAdmissionPlan,
        runtime: Option<&PageCodecRuntime>,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
        encryption: Option<ScratchEncryption>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let admission = admission.validate(runtime)?;
        let plan = admission.sort;
        let memory_bytes = usize::try_from(admission.main_memory_bytes)
            .map_err(|_| limit("external sort memory plan exceeds address space"))?;
        let mut reservation = memory.reserve(memory_bytes)?;
        let cleanup_memory = reservation
            .split_off(FLAT_CLEANUP_MEMORY_BYTES)?
            .into_prepaid_budget();
        let telemetry = ExternalSortIoTelemetry::new();
        let codecs = RunCodecCapability::new_metered(admission, runtime, telemetry.clone())?;
        let encrypted = encryption
            .map(|encryption| EncryptedWorkspace::admit(encryption, plan, memory))
            .transpose()?;
        let mut workspace = OwnedWorkspace::create(
            scratch,
            plan,
            emergency_reserve_bytes,
            telemetry,
            codecs,
            cleanup_memory,
            encrypted,
        )?;
        workspace.deadline = deadline;
        workspace.check_deadline()?;
        Ok(Self {
            plan,
            workspace,
            buffer: Vec::new(),
            buffer_bytes: 0,
            runs: Vec::new(),
            progress: SourceProgress::default(),
            _memory: reservation,
        })
    }

    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self.workspace.telemetry.clone()
    }

    /// Attaches (or tightens) one original task deadline, including spill and
    /// merge. It does not replenish any resource admission or work window.
    pub fn with_deadline(mut self, deadline: Deadline) -> Result<Self> {
        deadline.check()?;
        self.workspace.deadline = Some(
            self.workspace
                .deadline
                .map_or(deadline, |old| old.min(deadline)),
        );
        Ok(self)
    }

    pub fn push(&mut self, record: SortRecord) -> Result<()> {
        self.workspace.check_deadline()?;
        let owned = record.owned_memory_bytes()?;
        let progress = self.progress.admit(&record, self.plan)?;
        let next_buffer_bytes = self
            .buffer_bytes
            .checked_add(owned)
            .ok_or_else(|| limit("external sort buffer bytes overflow"))?;
        if !self.buffer.is_empty()
            && (next_buffer_bytes > self.plan.policy.run_memory_bytes
                || self.buffer.len() >= self.plan.policy.maximum_records_per_run as usize)
        {
            self.spill()?;
        }
        self.buffer
            .try_reserve_exact(1)
            .map_err(|_| limit("external sort record slot allocation failed"))?;
        self.buffer_bytes = self
            .buffer_bytes
            .checked_add(owned)
            .ok_or_else(|| limit("external sort buffer bytes overflow"))?;
        self.progress = progress;
        self.buffer.push(BufferedRecord {
            ordinal: progress.records,
            record,
        });
        Ok(())
    }

    pub fn finish(mut self) -> Result<SortedOutput> {
        self.workspace.check_deadline()?;
        self.progress.finish(self.plan)?;
        self.spill()?;
        if self.runs.len() > self.plan.initial_runs as usize {
            return Err(limit(
                "external sort produced more initial runs than planned",
            ));
        }
        let runs = std::mem::take(&mut self.runs);
        let final_run = merge_all(&mut self.workspace, self.plan, runs)?;
        Ok(SortedOutput {
            plan: self.plan,
            workspace: self.workspace,
            final_run,
            _memory: self._memory,
        })
    }

    fn spill(&mut self) -> Result<()> {
        self.workspace.check_deadline()?;
        if self.buffer.is_empty() {
            return Ok(());
        }
        let first_source_ordinal = self.buffer[0].ordinal;
        let last_source_ordinal = self.buffer.last().expect("nonempty spill").ordinal;
        sort_and_compact(&mut self.buffer, self.plan.policy.duplicate_policy)?;
        let records = &self.buffer;
        let deadline = self.workspace.deadline;
        let run =
            self.workspace
                .write_stream(first_source_ordinal, last_source_ordinal, |writer| {
                    for record in records {
                        if let Some(deadline) = deadline {
                            deadline.check()?;
                        }
                        writer.push(&record.record)?;
                    }
                    Ok(())
                })?;
        self.runs
            .try_reserve_exact(1)
            .map_err(|_| limit("external sort run metadata allocation failed"))?;
        self.runs.push(run);
        self.buffer.clear();
        self.buffer_bytes = 0;
        Ok(())
    }
}

#[derive(Debug)]
pub struct SortedOutput {
    plan: SortPlan,
    workspace: OwnedWorkspace,
    final_run: Option<RunMeta>,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub struct SortedOutputIterator {
    _workspace: OwnedWorkspace,
    reader: Option<WorkspaceRunReader>,
    deadline: Deadline,
    _memory: MemoryReservation,
    finished: bool,
}

/// Cloneable read-only ownership of one completed external-sort output.
///
/// Every cursor opens an independent verified reader. The underlying scratch
/// workspace and its resource reservations remain alive until the last lease
/// or cursor is dropped.
#[derive(Debug, Clone)]
pub struct SharedSortedOutput(Arc<SharedSortedState>);

#[derive(Debug)]
struct SharedSortedState {
    workspace: OwnedWorkspace,
    final_run: Option<RunMeta>,
    _memory: MemoryReservation,
}

#[derive(Debug)]
pub struct SharedSortedOutputIterator {
    _lease: SharedSortedOutput,
    reader: Option<WorkspaceRunReader>,
    deadline: Deadline,
    finished: bool,
}

#[derive(Debug)]
pub struct TransformSink<'a> {
    sorter: &'a mut ExternalSorter,
}

impl TransformSink<'_> {
    pub fn push(&mut self, record: SortRecord) -> Result<()> {
        self.sorter.push(record)
    }
}

impl SortedOutput {
    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self.workspace.telemetry.clone()
    }

    pub fn visit(&self, deadline: Deadline, visitor: &mut SortedRecordVisitor<'_>) -> Result<()> {
        let deadline = self.workspace.task_deadline(deadline);
        deadline.check()?;
        let Some(run) = &self.final_run else {
            return Ok(());
        };
        let mut reader = self.workspace.open_run_for(
            run,
            self.plan,
            self.workspace.codecs.clone(),
            Some(deadline),
        )?;
        let batch_rows = self.plan.policy.output_batch_rows as usize;
        let mut batch = Vec::new();
        batch
            .try_reserve_exact(batch_rows)
            .map_err(|_| limit("external sort output batch allocation failed"))?;
        loop {
            deadline.check()?;
            let Some(record) = reader.next_record()? else {
                break;
            };
            batch.push(record);
            if batch.len() == batch_rows {
                if !visitor(&batch)? {
                    return Ok(());
                }
                batch.clear();
            }
        }
        if !batch.is_empty() {
            let _ = visitor(&batch)?;
        }
        Ok(())
    }

    pub fn into_iter(self, deadline: Deadline) -> Result<SortedOutputIterator> {
        let deadline = self.workspace.task_deadline(deadline);
        deadline.check()?;
        let SortedOutput {
            plan,
            workspace,
            final_run,
            _memory,
        } = self;
        let reader = final_run
            .as_ref()
            .map(|run| workspace.open_run_for(run, plan, workspace.codecs.clone(), Some(deadline)))
            .transpose()?;
        Ok(SortedOutputIterator {
            _workspace: workspace,
            reader,
            deadline,
            _memory,
            finished: false,
        })
    }

    pub fn into_shared(self) -> SharedSortedOutput {
        SharedSortedOutput(Arc::new(SharedSortedState {
            workspace: self.workspace,
            final_run: self.final_run,
            _memory: self._memory,
        }))
    }

    /// Maps an already sorted stream into a second independently sorted stream
    /// without releasing the crash-owned workspace between stages.
    pub fn transform(
        self,
        scratch: &ScratchRoot,
        next_plan: SortPlan,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
        deadline: Deadline,
        mapper: &mut dyn SortedRecordMapper,
    ) -> Result<SortedOutput> {
        let next_plan = next_plan.validate()?;
        if next_plan.policy.run_compression != crate::RunCompression::Raw {
            return Err(invalid(
                "adaptive pipeline target requires an explicit codec runtime",
            ));
        }
        let admission = ExternalSortAdmissionPlan::build(next_plan, None)?;
        self.transform_admitted(
            scratch,
            admission,
            None,
            memory,
            emergency_reserve_bytes,
            deadline,
            mapper,
        )
    }

    pub fn transform_with_runtime(
        self,
        scratch: &ScratchRoot,
        next: ExternalSortRuntimeAdmission<'_>,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
        deadline: Deadline,
        mapper: &mut dyn SortedRecordMapper,
    ) -> Result<SortedOutput> {
        self.transform_admitted(
            scratch,
            next.admission(),
            Some(next.runtime()),
            memory,
            emergency_reserve_bytes,
            deadline,
            mapper,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn transform_admitted(
        self,
        scratch: &ScratchRoot,
        next_admission: ExternalSortAdmissionPlan,
        runtime: Option<&PageCodecRuntime>,
        memory: &SharedMemoryBudget,
        emergency_reserve_bytes: u64,
        deadline: Deadline,
        mapper: &mut dyn SortedRecordMapper,
    ) -> Result<SortedOutput> {
        let deadline = self.workspace.task_deadline(deadline);
        deadline.check()?;
        let SortedOutput {
            plan: source_plan,
            mut workspace,
            final_run: source_run,
            _memory: source_memory,
        } = self;
        let next_admission = next_admission.validate(runtime)?;
        let next_plan = next_admission.sort;
        let next_memory_bytes = usize::try_from(next_admission.main_memory_bytes)
            .map_err(|_| limit("pipeline memory plan exceeds address space"))?;
        let mut next_memory = memory.reserve(next_memory_bytes)?;
        let cleanup_memory = next_memory
            .split_off(FLAT_CLEANUP_MEMORY_BYTES)?
            .into_prepaid_budget();
        let source_codecs = workspace.codecs.clone();
        let next_codecs =
            RunCodecCapability::new_metered(next_admission, runtime, workspace.telemetry.clone())?;
        workspace.deadline = Some(deadline);
        let next_encryption = workspace.extend_for_pipeline(
            next_plan,
            next_codecs,
            scratch,
            memory,
            emergency_reserve_bytes,
        )?;
        let mut source_reader = source_run
            .as_ref()
            .map(|run| workspace.open_run_for(run, source_plan, source_codecs, Some(deadline)))
            .transpose()?;
        workspace.encrypted = next_encryption;
        workspace.cleanup_memory = cleanup_memory;
        let mut sorter = ExternalSorter {
            plan: next_plan,
            workspace,
            buffer: Vec::new(),
            buffer_bytes: 0,
            runs: Vec::new(),
            progress: SourceProgress::default(),
            _memory: next_memory,
        };
        if let Some(reader) = source_reader.as_mut() {
            loop {
                deadline.check()?;
                let Some(record) = reader.next_record()? else {
                    break;
                };
                mapper.map(
                    &record,
                    &mut TransformSink {
                        sorter: &mut sorter,
                    },
                )?;
            }
        }
        mapper.finish(&mut TransformSink {
            sorter: &mut sorter,
        })?;
        drop(source_reader);
        let mut output = sorter.finish()?;
        if let Some(source_run) = source_run {
            output.workspace.remove_run(&source_run)?;
        }
        drop(source_memory);
        Ok(output)
    }
}

impl SharedSortedOutput {
    pub fn plan(&self) -> SortPlan {
        self.0.workspace.plan
    }

    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self.0.workspace.telemetry.clone()
    }

    pub fn open(&self, deadline: Deadline) -> Result<SharedSortedOutputIterator> {
        let deadline = self.0.workspace.task_deadline(deadline);
        deadline.check()?;
        let reader = self
            .0
            .final_run
            .as_ref()
            .map(|run| {
                let workspace = &self.0.workspace;
                workspace.open_run_for(
                    run,
                    workspace.plan,
                    workspace.codecs.clone(),
                    Some(deadline),
                )
            })
            .transpose()?;
        Ok(SharedSortedOutputIterator {
            _lease: self.clone(),
            reader,
            deadline,
            finished: false,
        })
    }
}

impl Iterator for SortedOutputIterator {
    type Item = Result<SortRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        if let Err(error) = self.deadline.check() {
            self.finished = true;
            return Some(Err(error));
        }
        let Some(reader) = self.reader.as_mut() else {
            self.finished = true;
            return None;
        };
        match reader.next_record() {
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => {
                self.finished = true;
                None
            }
            Err(error) => {
                self.finished = true;
                Some(Err(error))
            }
        }
    }
}

impl Iterator for SharedSortedOutputIterator {
    type Item = Result<SortRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        if let Err(error) = self.deadline.check() {
            self.finished = true;
            return Some(Err(error));
        }
        let Some(reader) = self.reader.as_mut() else {
            self.finished = true;
            return None;
        };
        match reader.next_record() {
            Ok(Some(record)) => Some(Ok(record)),
            Ok(None) => {
                self.finished = true;
                None
            }
            Err(error) => {
                self.finished = true;
                Some(Err(error))
            }
        }
    }
}

impl SharedSortedOutputIterator {
    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self._lease.0.workspace.telemetry.clone()
    }
}

impl SortedOutputIterator {
    pub fn io_telemetry(&self) -> ExternalSortIoTelemetry {
        self._workspace.telemetry.clone()
    }
}

fn capacity_upper(plan: SortPlan, scratch_bytes: u64, unit: u64) -> Result<u64> {
    if unit == 0 {
        return Err(limit("external sort allocation unit is zero"));
    }
    let rounded = scratch_bytes
        .checked_add(unit - 1)
        .map(|bytes| bytes / unit * unit)
        .ok_or_else(|| limit("external sort capacity rounding overflows"))?;
    rounded
        .checked_add(
            u64::from(plan.maximum_live_files)
                .checked_mul(unit - 1)
                .ok_or_else(|| limit("external sort file slack overflows"))?,
        )
        .and_then(|bytes| {
            u64::from(plan.namespace_objects)
                .checked_mul(unit)
                .and_then(|namespace| bytes.checked_add(namespace))
        })
        .ok_or_else(|| limit("external sort capacity plan overflows"))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use cognivium_resource_governor::IoGovernorConfig;

    use super::*;
    use crate::{DuplicatePolicy, ScratchLimits, SortPolicy, SourceShape};

    fn persistent_root() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix(".cognivium-external-sort-test-")
            .tempdir_in(std::env::current_dir().unwrap())
            .unwrap()
    }

    #[test]
    fn task_deadline_cannot_be_extended_and_write_completion_keeps_its_original_window() {
        for during_write in [false, true] {
            let root = persistent_root();
            let input = vec![record("a", "payload")];
            let plan = SortPlan::build(shape(&input), SortPolicy::default()).unwrap();
            let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let scratch =
                ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
            let sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
            let original = Deadline::after(Duration::from_millis(200));
            let mut sorter = sorter
                .with_deadline(original)
                .unwrap()
                .with_deadline(Deadline::after(Duration::from_secs(30)))
                .unwrap();
            let actual = sorter.workspace.deadline.unwrap();
            assert!(actual.expires_within(original, Duration::ZERO));
            if during_write {
                let error = sorter
                    .workspace
                    .write_stream(1, 1, |writer| {
                        writer.push(&input[0])?;
                        std::thread::sleep(Duration::from_millis(250));
                        Ok(())
                    })
                    .unwrap_err();
                assert_eq!(error.code, "DEADLINE_EXCEEDED");
                drop(sorter);
            } else {
                sorter.push(input[0].clone()).unwrap();
                std::thread::sleep(Duration::from_millis(250));
                assert_eq!(sorter.finish().unwrap_err().code, "DEADLINE_EXCEEDED");
            }
            assert_eq!(memory.usage().used, 0);
            assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        }
    }

    #[test]
    fn downstream_output_readers_cannot_renew_the_sort_task_deadline() {
        for mode in 0..3 {
            let root = persistent_root();
            let input = vec![record("a", "payload")];
            let plan = SortPlan::build(shape(&input), SortPolicy::default()).unwrap();
            let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let scratch =
                ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
            let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
            sorter.push(input[0].clone()).unwrap();
            let mut output = sorter.finish().unwrap();
            // Setup cost is outside this assertion. Start the original task
            // deadline only after the output exists so machine load cannot
            // consume the window before a downstream reader is exercised.
            let original = Deadline::after(Duration::from_secs(2));
            output.workspace.deadline = Some(original);
            let later = Deadline::after(Duration::from_secs(30));
            if mode == 2 {
                let shared = output.into_shared();
                let mut cursor = shared.open(later).unwrap();
                std::thread::sleep(original.remaining() + Duration::from_millis(20));
                assert!(matches!(cursor.next(),Some(Err(e)) if e.code=="DEADLINE_EXCEEDED"));
                drop(cursor);
                drop(shared);
            } else {
                std::thread::sleep(original.remaining() + Duration::from_millis(20));
                if mode == 0 {
                    let mut visited = false;
                    let result = output.visit(later, &mut |_| {
                        visited = true;
                        Ok(true)
                    });
                    assert!(matches!(result,Err(e) if e.code=="DEADLINE_EXCEEDED"));
                    assert!(!visited);
                    drop(output);
                } else {
                    assert!(
                        matches!(output.into_iter(later),Err(e) if e.code=="DEADLINE_EXCEEDED")
                    );
                }
            }
            assert_eq!(memory.usage().used, 0);
        }
    }

    fn exact(bytes: impl AsRef<[u8]>) -> Vec<u8> {
        bytes.as_ref().to_vec().into_boxed_slice().into_vec()
    }

    fn record(key: &str, value: &str) -> SortRecord {
        SortRecord {
            key: exact(key),
            value: exact(value),
        }
    }

    fn shape(records: &[SortRecord]) -> SourceShape {
        SourceShape {
            records: records.len() as u64,
            key_bytes: records.iter().map(|record| record.key.len() as u64).sum(),
            value_bytes: records.iter().map(|record| record.value.len() as u64).sum(),
            maximum_key_bytes: records
                .iter()
                .map(|record| record.key.len() as u32)
                .max()
                .unwrap_or(0),
            maximum_value_bytes: records
                .iter()
                .map(|record| record.value.len() as u32)
                .max()
                .unwrap_or(0),
        }
    }

    fn sort(
        root: &Path,
        records: Vec<SortRecord>,
        policy: DuplicatePolicy,
    ) -> Result<(Vec<SortRecord>, cognivium_common::MemoryUsage)> {
        let plan = SortPlan::build(
            shape(&records),
            SortPolicy {
                maximum_records_per_run: 2,
                fan_in: 2,
                duplicate_policy: policy,
                ..SortPolicy::default()
            },
        )?;
        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default())?;
        let scratch = ScratchRoot::open(root, governor, ScratchLimits::default())?;
        let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0)?;
        for record in records {
            sorter.push(record)?;
        }
        let output = sorter.finish()?;
        assert_eq!(
            memory.usage().used,
            plan.maximum_operation_memory_bytes as usize
        );
        let mut actual = Vec::new();
        output.visit(Deadline::after(Duration::from_secs(5)), &mut |batch| {
            actual.extend_from_slice(batch);
            Ok(true)
        })?;
        drop(output);
        Ok((actual, memory.usage()))
    }

    #[test]
    fn multi_pass_merge_is_sorted_deterministic_and_cleans_workspace() {
        let root = persistent_root();
        let input = vec![
            record("g", "7"),
            record("a", "1"),
            record("f", "6"),
            record("b", "2"),
            record("e", "5"),
            record("c", "3"),
            record("d", "4"),
        ];
        let (actual, usage) = sort(root.path(), input, DuplicatePolicy::Reject).unwrap();
        assert_eq!(
            actual
                .iter()
                .map(|record| record.key.as_slice())
                .collect::<Vec<_>>(),
            [b"a", b"b", b"c", b"d", b"e", b"f", b"g"]
        );
        assert_eq!(usage.used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn shared_output_reopens_independent_readers_and_last_cursor_owns_cleanup() {
        let root = persistent_root();
        let records = vec![record("c", "3"), record("a", "1"), record("b", "2")];
        let plan = SortPlan::build(
            shape(&records),
            SortPolicy {
                maximum_records_per_run: 1,
                fan_in: 2,
                duplicate_policy: DuplicatePolicy::Reject,
                ..SortPolicy::default()
            },
        )
        .unwrap();
        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
        let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
        for record in records {
            sorter.push(record).unwrap();
        }
        let shared = sorter.finish().unwrap().into_shared();
        assert_eq!(shared.plan(), plan);
        let mut first = shared
            .open(Deadline::after(Duration::from_secs(5)))
            .unwrap();
        let mut second = shared
            .open(Deadline::after(Duration::from_secs(5)))
            .unwrap();
        drop(shared);
        assert_eq!(
            memory.usage().used,
            plan.maximum_operation_memory_bytes as usize
        );
        assert!(fs::read_dir(root.path()).unwrap().next().is_some());
        let first_keys: Vec<_> = first.by_ref().map(|record| record.unwrap().key).collect();
        let second_keys: Vec<_> = second.by_ref().map(|record| record.unwrap().key).collect();
        assert_eq!(first_keys, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
        assert_eq!(second_keys, first_keys);
        drop(first);
        assert!(fs::read_dir(root.path()).unwrap().next().is_some());
        drop(second);
        assert_eq!(memory.usage().used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn duplicate_policies_cross_run_boundaries_and_conflicts_fail_closed() {
        for (policy, expected) in [
            (DuplicatePolicy::KeepFirst, "first"),
            (DuplicatePolicy::KeepLast, "last"),
        ] {
            let root = persistent_root();
            let input = vec![
                record("k", "first"),
                record("a", "a"),
                record("z", "z"),
                record("k", "last"),
            ];
            let (actual, usage) = sort(root.path(), input, policy).unwrap();
            assert_eq!(
                actual
                    .iter()
                    .find(|record| record.key == b"k")
                    .unwrap()
                    .value,
                expected.as_bytes()
            );
            assert_eq!(usage.used, 0);
        }

        let root = persistent_root();
        let input = vec![record("k", "same"), record("a", "a"), record("k", "same")];
        let (actual, _) = sort(root.path(), input, DuplicatePolicy::Identical).unwrap();
        assert_eq!(actual.iter().filter(|record| record.key == b"k").count(), 1);

        let root = persistent_root();
        let input = vec![record("k", "left"), record("k", "right")];
        assert!(sort(root.path(), input, DuplicatePolicy::Identical).is_err());
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn two_stage_transform_keeps_one_workspace_and_releases_both_memory_plans() {
        let root = persistent_root();
        let first_records = vec![record("c", "3"), record("a", "1"), record("b", "2")];
        let policy = SortPolicy {
            maximum_records_per_run: 1,
            fan_in: 2,
            ..SortPolicy::default()
        };
        let first_plan = SortPlan::build(shape(&first_records), policy).unwrap();
        let second_shape = SourceShape {
            records: 6,
            key_bytes: 9,
            value_bytes: 6,
            maximum_key_bytes: 2,
            maximum_value_bytes: 1,
        };
        let second_plan = SortPlan::build(second_shape, policy).unwrap();
        let memory = SharedMemoryBudget::new(
            usize::try_from(
                first_plan.maximum_operation_memory_bytes
                    + second_plan.maximum_operation_memory_bytes,
            )
            .unwrap(),
        );
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
        let mut sorter = ExternalSorter::create(&scratch, first_plan, &memory, 0).unwrap();
        let telemetry = sorter.io_telemetry();
        assert_eq!(telemetry.snapshot().unwrap().workspaces_created, 1);
        for item in first_records {
            sorter.push(item).unwrap();
        }
        let first = sorter.finish().unwrap();
        assert_eq!(
            memory.usage().used,
            first_plan.maximum_operation_memory_bytes as usize
        );
        let second = first
            .transform(
                &scratch,
                second_plan,
                &memory,
                0,
                // This is a correctness/resource-ownership test, not a deadline
                // test. Leave enough headroom for contended persistent CI disks.
                Deadline::after(Duration::from_secs(30)),
                &mut |source: &SortRecord, sink: &mut TransformSink<'_>| {
                    sink.push(SortRecord::new(
                        source.value().to_vec(),
                        source.key().to_vec(),
                    )?)?;
                    let mut key = vec![b'x'];
                    key.extend_from_slice(source.value());
                    sink.push(SortRecord::new(key, source.key().to_vec())?)
                },
            )
            .unwrap();
        assert_eq!(
            memory.usage().used,
            second_plan.maximum_operation_memory_bytes as usize
        );
        let mut actual = Vec::new();
        let mut output = second
            .into_iter(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        for item in output.by_ref() {
            actual.push(item.unwrap().key().to_vec());
        }
        assert_eq!(
            actual,
            [
                b"1".to_vec(),
                b"2".to_vec(),
                b"3".to_vec(),
                b"x1".to_vec(),
                b"x2".to_vec(),
                b"x3".to_vec()
            ]
        );
        drop(output);
        let stats = telemetry.snapshot().unwrap();
        assert_eq!(stats.workspaces_created, 1);
        assert_eq!(stats.workspaces_removed, 1);
        assert_eq!(stats.owner_markers_installed, 1);
        assert_eq!(stats.runs_created, 16);
        assert_eq!(stats.runs_verified, 16);
        assert_eq!(stats.runs_removed, 15);
        assert!(stats.data_read_calls > stats.runs_verified);
        assert!(stats.data_read_bytes > stats.data_write_bytes);
        assert!(stats.data_write_calls >= stats.runs_created);
        assert!(stats.data_write_bytes > 68);
        assert!(stats.seek_calls >= stats.runs_verified * 4);
        assert_eq!(stats.file_sync_calls, stats.runs_created + 1);
        assert_eq!(stats.recomputable_run_sync_skips, 0);
        assert_eq!(stats.peak_live_run_files, 8);
        assert!(stats.peak_live_run_bytes > 0);
        assert!(
            stats.peak_live_run_bytes
                <= first_plan.maximum_scratch_bytes + second_plan.maximum_scratch_bytes
        );
        assert_eq!(memory.usage().used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn recomputable_runs_skip_only_run_sync_and_remain_verified_and_bounded() {
        let root = persistent_root();
        let records = ["d", "c", "b", "a"].map(|key| record(key, key)).to_vec();
        let plan = SortPlan::build(
            shape(&records),
            SortPolicy {
                maximum_records_per_run: 1,
                fan_in: 2,
                scratch_run_durability: ScratchRunDurability::Recomputable,
                duplicate_policy: DuplicatePolicy::Reject,
                ..SortPolicy::default()
            },
        )
        .unwrap();
        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
        let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
        let telemetry = sorter.io_telemetry();
        for record in records {
            sorter.push(record).unwrap();
        }
        let output = sorter.finish().unwrap();
        let mut keys = Vec::new();
        output
            .visit(Deadline::after(Duration::from_secs(30)), &mut |batch| {
                keys.extend(batch.iter().map(|record| record.key().to_vec()));
                Ok(true)
            })
            .unwrap();
        assert_eq!(
            keys,
            [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec(),]
        );
        drop(output);
        let stats = telemetry.snapshot().unwrap();
        assert_eq!(stats.runs_created, 7);
        assert_eq!(stats.runs_verified, 7);
        assert_eq!(stats.runs_removed, 6);
        assert_eq!(stats.recomputable_run_sync_skips, 7);
        assert_eq!(stats.file_sync_calls, 1); // Durable owner marker only.
        assert_eq!(stats.owner_markers_installed, 1);
        assert_eq!(stats.workspace_parent_syncs_completed, 1);
        assert_eq!(memory.usage().used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn memory_and_source_shape_reject_before_unbounded_growth_and_release() {
        let root = persistent_root();
        let records = vec![record("a", "1")];
        let plan = SortPlan::build(shape(&records), SortPolicy::default()).unwrap();
        let insufficient =
            SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize - 1);
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
        assert!(ExternalSorter::create(&scratch, plan, &insufficient, 0).is_err());
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
        assert_eq!(insufficient.usage().used, 0);

        let adaptive_plan = SortPlan::build(
            shape(&records),
            SortPolicy {
                run_compression: crate::RunCompression::Adaptive {
                    codec: crate::RunCodecKey::lz4_fast(),
                    probe: cognivium_page_codec::CompressionProbeKey::sampled_correlation(),
                    minimum_savings_bps: 1_250,
                },
                ..SortPolicy::default()
            },
        )
        .unwrap();
        let adaptive_memory =
            SharedMemoryBudget::new(adaptive_plan.maximum_operation_memory_bytes as usize);
        assert!(ExternalSorter::create(&scratch, adaptive_plan, &adaptive_memory, 0).is_err());
        assert_eq!(adaptive_memory.usage().used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());

        let adequate_runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
        let admission =
            ExternalSortAdmissionPlan::build(adaptive_plan, Some(&adequate_runtime)).unwrap();
        let short_main = SharedMemoryBudget::new(admission.main_memory_bytes as usize - 1);
        assert!(
            ExternalSorter::create_with_runtime(
                &scratch,
                admission,
                &adequate_runtime,
                &short_main,
                0,
            )
            .is_err()
        );
        assert_eq!(short_main.usage().used, 0);
        assert_eq!(adequate_runtime.memory_snapshot().sessions.used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());

        let tiny_runtime = PageCodecRuntime::with_builtins(SharedMemoryBudget::new(1)).unwrap();
        let admission =
            ExternalSortAdmissionPlan::build(adaptive_plan, Some(&tiny_runtime)).unwrap();
        let adequate_main = SharedMemoryBudget::new(admission.main_memory_bytes as usize);
        assert!(
            ExternalSorter::create_with_runtime(
                &scratch,
                admission,
                &tiny_runtime,
                &adequate_main,
                0,
            )
            .is_err()
        );
        assert_eq!(adequate_main.usage().used, 0);
        assert_eq!(tiny_runtime.memory_snapshot().sessions.used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());

        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let mut sorter = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
        assert!(sorter.push(record("a", "too-long")).is_err());
        drop(sorter);
        assert_eq!(memory.usage().used, 0);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }

    #[test]
    fn adaptive_runtime_reuses_sessions_and_reduces_compressible_run_io() {
        use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};

        fn execute(
            root: &Path,
            records: &[SortRecord],
            compression: crate::RunCompression,
        ) -> (Vec<Vec<u8>>, crate::ExternalSortIoStats, usize) {
            let plan = SortPlan::build(
                shape(records),
                SortPolicy {
                    run_memory_bytes: 64 * 1024,
                    maximum_records_per_run: 2,
                    fan_in: 2,
                    run_block_bytes: 16 * 1024,
                    run_compression: compression,
                    ..SortPolicy::default()
                },
            )
            .unwrap();
            let runtime =
                PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
            let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
            let memory = SharedMemoryBudget::new(admission.main_memory_bytes as usize);
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let scratch = ScratchRoot::open(root, governor, ScratchLimits::default()).unwrap();
            let mut sorter =
                ExternalSorter::create_with_runtime(&scratch, admission, &runtime, &memory, 0)
                    .unwrap();
            let telemetry = sorter.io_telemetry();
            for record in records.iter().cloned() {
                sorter.push(record).unwrap();
            }
            let output = sorter.finish().unwrap();
            let mut keys = Vec::new();
            output
                .visit(Deadline::after(Duration::from_secs(10)), &mut |batch| {
                    keys.extend(batch.iter().map(|record| record.key().to_vec()));
                    Ok(true)
                })
                .unwrap();
            let active_sessions = runtime.memory_snapshot().sessions.used;
            drop(output);
            assert_eq!(memory.usage().used, 0);
            assert_eq!(runtime.memory_snapshot().sessions.used, 0);
            (keys, telemetry.snapshot().unwrap(), active_sessions)
        }

        let records: Vec<_> = (0..12)
            .rev()
            .map(|index| {
                SortRecord::new(
                    format!("key-{index:04}").into_bytes(),
                    vec![b'x'; 12 * 1024],
                )
                .unwrap()
            })
            .collect();
        let raw_root = persistent_root();
        let (raw_keys, raw_io, raw_sessions) =
            execute(raw_root.path(), &records, crate::RunCompression::Raw);
        assert_eq!(raw_sessions, 0);
        assert!(raw_io.codec.raw_blocks > 0);
        assert!(raw_io.codec.raw_decode_blocks > raw_io.codec.raw_blocks);
        assert_eq!(raw_io.codec.compressed_blocks, 0);
        assert_eq!(raw_io.codec.compressed_decode_blocks, 0);
        assert!(fs::read_dir(raw_root.path()).unwrap().next().is_none());
        for codec in [
            crate::RunCodecKey::lz4_fast(),
            crate::RunCodecKey::zstd_level1(),
        ] {
            let adaptive_root = persistent_root();
            let (adaptive_keys, adaptive_io, adaptive_sessions) = execute(
                adaptive_root.path(),
                &records,
                crate::RunCompression::Adaptive {
                    codec,
                    probe: CompressionProbeKey::sampled_correlation(),
                    minimum_savings_bps: 1_250,
                },
            );
            assert_eq!(adaptive_keys, raw_keys);
            assert!(adaptive_sessions > 0);
            assert!(adaptive_io.data_write_bytes < raw_io.data_write_bytes);
            assert!(adaptive_io.codec.compressed_blocks > 0);
            assert_eq!(
                adaptive_io.codec.compressed_blocks,
                adaptive_io.codec.compression_accepted
            );
            assert!(
                adaptive_io.codec.compressed_decode_blocks > adaptive_io.codec.compressed_blocks
            );
            assert!(adaptive_io.codec.encoded_bytes <= adaptive_io.codec.decoded_bytes);
            assert!(fs::read_dir(adaptive_root.path()).unwrap().next().is_none());
        }
    }

    #[test]
    fn adaptive_transform_admits_both_codec_stages_before_source_scan() {
        use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};

        let root = persistent_root();
        let records: Vec<_> = (0..4)
            .rev()
            .map(|index| {
                SortRecord::new(
                    format!("key-{index:04}").into_bytes(),
                    vec![b'a' + index as u8; 12 * 1024],
                )
                .unwrap()
            })
            .collect();
        let policy = |codec| SortPolicy {
            run_memory_bytes: 64 * 1024,
            maximum_records_per_run: 1,
            fan_in: 2,
            run_block_bytes: 16 * 1024,
            run_compression: crate::RunCompression::Adaptive {
                codec,
                probe: CompressionProbeKey::sampled_correlation(),
                minimum_savings_bps: 1_250,
            },
            ..SortPolicy::default()
        };
        let first_plan =
            SortPlan::build(shape(&records), policy(crate::RunCodecKey::lz4_fast())).unwrap();
        let second_plan =
            SortPlan::build(shape(&records), policy(crate::RunCodecKey::zstd_level1())).unwrap();
        let runtime =
            PageCodecRuntime::with_builtins(SharedMemoryBudget::new(128 * 1024 * 1024)).unwrap();
        let first_admission = ExternalSortAdmissionPlan::build(first_plan, Some(&runtime)).unwrap();
        let second_admission =
            ExternalSortAdmissionPlan::build(second_plan, Some(&runtime)).unwrap();
        let memory = SharedMemoryBudget::new(
            usize::try_from(first_admission.main_memory_bytes + second_admission.main_memory_bytes)
                .unwrap(),
        );
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let scratch = ScratchRoot::open(root.path(), governor, ScratchLimits::default()).unwrap();
        let mut sorter =
            ExternalSorter::create_with_runtime(&scratch, first_admission, &runtime, &memory, 0)
                .unwrap();
        let telemetry = sorter.io_telemetry();
        for record in records.iter().cloned() {
            sorter.push(record).unwrap();
        }
        let first = sorter.finish().unwrap();
        let second = first
            .transform_with_runtime(
                &scratch,
                ExternalSortRuntimeAdmission::new(second_admission, &runtime).unwrap(),
                &memory,
                0,
                Deadline::after(Duration::from_secs(10)),
                &mut |source: &SortRecord, sink: &mut TransformSink<'_>| sink.push(source.clone()),
            )
            .unwrap();
        assert_eq!(
            memory.usage().used as u64,
            second_admission.main_memory_bytes
        );
        assert!(
            runtime.memory_snapshot().sessions.peak as u64
                >= first_admission.codec_session_bytes + second_admission.codec_session_bytes
        );
        let mut actual = Vec::new();
        second
            .visit(Deadline::after(Duration::from_secs(10)), &mut |batch| {
                actual.extend_from_slice(batch);
                Ok(true)
            })
            .unwrap();
        assert_eq!(actual, {
            let mut expected = records.clone();
            expected.sort_by(|left, right| left.key().cmp(right.key()));
            expected
        });
        drop(second);
        assert_eq!(memory.usage().used, 0);
        assert_eq!(runtime.memory_snapshot().sessions.used, 0);
        let stats = telemetry.snapshot().unwrap();
        assert!(stats.codec.compressed_blocks > 0);
        assert!(stats.codec.compressed_decode_blocks > stats.codec.compressed_blocks);
        assert!(fs::read_dir(root.path()).unwrap().next().is_none());
    }
}
