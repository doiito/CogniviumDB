use super::*;
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSortAdmissionPlan, ExternalSortRuntimeAdmission, ExternalSorter,
    SortPlan, SortedOutput, SortedRecordMapper, TransformSink,
};

mod event;
#[cfg(test)]
mod io_receipt_tests;
pub(super) mod physical;
pub(in crate::engine) use event::MigrationEventShape;

pub(in crate::engine) fn needs_migration(storage: &LocalStorage, head: u64) -> Result<bool> {
    if head == 0 {
        return Ok(false);
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    if let Some(row) = snapshot
        .get_row(&coverage_v3_key(head))
        .map_err(storage_error)?
    {
        let coverage_v3 = validate_coverage_v3_row(&row, head)?;
        let coverage_v2 = snapshot
            .get_row(&coverage_v2_key(head))
            .map_err(storage_error)?
            .ok_or_else(|| corrupt_message("epoch-3 coverage has no epoch-2 predecessor"))?;
        let coverage_v2 = validate_coverage_row(&coverage_v2, head)?;
        if coverage_v3.source_digest != coverage_v2.source_digest {
            return Err(corrupt_message(
                "epoch-3 and epoch-2 coverage sources differ",
            ));
        }
        return identity::needs_migration(snapshot.as_ref(), head);
    }
    if let Some(row) = snapshot
        .get_row(&coverage_v2_key(head))
        .map_err(storage_error)?
    {
        let _ = validate_coverage_row(&row, head)?;
        return Ok(true);
    }
    let Some(row) = snapshot
        .get_row(&coverage_key(head))
        .map_err(storage_error)?
    else {
        return Ok(true);
    };
    let coverage: Coverage = serde_json::from_slice(&row.payload).map_err(json_corruption)?;
    if coverage.version != 1
        || coverage.head == 0
        || coverage.head != head
        || row.commit_seq.0 != coverage.head
        || row.schema_version != 1
        || row.type_url != "cognivium.object.coverage.v1"
    {
        return Err(corrupt_message(
            "object projection coverage is incompatible or ahead of head",
        ));
    }
    Ok(true)
}

pub(in crate::engine) fn validate_coverage(
    storage: &LocalStorage,
    head: u64,
    expected_source_digest: [u8; 32],
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    validate_captured_coverage(snapshot.as_ref(), head, expected_source_digest)
}

pub(in crate::engine) fn validate_captured_coverage(
    snapshot: &dyn SnapshotReader,
    head: u64,
    expected_source_digest: [u8; 32],
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let row_v2 = snapshot
        .get_row(&coverage_v2_key(head))
        .map_err(storage_error)?
        .ok_or_else(|| corrupt_message("epoch-2 coverage is missing after migration"))?;
    let coverage_v2 = validate_coverage_row(&row_v2, head)?;
    let row_v3 = snapshot
        .get_row(&coverage_v3_key(head))
        .map_err(storage_error)?
        .ok_or_else(|| corrupt_message("epoch-3 coverage is missing after migration"))?;
    let coverage_v3 = validate_coverage_v3_row(&row_v3, head)?;
    if coverage_v2.source_digest != expected_source_digest
        || coverage_v3.source_digest != expected_source_digest
    {
        return Err(corrupt_message(
            "object projection coverage source digest disagrees with recovery proof",
        ));
    }
    identity::validate_coverage(snapshot, head, expected_source_digest)?;
    VerifiedReviewDirectoryPrefix::load(
        snapshot,
        ProjectionSourceDigest::resume(head, expected_source_digest),
        PointBatchOptions::default(),
    )?;
    Ok(())
}

pub(in crate::engine) type ValidatedHistoryVisitor<'a> =
    dyn FnMut(&mut dyn FnMut(DurableRecord) -> Result<()>) -> Result<()> + 'a;

pub(in crate::engine) fn migrate(
    storage: &LocalStorage,
    head: u64,
    runtime: &ProjectionMigrationRuntime,
    event_shape: cognivium_external_sort::SourceShape,
    expected_source_digest: [u8; 32],
    visit: &mut ValidatedHistoryVisitor<'_>,
) -> Result<()> {
    migrate_at_deadline(
        storage,
        head,
        runtime,
        event_shape,
        expected_source_digest,
        visit,
        runtime.deadline(),
    )
}

pub(in crate::engine) fn validate_history(
    head: u64,
    runtime: &ProjectionMigrationRuntime,
    event_shape: cognivium_external_sort::SourceShape,
    source_digest: [u8; 32],
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
) -> Result<()> {
    let (events, _, _) =
        sorted_event_source(head, runtime, event_shape, source_digest, visit, deadline)?;
    physical_shape(&events, head, source_digest, deadline)?;
    Ok(())
}

pub(in crate::engine) fn migrate_at_deadline(
    storage: &LocalStorage,
    head: u64,
    runtime: &ProjectionMigrationRuntime,
    event_shape: cognivium_external_sort::SourceShape,
    expected_source_digest: [u8; 32],
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
) -> Result<()> {
    if head == 0 {
        return Ok(());
    }
    let started = std::time::Instant::now();
    let (events, event_admission, external_sort_io) = sorted_event_source(
        head,
        runtime,
        event_shape,
        expected_source_digest,
        visit,
        deadline,
    )?;
    let physical_shape = physical_shape(&events, head, expected_source_digest, deadline)?;
    let mut policy = runtime.config().sort_policy;
    policy.duplicate_policy = DuplicatePolicy::Identical;
    let physical_plan = SortPlan::build(physical_shape, policy).map_err(integration_corruption)?;
    let physical_admission =
        ExternalSortAdmissionPlan::build(physical_plan, Some(runtime.page_codecs()))
            .map_err(integration_corruption)?;
    let event_plan = event_admission.sort;
    let event_plan_stats = ProjectionSortPlanStats::from_admission(event_admission)?;
    let physical_plan_stats = ProjectionSortPlanStats::from_admission(physical_admission)?;
    let pipeline_memory_upper_bytes = event_admission
        .main_memory_bytes
        .checked_add(physical_admission.main_memory_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline memory plan overflows"))?;
    let pipeline_codec_session_upper_bytes = event_admission
        .codec_session_bytes
        .checked_add(physical_admission.codec_session_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline codec session plan overflows"))?;
    let pipeline_retained_memory_upper_bytes = pipeline_memory_upper_bytes
        .checked_add(pipeline_codec_session_upper_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline retained-memory plan overflows"))?;
    let pipeline_scratch_upper_bytes = event_plan
        .maximum_scratch_bytes
        .checked_add(physical_plan.maximum_scratch_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline scratch plan overflows"))?;
    let mut mapper = PhysicalMapper {
        projector: physical::PhysicalProjector::new(head, expected_source_digest)?,
    };
    let physical = events
        .transform_with_runtime(
            runtime.scratch(),
            ExternalSortRuntimeAdmission::new(physical_admission, runtime.page_codecs())
                .map_err(integration_corruption)?,
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
            deadline,
            &mut mapper,
        )
        .map_err(integration_corruption)?;
    let history = physical
        .into_iter(deadline)
        .map_err(integration_corruption)?
        .map(|record| record.and_then(physical::decode_physical));
    storage
        .augment_history(CommitSeq(head), history)
        .map_err(storage_error)?;
    let external_sort_io = external_sort_io
        .snapshot()
        .map_err(integration_corruption)?;
    validate_external_sort_io(
        external_sort_io,
        event_plan,
        physical_plan,
        pipeline_scratch_upper_bytes,
    )?;
    let elapsed_micros = u64::try_from(started.elapsed().as_micros())
        .map_err(|_| corrupt_message("projection migration elapsed time overflows"))?;
    runtime.record_completed(ProjectionMigrationStats {
        attempted: true,
        completed: true,
        source_head: head,
        source_rescan_passes: 1,
        event_shape: Some(event_shape),
        physical_shape: Some(physical_shape),
        event_plan: Some(event_plan_stats),
        physical_plan: Some(physical_plan_stats),
        external_sort_io: Some(external_sort_io),
        pipeline_memory_upper_bytes,
        pipeline_codec_session_upper_bytes,
        pipeline_retained_memory_upper_bytes,
        pipeline_scratch_upper_bytes,
        elapsed_micros,
    })?;
    Ok(())
}

fn sorted_event_source(
    head: u64,
    runtime: &ProjectionMigrationRuntime,
    event_shape: cognivium_external_sort::SourceShape,
    expected_source_digest: [u8; 32],
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
) -> Result<(
    SortedOutput,
    ExternalSortAdmissionPlan,
    cognivium_external_sort::ExternalSortIoTelemetry,
)> {
    let mut policy = runtime.config().sort_policy;
    policy.duplicate_policy = DuplicatePolicy::Identical;
    let plan = SortPlan::build(event_shape, policy).map_err(integration_corruption)?;
    let admission = ExternalSortAdmissionPlan::build(plan, Some(runtime.page_codecs()))
        .map_err(integration_corruption)?;
    let mut sorter = ExternalSorter::create_with_runtime(
        runtime.scratch(),
        admission,
        runtime.page_codecs(),
        runtime.memory(),
        runtime.config().scratch_emergency_reserve_bytes,
    )
    .map_err(integration_corruption)?
    .with_deadline(deadline)
    .map_err(integration_corruption)?;
    let telemetry = sorter.io_telemetry();
    let mut source = ProjectionSourceDigest::empty();
    visit(&mut |record| {
        deadline.check().map_err(read::authority_read_error)?;
        source.append_record(&record)?;
        event::encode_record_events(&record, &mut |event| {
            sorter.push(event).map_err(integration_corruption)
        })
    })?;
    if source.head() != head || source.digest() != expected_source_digest {
        return Err(corrupt_message(
            "projection migration source changed between validated passes",
        ));
    }
    Ok((
        sorter.finish().map_err(integration_corruption)?,
        admission,
        telemetry,
    ))
}

pub(super) fn validate_external_sort_io(
    io: cognivium_external_sort::ExternalSortIoStats,
    event_plan: SortPlan,
    physical_plan: SortPlan,
    pipeline_scratch_upper_bytes: u64,
) -> Result<()> {
    let maximum_live_files = event_plan
        .maximum_live_files
        .checked_add(physical_plan.maximum_live_files)
        .ok_or_else(|| corrupt_message("projection pipeline live-file plan overflows"))?;
    let codec = io.codec;
    let writer_blocks = codec
        .raw_blocks
        .checked_add(codec.compressed_blocks)
        .ok_or_else(|| corrupt_message("projection codec writer block count overflows"))?;
    let reader_blocks = codec
        .raw_decode_blocks
        .checked_add(codec.compressed_decode_blocks)
        .ok_or_else(|| corrupt_message("projection codec reader block count overflows"))?;
    let crc_blocks = writer_blocks
        .checked_add(reader_blocks)
        .ok_or_else(|| corrupt_message("projection codec CRC block count overflows"))?;
    let probe_work = codec
        .probe_rejections
        .checked_add(codec.codec_encode_calls)
        .ok_or_else(|| corrupt_message("projection codec probe work count overflows"))?;
    let encoded_work = codec
        .compression_accepted
        .checked_add(codec.compression_fallbacks)
        .ok_or_else(|| corrupt_message("projection codec encode work count overflows"))?;
    let adaptive_raw_blocks = codec
        .probe_rejections
        .checked_add(codec.compression_fallbacks)
        .ok_or_else(|| corrupt_message("projection codec raw block count overflows"))?;
    let compressed_crc_blocks = codec
        .compressed_blocks
        .checked_add(codec.compressed_decode_blocks)
        .ok_or_else(|| corrupt_message("projection codec decoded CRC count overflows"))?;
    let adaptive_work_valid = match event_plan.policy.run_compression {
        cognivium_external_sort::RunCompression::Raw => {
            physical_plan.policy.run_compression == event_plan.policy.run_compression
                && codec.compressed_blocks == 0
                && codec.compressed_decode_blocks == 0
                && codec.probe_calls == 0
                && codec.probe_rejections == 0
                && codec.codec_encode_calls == 0
                && codec.codec_encode_failures == 0
                && codec.codec_decode_calls == 0
                && codec.codec_decode_failures == 0
                && codec.compression_accepted == 0
                && codec.compression_fallbacks == 0
        }
        cognivium_external_sort::RunCompression::Adaptive { .. } => {
            physical_plan.policy.run_compression == event_plan.policy.run_compression
                && codec.probe_calls == probe_work
                && codec.codec_encode_calls == encoded_work
                && codec.raw_blocks == adaptive_raw_blocks
                && codec.codec_decode_calls == codec.compressed_decode_blocks
                && codec.codec_encode_failures == 0
                && codec.codec_decode_failures == 0
        }
    };
    if io.workspaces_created != 1
        || io.workspaces_removed != 1
        || io.owner_markers_installed != 1
        || io.runs_created == 0
        || io.runs_created != io.runs_verified
        || io.runs_removed.checked_add(1) != Some(io.runs_created)
        || io.peak_live_run_files > maximum_live_files
        || io.peak_live_run_bytes > pipeline_scratch_upper_bytes
        || io.data_write_bytes == 0
        || io.runs_created.checked_add(1) != Some(io.file_sync_calls)
        || io.recomputable_run_sync_skips != 0
        // Root creation and owner publication use two logical wrappers. The
        // owner-last common cleanup completes its own physical parent fsync;
        // the removed redundant Drop wrapper cannot serve as its proof.
        || io.directory_sync_calls < 2
        || io.workspace_parent_syncs_completed != 1
        || writer_blocks == 0
        || reader_blocks <= writer_blocks
        || codec.compressed_blocks != codec.compression_accepted
        || codec.encoded_bytes > codec.decoded_bytes
        || codec.encoded_crc_calls != crc_blocks
        || codec.decoded_crc_calls != compressed_crc_blocks
        || !adaptive_work_valid
    {
        return Err(corrupt_message(
            "projection external-sort I/O receipt violates its frozen plans",
        ));
    }
    Ok(())
}

fn physical_shape(
    events: &SortedOutput,
    head: u64,
    source_digest: [u8; 32],
    deadline: Deadline,
) -> Result<cognivium_external_sort::SourceShape> {
    let mut projector = physical::PhysicalProjector::new(head, source_digest)?;
    let mut shape = physical::PhysicalShape::default();
    let mut failure = None;
    events
        .visit(deadline, &mut |batch| {
            for record in batch {
                if let Err(error) = projector.map(record, &mut |physical| shape.observe(&physical))
                {
                    failure = Some(error);
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .map_err(integration_corruption)?;
    if let Some(error) = failure {
        return Err(error);
    }
    projector.finish(&mut |physical| shape.observe(&physical))?;
    Ok(shape.source_shape())
}

struct PhysicalMapper {
    projector: physical::PhysicalProjector,
}

impl SortedRecordMapper for PhysicalMapper {
    fn map(
        &mut self,
        source: &cognivium_external_sort::SortRecord,
        sink: &mut TransformSink<'_>,
    ) -> cognivium_common::Result<()> {
        self.projector
            .map(source, &mut |physical| {
                sink.push(physical).map_err(integration_corruption)
            })
            .map_err(stable_projection_error)
    }

    fn finish(&mut self, sink: &mut TransformSink<'_>) -> cognivium_common::Result<()> {
        self.projector
            .finish(&mut |physical| sink.push(physical).map_err(integration_corruption))
            .map_err(stable_projection_error)
    }
}

fn stable_projection_error(error: Error) -> cognivium_common::StableError {
    cognivium_common::StableError::new("PROJECTION_MIGRATION", error.to_string())
}
