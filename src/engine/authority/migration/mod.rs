use super::*;
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSorter, SortPlan, SortedOutput, SortedRecordMapper, TransformSink,
};

mod event;
mod physical;
pub(in crate::engine) use event::MigrationEventShape;

pub(in crate::engine) fn needs_migration(storage: &LocalStorage, head: u64) -> Result<bool> {
    if head == 0 {
        return Ok(false);
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    if let Some(row) = snapshot
        .get_row(&coverage_v2_key(head))
        .map_err(storage_error)?
    {
        let _ = validate_coverage_row(&row, head)?;
        return Ok(false);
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
    let row = snapshot
        .get_row(&coverage_v2_key(head))
        .map_err(storage_error)?
        .ok_or_else(|| corrupt_message("epoch-2 coverage is missing after migration"))?;
    let coverage = validate_coverage_row(&row, head)?;
    if coverage.source_digest != expected_source_digest {
        return Err(corrupt_message(
            "epoch-2 coverage source digest disagrees with recovery proof",
        ));
    }
    Ok(())
}

pub(in crate::engine) type ValidatedHistoryVisitor<'a> =
    dyn FnMut(&mut dyn FnMut(DurableRecord) -> Result<()>) -> Result<()> + 'a;

pub(in crate::engine) fn migrate(
    storage: &LocalStorage,
    state: &State,
    runtime: &ProjectionMigrationRuntime,
    event_shape: cognivium_external_sort::SourceShape,
    expected_source_digest: [u8; 32],
    visit: &mut ValidatedHistoryVisitor<'_>,
) -> Result<()> {
    if state.commit_seq == 0 {
        return Ok(());
    }
    let started = std::time::Instant::now();
    let deadline = runtime.deadline();
    let (events, event_plan, external_sort_io) = sorted_event_source(
        state.commit_seq,
        runtime,
        event_shape,
        expected_source_digest,
        visit,
    )?;
    let physical_shape =
        physical_shape(&events, state.commit_seq, expected_source_digest, deadline)?;
    let mut policy = runtime.config().sort_policy;
    policy.duplicate_policy = DuplicatePolicy::Identical;
    let physical_plan = SortPlan::build(physical_shape, policy).map_err(integration_corruption)?;
    let event_plan_stats = ProjectionSortPlanStats::from_plan(event_plan)?;
    let physical_plan_stats = ProjectionSortPlanStats::from_plan(physical_plan)?;
    let pipeline_memory_upper_bytes = event_plan
        .maximum_operation_memory_bytes
        .checked_add(physical_plan.maximum_operation_memory_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline memory plan overflows"))?;
    let pipeline_scratch_upper_bytes = event_plan
        .maximum_scratch_bytes
        .checked_add(physical_plan.maximum_scratch_bytes)
        .ok_or_else(|| corrupt_message("projection pipeline scratch plan overflows"))?;
    let mut mapper = PhysicalMapper {
        projector: physical::PhysicalProjector::new(state.commit_seq, expected_source_digest)?,
    };
    let physical = events
        .transform(
            runtime.scratch(),
            physical_plan,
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
        .augment_history(CommitSeq(state.commit_seq), history)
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
        source_head: state.commit_seq,
        source_rescan_passes: 1,
        event_shape: Some(event_shape),
        physical_shape: Some(physical_shape),
        event_plan: Some(event_plan_stats),
        physical_plan: Some(physical_plan_stats),
        external_sort_io: Some(external_sort_io),
        pipeline_memory_upper_bytes,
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
) -> Result<(
    SortedOutput,
    SortPlan,
    cognivium_external_sort::ExternalSortIoTelemetry,
)> {
    let mut policy = runtime.config().sort_policy;
    policy.duplicate_policy = DuplicatePolicy::Identical;
    let plan = SortPlan::build(event_shape, policy).map_err(integration_corruption)?;
    let mut sorter = ExternalSorter::create(
        runtime.scratch(),
        plan,
        runtime.memory(),
        runtime.config().scratch_emergency_reserve_bytes,
    )
    .map_err(integration_corruption)?;
    let telemetry = sorter.io_telemetry();
    let mut source = ProjectionSourceDigest::empty();
    visit(&mut |record| {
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
        plan,
        telemetry,
    ))
}

fn validate_external_sort_io(
    io: cognivium_external_sort::ExternalSortIoStats,
    event_plan: SortPlan,
    physical_plan: SortPlan,
    pipeline_scratch_upper_bytes: u64,
) -> Result<()> {
    let maximum_live_files = event_plan
        .maximum_live_files
        .checked_add(physical_plan.maximum_live_files)
        .ok_or_else(|| corrupt_message("projection pipeline live-file plan overflows"))?;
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
        || io.directory_sync_calls < 3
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
