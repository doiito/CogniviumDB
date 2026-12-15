//! Directory backfill from a complete, independently verified history source.
use cognivium_external_sort::{
    DuplicatePolicy, ExternalSortAdmissionPlan, ExternalSortRuntimeAdmission, ExternalSorter,
    ScratchEncryption, SortPlan, SortRecord, SortedOutput, SortedRecordMapper, SourceShape,
    TransformSink,
};
use cognivium_storage_api::HistoryMutation;

use super::super::migration::{self, ValidatedHistoryVisitor, physical};
use super::*;

mod event;
mod projector;
pub(in crate::engine) use event::ReviewDirectoryEventShape;

pub(in crate::engine) fn review_directory_needs_backfill(
    storage: &LocalStorage,
    head: u64,
    deadline: Deadline,
) -> Result<bool> {
    if head == 0 {
        return Ok(false);
    }
    let snapshot = AuthorityRepository::capture_authority(storage, head, head)?;
    let source = snapshot.projection_source()?;
    let reader = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    Ok(VerifiedReviewDirectoryPrefix::load(
        reader.as_ref(),
        source,
        PointBatchOptions {
            deadline: Some(deadline),
            observer: None,
        },
    )?
    .is_none())
}

pub(in crate::engine) fn backfill_review_directory(
    storage: &LocalStorage,
    runtime: &ProjectionMigrationRuntime,
    shape: &ReviewDirectoryEventShape,
    expected: ProjectionSourceDigest,
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
) -> Result<()> {
    backfill(storage, runtime, shape, expected, visit, deadline, None)
}

pub(in crate::engine) fn backfill_encrypted_review_directory(
    storage: &LocalStorage,
    runtime: &ProjectionMigrationRuntime,
    shape: &ReviewDirectoryEventShape,
    expected: ProjectionSourceDigest,
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
    encryption: ScratchEncryption,
) -> Result<()> {
    verification::check_deadline(Some(deadline))?;
    storage
        .require_encrypted_writable_replay_pending()
        .map_err(super::super::read::authority_read_error)?;
    let result = backfill(
        storage,
        runtime,
        shape,
        expected,
        visit,
        deadline,
        Some(encryption),
    );
    verification::check_deadline(Some(deadline))?;
    result
}

fn backfill(
    storage: &LocalStorage,
    runtime: &ProjectionMigrationRuntime,
    shape: &ReviewDirectoryEventShape,
    expected: ProjectionSourceDigest,
    visit: &mut ValidatedHistoryVisitor<'_>,
    deadline: Deadline,
    encryption: Option<ScratchEncryption>,
) -> Result<()> {
    verification::check_deadline(Some(deadline))?;
    let event_shape = shape.source_shape()?;
    // One predecessor identity, one encoded event under construction, and
    // transient physical row, JSON and decode buffers. Sort buffers and codec
    // sessions are admitted separately by the two exact sorter plans.
    let mapper_bytes = (event_shape.maximum_value_bytes as usize)
        .checked_mul(24)
        .and_then(|bytes| bytes.checked_add(8192))
        .ok_or_else(plan_error)?;
    let _mapper_memory = runtime
        .memory()
        .reserve(mapper_bytes)
        .map_err(|_| memory_error())?;
    let mut policy = runtime.config().sort_policy;
    policy.duplicate_policy = DuplicatePolicy::Reject;
    let event_plan = SortPlan::build(event_shape, policy).map_err(sort_error)?;
    let admission = ExternalSortAdmissionPlan::build(event_plan, Some(runtime.page_codecs()))
        .map_err(sort_error)?;
    let mut sorter = if let Some(encryption) = &encryption {
        ExternalSorter::create_encrypted_with_runtime(
            runtime.scratch(),
            ExternalSortRuntimeAdmission::new(admission, runtime.page_codecs())
                .map_err(sort_error)?,
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
            encryption.clone(),
            deadline,
        )
        .map_err(sort_error)?
    } else {
        ExternalSorter::create_with_runtime(
            runtime.scratch(),
            admission,
            runtime.page_codecs(),
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
        )
        .map_err(sort_error)?
        .with_deadline(deadline)
        .map_err(sort_error)?
    };
    let telemetry = sorter.io_telemetry();
    let mut source = ProjectionSourceDigest::empty();
    visit(&mut |record| {
        verification::check_deadline(Some(deadline))?;
        source.append_record(&record)?;
        event::visit(&record, |event| {
            sorter.push(event.encode()?).map_err(sort_error)
        })
    })?;
    if source != expected {
        return Err(corrupt_message(
            "review directory backfill source changed after validated recovery",
        ));
    }
    let events = sorter.finish().map_err(sort_error)?;
    let physical_plan =
        SortPlan::build(physical_shape(&events, source, deadline)?, policy).map_err(sort_error)?;
    let scratch_bound = |plan: SortPlan| {
        encryption
            .as_ref()
            .map_or(Ok(plan.maximum_scratch_bytes), |encryption| {
                encryption.maximum_scratch_bytes(plan).map_err(sort_error)
            })
    };
    let scratch_bytes = scratch_bound(event_plan)?
        .checked_add(scratch_bound(physical_plan)?)
        .ok_or_else(plan_error)?;
    let physical_admission =
        ExternalSortAdmissionPlan::build(physical_plan, Some(runtime.page_codecs()))
            .map_err(sort_error)?;
    let output = events
        .transform_with_runtime(
            runtime.scratch(),
            ExternalSortRuntimeAdmission::new(physical_admission, runtime.page_codecs())
                .map_err(sort_error)?,
            runtime.memory(),
            runtime.config().scratch_emergency_reserve_bytes,
            deadline,
            &mut projector::Projector::new(source),
        )
        .map_err(sort_error)?;
    let mut rows = Some(output.into_iter(deadline).map_err(sort_error)?);
    let history = std::iter::from_fn(move || {
        if let Some(record) = rows.as_mut()?.next() {
            return Some(record.and_then(physical::decode_physical));
        }
        // End-of-stream validation is part of the fallible input. Storage
        // consumes it before publishing the root that contains the v4 marker.
        drop(rows.take());
        let completion = telemetry.snapshot().map_err(sort_error).and_then(|io| {
            migration::validate_external_sort_io(io, event_plan, physical_plan, scratch_bytes)?;
            verification::check_deadline(Some(deadline))
        });
        completion.err().map(|error| Err(history_error(error)))
    });
    if encryption.is_some() {
        storage.reconcile_encrypted_history_pending_with_deadline(
            CommitSeq(expected.head()),
            history,
            format::KEY_PREFIX,
            format::TYPE_URL,
            deadline,
        )
    } else {
        storage.reconcile_history_with_deadline(
            CommitSeq(expected.head()),
            history,
            format::KEY_PREFIX,
            format::TYPE_URL,
            deadline,
        )
    }
    .map_err(super::super::read::authority_read_error)?;
    Ok(())
}

fn physical_shape(
    events: &SortedOutput,
    source: ProjectionSourceDigest,
    deadline: Deadline,
) -> Result<SourceShape> {
    let mut projector = projector::Projector::new(source);
    let mut shape = physical::PhysicalShape::default();
    let mut failure = None;
    events
        .visit(deadline, &mut |batch| {
            for record in batch {
                if let Err(error) = projector.map_record(record, &mut |row| shape.observe(&row)) {
                    failure = Some(error);
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .map_err(sort_error)?;
    if let Some(error) = failure {
        return Err(error);
    }
    projector.emit_coverage(&mut |row| shape.observe(&row))?;
    Ok(shape.source_shape())
}

fn sort_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else if error.retryable {
        Error::Backpressure {
            code: error.code,
            message: error.message,
        }
    } else {
        integration_corruption(error)
    }
}

fn history_error(error: Error) -> cognivium_common::StableError {
    if matches!(error, Error::DeadlineExceeded) {
        cognivium_common::StableError::new(
            "DEADLINE_EXCEEDED",
            "review directory backfill deadline elapsed",
        )
    } else {
        cognivium_common::StableError::new("REVIEW_DIRECTORY_BACKFILL", error.to_string())
    }
}
