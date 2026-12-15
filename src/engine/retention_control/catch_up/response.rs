use super::*;
use crate::engine::retention_runtime::runtime_error;

pub(super) fn observe(
    caught: &RetentionCaughtUpGeneration<'_>,
) -> Result<RetentionCatchUpResponse> {
    observe_parts(&caught.candidate, &caught.session, caught.limits)
}

pub(super) fn observe_parts(
    candidate: &OpenedRetentionCandidate,
    session: &InspectionSession<'_>,
    limits: RetentionSwitchLimits,
) -> Result<RetentionCatchUpResponse> {
    session.work.check_deadline().map_err(runtime_error)?;
    let device = session.io.receipt().map_err(runtime_error)?;
    observe_report(candidate, session.revision, limits, &session.work, device)
}

pub(in crate::engine) fn observe_report(
    candidate: &OpenedRetentionCandidate,
    revision: u64,
    limits: RetentionSwitchLimits,
    work: &cognivium_common::ResourceBudget,
    device: cognivium_resource_governor::DeviceIoOperationReceipt,
) -> Result<RetentionCatchUpResponse> {
    work.check_deadline().map_err(runtime_error)?;
    let verification = candidate.verification;
    let report = &candidate.catch_up;
    if device.completed_write_bytes != 0 || !verification.is_publishable() {
        return Err(conflict());
    }
    Ok(RetentionCatchUpResponse {
        generation: candidate.catalog_record.descriptor.generation.0,
        state: candidate.catalog_record.state,
        base_seq: report.base_seq.0,
        catalog_revision: revision,
        observed_head: candidate.durable_head.0,
        full_artifact: verification.full_artifact,
        checked_artifacts: verification.checked_artifacts,
        checked_dependencies: verification.checked_dependencies,
        checked_pages: verification.checked_pages,
        checked_bytes: verification.checked_bytes,
        examined_commits: report.examined_commits,
        applied_commits: report.applied_commits,
        applied_mutations: report.applied_mutations,
        examined_candidates: limits.maximum_candidates - work.remaining_candidates() as u64,
        logical_io_bytes: limits.maximum_logical_io_bytes - work.remaining_io_bytes(),
        device_read_bytes: device.completed_read_bytes,
        device_write_bytes: device.completed_write_bytes,
        device_metadata_operations: device.metadata_operations,
    })
}
