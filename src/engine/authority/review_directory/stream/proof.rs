use super::super::super::format::{
    coverage_v2_key, coverage_v3_key, validate_coverage_row, validate_coverage_v3_row,
};
use super::*;
pub(super) const MEMORY_BYTES: usize = 8192;
const PEAK_BYTES: usize = 4096;
const PAYLOAD_BYTES: usize = 88;

pub(super) fn verify(
    snapshot: &dyn SnapshotReader,
    head: u64,
    request: &ReviewDirectoryRequest<'_>,
) -> Result<()> {
    check(request.work)?;
    if head == 0 {
        return Ok(());
    }
    let _owner = request.memory.reserve(MEMORY_BYTES).map_err(work_error)?;
    let keys = [
        coverage_v2_key(head),
        coverage_v3_key(head),
        coverage::key(head)?,
    ];
    let deadline = request
        .work
        .with_budget(|budget| {
            budget.consume_candidates(3)?;
            budget.consume_io(3 * PAYLOAD_BYTES as u64)?;
            Ok(budget.deadline())
        })
        .map_err(work_error)?;
    let rows = snapshot
        .get_rows_with_payload_limits(
            &keys,
            PAYLOAD_BYTES,
            PEAK_BYTES,
            PointBatchOptions {
                deadline: Some(deadline),
                observer: request.observer.clone(),
            },
        )
        .map_err(read_error)?;
    check(request.work)?;
    if rows.len() != keys.len() {
        return Err(corrupt_message(
            "review directory proof batch length differs",
        ));
    }
    let missing = || Error::RecoveryRequired {
        code: "OBSERVATION_REVIEW_DIRECTORY_UNAVAILABLE".into(),
        message: "review directory coverage is unavailable at the captured head".into(),
    };
    let v2 = validate_coverage_row(rows[0].as_ref().ok_or_else(missing)?, head)?;
    let v3 = validate_coverage_v3_row(rows[1].as_ref().ok_or_else(missing)?, head)?;
    if v2.source_digest != v3.source_digest {
        return Err(corrupt_message("review directory source coverage differs"));
    }
    coverage::VerifiedReviewDirectoryPrefix::verify_row(
        rows[2].as_ref().ok_or_else(missing)?,
        ProjectionSourceDigest::resume(head, v2.source_digest),
    )?;
    check(request.work)
}
