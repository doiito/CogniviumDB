//! Bind a payload-bounded provider point to one cumulative work account.
use crate::{PointBatchOptions, SnapshotReader, SnapshotRow};
use cognivium_common::{Deadline, ResourceBudget, Result, StableError};
use cognivium_types::ResourceId;

/// Read one point using the caller's existing candidate, I/O and time budget.
/// Providers must implement the payload-bounded operation; an ordinary point
/// fallback is not permitted. The effective payload ceiling is admitted before
/// the provider can materialize an owned row. Missing rows consume no I/O bytes
/// but still require a positive allowance before the provider is called.
pub fn read_point_with_budget(
    reader: &dyn SnapshotReader,
    id: &ResourceId,
    maximum_payload_bytes: usize,
    work: &mut ResourceBudget,
) -> Result<Option<SnapshotRow>> {
    read_point_with_budget_at(reader, id, maximum_payload_bytes, work.deadline(), work)
}

/// Tighten a point to an operation endpoint without renewing the original
/// cumulative account. Providers and late-result checks use the earlier clock.
pub fn read_point_with_budget_at(
    reader: &dyn SnapshotReader,
    id: &ResourceId,
    maximum_payload_bytes: usize,
    operation_deadline: Deadline,
    work: &mut ResourceBudget,
) -> Result<Option<SnapshotRow>> {
    read_point_with_budget_options(
        reader,
        id,
        maximum_payload_bytes,
        PointBatchOptions {
            deadline: Some(operation_deadline),
            observer: None,
        },
        work,
    )
}

/// Preserve the provider's per-I/O defaults when neither caller supplies an
/// operation endpoint. A finite cumulative endpoint always tightens options.
pub fn read_point_with_budget_options(
    reader: &dyn SnapshotReader,
    id: &ResourceId,
    maximum_payload_bytes: usize,
    mut options: PointBatchOptions,
    work: &mut ResourceBudget,
) -> Result<Option<SnapshotRow>> {
    let deadline = options
        .deadline
        .map_or(work.deadline(), |d| d.min(work.deadline()));
    if deadline != Deadline::unbounded() || options.deadline.is_some() {
        options.deadline = Some(deadline);
    }
    deadline.check()?;
    work.consume_candidates(1)?;
    work.ensure_io(1)?;
    let payload_limit =
        maximum_payload_bytes.min(usize::try_from(work.remaining_io_bytes()).unwrap_or(usize::MAX));
    let row = reader
        .get_row_with_payload_limit(id, payload_limit, options)
        .map_err(|error| {
            if error.code == "STORAGE_LIMIT" && payload_limit < maximum_payload_bytes {
                StableError::new("BUDGET_EXCEEDED", error.message)
            } else {
                error
            }
        })?;
    if let Some(row) = &row {
        if row.payload.len() > payload_limit {
            return Err(StableError::new(
                "POINT_BUDGET_CONTRACT",
                "provider exceeded the admitted point payload limit",
            ));
        }
        let bytes = u64::try_from(row.payload.len()).map_err(|_| {
            StableError::new("POINT_BUDGET_CONTRACT", "point payload size exceeds u64")
        })?;
        work.consume_io(bytes)?;
    }
    work.check_deadline()?;
    deadline.check()?;
    Ok(row)
}

#[cfg(test)]
mod tests;
