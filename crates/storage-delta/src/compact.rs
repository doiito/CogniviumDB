use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::ColumnarLimits;
use cognivium_types::CommitSeq;

use crate::cursor::merge_physical_rows;
use crate::{ImmutableRun, MAX_RUN_LEVEL};

pub fn compact_runs(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
) -> Result<(Vec<u8>, ImmutableRun)> {
    let first = runs.first().ok_or_else(|| {
        StableError::new("INVALID_COMPACTION", "compaction requires at least one run")
    })?;
    if output_level > MAX_RUN_LEVEL
        || runs.iter().any(|run| run.level() != first.level())
        || first.level().checked_add(1) != Some(output_level)
    {
        return Err(StableError::new(
            "INVALID_COMPACTION",
            "compaction inputs must share a level and output to the next level",
        ));
    }
    for pair in runs.windows(2) {
        let expected_start = pair[0]
            .coverage_end()
            .0
            .checked_add(1)
            .map(CommitSeq)
            .ok_or_else(|| {
                StableError::new("INVALID_COMPACTION", "compaction coverage exhausted")
            })?;
        if pair[1].coverage_start() != expected_start {
            return Err(StableError::new(
                "INVALID_COMPACTION",
                "compaction run coverage is not contiguous",
            ));
        }
    }
    let readers = runs.iter().map(|run| run.reader()).collect::<Vec<_>>();
    let rows = merge_physical_rows(&readers, Vec::new())?;
    let expected_rows = runs.iter().try_fold(0usize, |rows, run| {
        rows.checked_add(run.row_count())
            .ok_or_else(|| StableError::new("DELTA_MERGE_LIMIT", "compaction row count overflow"))
    })?;
    if rows.len() != expected_rows {
        return Err(StableError::new(
            "DELTA_MERGE_CORRUPT",
            "compaction output row count differs from its inputs",
        ));
    }
    ImmutableRun::build_sorted(
        rows,
        first.coverage_start(),
        runs.last().expect("non-empty checked").coverage_end(),
        output_level,
        limits,
    )
}
