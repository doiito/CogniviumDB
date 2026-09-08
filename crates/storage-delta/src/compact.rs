use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{ColumnarLimits, SortedSegmentEncoder};
use cognivium_types::CommitSeq;

use crate::cursor::PhysicalMergeCursor;
use crate::{ImmutableRun, MAX_RUN_LEVEL};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionBuildStats {
    pub input_rows: usize,
    pub input_bytes: usize,
    pub output_rows: usize,
    pub output_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_estimated_bytes: usize,
}

pub fn compact_runs(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
) -> Result<(Vec<u8>, ImmutableRun)> {
    let (bytes, stats) = compact_run_bytes(runs, output_level, limits.clone())?;
    let run = ImmutableRun::open(bytes.clone(), limits)?;
    debug_assert_eq!(run.row_count(), stats.output_rows);
    Ok((bytes, run))
}

pub fn compact_run_bytes(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
) -> Result<(Vec<u8>, CompactionBuildStats)> {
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
    let expected_rows = runs.iter().try_fold(0usize, |rows, run| {
        rows.checked_add(run.row_count())
            .ok_or_else(|| StableError::new("DELTA_MERGE_LIMIT", "compaction row count overflow"))
    })?;
    let input_bytes = runs.iter().try_fold(0usize, |bytes, run| {
        bytes
            .checked_add(run.encoded_bytes().len())
            .ok_or_else(|| StableError::new("DELTA_MERGE_LIMIT", "compaction byte count overflow"))
    })?;
    let coverage_start = first.coverage_start();
    let coverage_end = runs.last().expect("non-empty checked").coverage_end();
    let readers = runs.iter().map(|run| run.reader()).collect::<Vec<_>>();
    let mut cursor = PhysicalMergeCursor::new(&readers, Vec::new())?;
    let mut encoder = SortedSegmentEncoder::new(limits)?;
    let mut output_rows = 0usize;
    while let Some(row) = cursor.next_row()? {
        if row.commit_seq < coverage_start || row.commit_seq > coverage_end {
            return Err(StableError::new(
                "INVALID_COMPACTION",
                "compaction row is outside the combined coverage",
            ));
        }
        encoder.push(row)?;
        output_rows = output_rows.checked_add(1).ok_or_else(|| {
            StableError::new("DELTA_MERGE_LIMIT", "compaction output row count overflow")
        })?;
    }
    if output_rows != expected_rows {
        return Err(StableError::new(
            "DELTA_MERGE_CORRUPT",
            "compaction output row count differs from its inputs",
        ));
    }
    let (inner, encoded) = encoder.finish()?;
    let bytes = ImmutableRun::envelope_sorted_segment(
        inner,
        output_rows,
        coverage_start,
        coverage_end,
        output_level,
    )?;
    let output_bytes = bytes.len();
    Ok((
        bytes,
        CompactionBuildStats {
            input_rows: expected_rows,
            input_bytes,
            output_rows,
            output_bytes,
            maximum_buffered_rows: encoded.maximum_buffered_rows,
            maximum_buffered_estimated_bytes: encoded.maximum_buffered_estimated_bytes,
        },
    ))
}
