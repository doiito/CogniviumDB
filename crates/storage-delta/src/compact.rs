use std::io::{Cursor, Read, Seek, Write};
use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{ColumnCodecRegistry, ColumnarLimits, EncodeMemoryPool};
use cognivium_types::CommitSeq;

use crate::cursor::PhysicalMergeCursor;
use crate::{ImmutableRun, MAX_RUN_LEVEL, RunEncodeStats, SortedRunEncoder};
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionBuildStats {
    pub input_rows: usize,
    pub input_bytes: usize,
    pub output_rows: usize,
    pub output_bytes: usize,
    pub maximum_buffered_rows: usize,
    pub maximum_buffered_estimated_bytes: usize,
    pub maximum_buffered_admitted_bytes: usize,
    pub maximum_scratch_admitted_bytes: usize,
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
    let (sink, build, _) = compact_run_into(runs, output_level, limits, Cursor::new(Vec::new()))?;
    Ok((sink.into_inner(), build))
}

pub fn compact_run_into<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
    sink: S,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
    compact_run_into_with_codecs(
        runs,
        output_level,
        limits,
        sink,
        Arc::new(ColumnCodecRegistry::with_builtins()),
    )
}

pub fn compact_run_into_with_codecs<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
    sink: S,
    codecs: Arc<ColumnCodecRegistry>,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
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
    merge_run_into(runs, output_level, limits, sink, codecs, None)
}

pub fn compact_run_into_with_codecs_and_memory<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
    sink: S,
    codecs: Arc<ColumnCodecRegistry>,
    encode_memory: EncodeMemoryPool,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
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
    merge_run_into(
        runs,
        output_level,
        limits,
        sink,
        codecs,
        Some(encode_memory),
    )
}

/// Merge a contiguous time window without a level promotion or history removal.
/// This is distinct from the strict same-level compaction contract.
pub fn coalesce_run_into<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    limits: ColumnarLimits,
    sink: S,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
    coalesce_run_into_with_codecs(
        runs,
        limits,
        sink,
        Arc::new(ColumnCodecRegistry::with_builtins()),
    )
}

pub fn coalesce_run_into_with_codecs<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    limits: ColumnarLimits,
    sink: S,
    codecs: Arc<ColumnCodecRegistry>,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
    if runs.len() < 2 {
        return Err(StableError::new(
            "INVALID_COMPACTION",
            "coalescing requires at least two runs",
        ));
    }
    let output_level = runs
        .iter()
        .map(|run| run.level())
        .max()
        .expect("two inputs");
    merge_run_into(runs, output_level, limits, sink, codecs, None)
}

pub fn coalesce_run_into_with_codecs_and_memory<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    limits: ColumnarLimits,
    sink: S,
    codecs: Arc<ColumnCodecRegistry>,
    encode_memory: EncodeMemoryPool,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
    if runs.len() < 2 {
        return Err(StableError::new(
            "INVALID_COMPACTION",
            "coalescing requires at least two runs",
        ));
    }
    let output_level = runs
        .iter()
        .map(|run| run.level())
        .max()
        .expect("two inputs");
    merge_run_into(
        runs,
        output_level,
        limits,
        sink,
        codecs,
        Some(encode_memory),
    )
}

fn merge_run_into<S: Read + Write + Seek>(
    runs: &[&ImmutableRun],
    output_level: u8,
    limits: ColumnarLimits,
    sink: S,
    codecs: Arc<ColumnCodecRegistry>,
    encode_memory: Option<EncodeMemoryPool>,
) -> Result<(S, CompactionBuildStats, RunEncodeStats)> {
    let first = runs.first().expect("validated input count");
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
            .checked_add(run.encoded_len())
            .ok_or_else(|| StableError::new("DELTA_MERGE_LIMIT", "compaction byte count overflow"))
    })?;
    let coverage_start = first.coverage_start();
    let coverage_end = runs.last().expect("non-empty checked").coverage_end();
    let readers = runs.iter().map(|run| run.reader()).collect::<Vec<_>>();
    let mut cursor = PhysicalMergeCursor::new(&readers, Vec::new())?;
    let mut encoder = match encode_memory {
        Some(memory) => SortedRunEncoder::with_sink_and_codecs_and_memory(
            sink,
            coverage_start,
            coverage_end,
            output_level,
            limits,
            codecs,
            memory,
        )?,
        None => SortedRunEncoder::with_sink_and_codecs(
            sink,
            coverage_start,
            coverage_end,
            output_level,
            limits,
            codecs,
        )?,
    };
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
    let (sink, encoded) = encoder.finish_into()?;
    let output_bytes = encoded.encoded_bytes;
    Ok((
        sink,
        CompactionBuildStats {
            input_rows: expected_rows,
            input_bytes,
            output_rows,
            output_bytes,
            maximum_buffered_rows: encoded.maximum_buffered_rows,
            maximum_buffered_estimated_bytes: encoded.maximum_buffered_estimated_bytes,
            maximum_buffered_admitted_bytes: encoded.maximum_buffered_admitted_bytes,
            maximum_scratch_admitted_bytes: encoded.maximum_scratch_admitted_bytes,
        },
        encoded,
    ))
}
