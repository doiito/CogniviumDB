use crate::{
    LocalStorage, LocalStorageConfig, manifest::CoverageMap, read_view::FileReadView,
    source_policy::backpressure,
};
use cognivium_common::{Result, StableError, range_watermark::KeyRange};
use cognivium_storage_api::RangeCheckpointStats;
use cognivium_storage_columnar::{RowHeader, SegmentReader};
use cognivium_storage_delta::RowSelection;
use cognivium_types::{CommitSeq, ResourceId};
use std::sync::Arc;

#[derive(Debug)]
pub(super) struct MovedRows {
    pub range: KeyRange<ResourceId>,
    pub target: CommitSeq,
}
impl MovedRows {
    pub fn contains(&self, row: &RowHeader) -> bool {
        self.range.contains(&row.resource_id) && row.commit_seq <= self.target
    }
}
impl RowSelection for MovedRows {
    fn includes(&self, row: &RowHeader) -> Result<bool> {
        Ok(self.contains(row))
    }
}

#[derive(Debug)]
pub(super) struct ResidualRows(pub Arc<MovedRows>);
impl RowSelection for ResidualRows {
    fn includes(&self, row: &RowHeader) -> Result<bool> {
        Ok(!self.0.contains(row))
    }
}

pub(super) struct RangePlan {
    pub previous: Arc<FileReadView>,
    pub head: CommitSeq,
    pub coverage: CoverageMap,
    pub selected: Arc<MovedRows>,
    pub bases: Vec<usize>,
    /// Index and independently counted moved versions for every rewritten Run.
    pub runs: Vec<(usize, usize)>,
    pub stats: RangeCheckpointStats,
}

impl RangePlan {
    pub fn new(
        storage: &LocalStorage,
        range: KeyRange<ResourceId>,
        target: CommitSeq,
    ) -> Result<Self> {
        let (previous, head) = {
            let state = storage.read_state()?;
            (state.file_view.clone(), state.head)
        };
        if target > previous.manifest.durable_delta_watermark {
            return Err(StableError::new(
                "SNAPSHOT_NOT_DURABLE",
                "range rewrite requires a complete durable file prefix",
            ));
        }
        let coverage = advance(&previous.coverage, &range, target)?;
        let unchanged = coverage.agrees_on(&previous.coverage, &range);
        let selected = Arc::new(MovedRows { range, target });
        let mut candidates = Vec::new();
        let mut stats = RangeCheckpointStats::default();
        if !unchanged {
            for (index, run) in previous.runs.iter().enumerate() {
                if run.row_count() > 0
                    && run.min_commit() <= target
                    && intersects(run.reader(), &selected.range)
                {
                    add_input(
                        &mut stats,
                        run.encoded_len(),
                        run.row_count(),
                        &storage.config,
                    )?;
                    candidates.push(index);
                }
            }
        }
        let mut runs = Vec::new();
        for index in candidates {
            let mut cursor = previous.runs[index].reader().lazy_cursor();
            let mut moved = 0usize;
            while let Some(row) = cursor.next_row()? {
                if selected.contains(row.header()) {
                    moved = moved
                        .checked_add(1)
                        .ok_or_else(|| backpressure("range moved-row count overflow"))?;
                }
            }
            if moved > 0 {
                stats.moved_rows = stats
                    .moved_rows
                    .checked_add(moved)
                    .ok_or_else(|| backpressure("range moved-row count overflow"))?;
                runs.push((index, moved));
            }
        }
        let mut bases = Vec::new();
        if stats.moved_rows > 0 {
            for (index, base) in previous.bases.iter().enumerate() {
                if base.row_count() == 0 || intersects(base, &selected.range) {
                    add_input(
                        &mut stats,
                        base.encoded_len(),
                        base.row_count(),
                        &storage.config,
                    )?;
                    bases.push(index);
                }
            }
        }
        stats.rewritten_bases = bases.len();
        stats.reused_bases = previous.bases.len() - bases.len();
        stats.rewritten_runs = runs.len();
        stats.reused_runs = previous.runs.len() - runs.len();
        Ok(Self {
            previous,
            head,
            coverage,
            selected,
            bases,
            runs,
            stats,
        })
    }
}

pub(super) fn advance(
    coverage: &CoverageMap,
    range: &KeyRange<ResourceId>,
    target: CommitSeq,
) -> Result<CoverageMap> {
    coverage.advance(range, target).map_err(|error| {
        if error.code == "RANGE_WATERMARK_REGRESSION" {
            StableError::new(
                "CHECKPOINT_REGRESSION",
                "range target is older than an intersecting Base watermark",
            )
        } else {
            backpressure("range watermark partition limit prevents checkpoint")
        }
    })
}

fn intersects(reader: &SegmentReader, range: &KeyRange<ResourceId>) -> bool {
    reader.resource_range().is_some_and(|(min, max)| {
        range.start().is_none_or(|start| max >= start.as_str())
            && range.end().is_none_or(|end| min < end.as_str())
    })
}

fn add_input(
    stats: &mut RangeCheckpointStats,
    bytes: usize,
    rows: usize,
    config: &LocalStorageConfig,
) -> Result<()> {
    stats.candidate_input_files = stats
        .candidate_input_files
        .checked_add(1)
        .ok_or_else(|| backpressure("range input count overflow"))?;
    stats.candidate_input_bytes = stats
        .candidate_input_bytes
        .checked_add(bytes)
        .ok_or_else(|| backpressure("range input bytes overflow"))?;
    stats.candidate_input_rows = stats
        .candidate_input_rows
        .checked_add(rows)
        .ok_or_else(|| backpressure("range input rows overflow"))?;
    if stats.candidate_input_files > config.max_range_checkpoint_input_files
        || stats.candidate_input_bytes > config.max_range_checkpoint_input_bytes
        || stats.candidate_input_rows > config.max_range_checkpoint_input_rows
    {
        return Err(backpressure("range checkpoint input budget exceeded"));
    }
    Ok(())
}
