//! Provider adapter: immutable file pin, original budget, bounded owned pages.
use super::*;
use cognivium_common::{MemoryReservation, SharedMemoryBudget, SharedResourceBudget};
use cognivium_storage_api::{
    GovernedIdRangeCursor, GovernedIdRangePage, GovernedIdRangePageBuilder, GovernedIdRangeRequest,
};
use cognivium_storage_delta::{GovernedRangeMergeCursor, GovernedRangeMergeOptions};

struct Cursor {
    state: Option<State>,
    finished: bool,
}
struct State {
    merge: GovernedRangeMergeCursor,
    max_rows: usize,
    max_ids: usize,
    max_bytes: usize,
    max_payload_bytes: Option<usize>,
    work: SharedResourceBudget,
    memory: SharedMemoryBudget,
    observer: LazyReadOperationObserver,
    _files: Arc<FileReadView>,
    _frame: MemoryReservation,
}
impl std::fmt::Debug for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalGovernedRangeCursor")
            .finish_non_exhaustive()
    }
}

pub(super) fn frame_bytes(source_count: usize) -> Result<usize> {
    source_count
        .checked_mul(size_of::<&cognivium_storage_columnar::SegmentReader>())
        .and_then(|n| n.checked_add(size_of::<Cursor>() + size_of::<State>() + 4096))
        .ok_or_else(|| {
            StableError::new(
                "STORAGE_LIMIT",
                "owned range adapter allocation plan overflows",
            )
        })
}

pub(super) fn open(
    snapshot: &LocalSnapshot,
    request: &GovernedIdRangeRequest,
) -> Result<Box<dyn GovernedIdRangeCursor>> {
    if request.lower_inclusive >= request.upper_exclusive
        || request.after.as_ref().is_some_and(|after| {
            after < &request.lower_inclusive || after >= &request.upper_exclusive
        })
        || request.max_rows == 0
        || request.max_rows > snapshot.max_range_page_rows
        || request.max_scanned_ids == 0
        || request.max_scanned_ids > snapshot.max_range_page_rows
        || request.max_materialized_bytes == 0
        || request.max_materialized_bytes > snapshot.max_range_page_materialized_bytes
    {
        return Err(StableError::new(
            "INVALID_RANGE_PAGE",
            "owned range bounds or page limits are invalid",
        ));
    }
    if !request.work.shares_parent_memory(&request.memory) {
        return Err(StableError::new(
            "CURSOR_BUDGET_CONTRACT",
            "owned range must retain the original work and memory account",
        ));
    }
    request.work.with_budget(|budget| budget.check_deadline())?;
    let count = snapshot
        .files
        .bases
        .len()
        .checked_add(snapshot.files.runs.len())
        .ok_or_else(|| StableError::new("STORAGE_LIMIT", "owned range source count overflows"))?;
    let frame = request.memory.reserve(frame_bytes(count)?)?;
    let mut readers = Vec::new();
    readers
        .try_reserve_exact(count)
        .map_err(|_| StableError::new("STORAGE_LIMIT", "owned range source allocation failed"))?;
    readers.extend(snapshot.files.bases.iter().map(Arc::as_ref));
    readers.extend(snapshot.files.runs.iter().map(|run| run.reader()));
    let observer =
        LazyReadOperationObserver::with_source(request.observer.clone().unwrap_or_default());
    let merge = GovernedRangeMergeCursor::new(
        &readers,
        &snapshot.delta,
        GovernedRangeMergeOptions {
            lower: &request.lower_inclusive,
            upper: &request.upper_exclusive,
            after: request.after.as_ref(),
            snapshot: snapshot.seq,
            work: request.work.clone(),
            memory: request.memory.clone(),
            observer: Some(observer.clone()),
        },
    )?;
    request.work.with_budget(|budget| budget.check_deadline())?;
    Ok(Box::new(Cursor {
        state: Some(State {
            merge,
            max_rows: request.max_rows.min(request.max_scanned_ids),
            max_ids: request.max_scanned_ids,
            max_bytes: request.max_materialized_bytes,
            max_payload_bytes: request.max_row_payload_bytes,
            work: request.work.clone(),
            memory: request.memory.clone(),
            observer,
            _files: snapshot.files.clone(),
            _frame: frame,
        }),
        finished: false,
    }))
}

impl GovernedIdRangeCursor for Cursor {
    fn next_page(&mut self) -> Result<Option<GovernedIdRangePage>> {
        if self.finished {
            return Ok(None);
        }
        let mut state = self.state.take().ok_or_else(|| {
            StableError::new("CURSOR_FENCED", "owned range is closed after failure")
        })?;
        let (page, eof) = state.next_page()?;
        if eof {
            self.finished = true;
        } else {
            self.state = Some(state);
        }
        Ok(page)
    }
}
impl State {
    fn check(&self) -> Result<()> {
        self.work.with_budget(|budget| budget.check_deadline())
    }
    fn next_page(&mut self) -> Result<(Option<GovernedIdRangePage>, bool)> {
        self.check()?;
        if self.merge.is_exhausted() {
            return Ok((None, true));
        }
        let mut page = GovernedIdRangePageBuilder::new(&self.memory, self.max_rows)?;
        let mut processed = 0;
        let mut bytes = 0usize;
        let mut eof = false;
        while processed < self.max_ids && page.row_count() < self.max_rows {
            let Some(step) = self.merge.next_id()? else {
                eof = true;
                break;
            };
            processed += 1;
            if let Some(row) = step.winner() {
                if self
                    .max_payload_bytes
                    .is_some_and(|maximum| row.payload_len() > maximum)
                {
                    return Err(StableError::new(
                        "STORAGE_LIMIT",
                        "owned range winning row exceeds caller payload byte limit",
                    ));
                }
                bytes = bytes
                    .checked_add(row.estimated_materialized_bytes()?)
                    .filter(|n| *n <= self.max_bytes)
                    .ok_or_else(|| {
                        StableError::new(
                            "STORAGE_LIMIT",
                            "owned range page exceeds materialized byte limit",
                        )
                    })?;
                let value = row.materialize_with(|row| SnapshotRow {
                    resource_id: row.resource_id,
                    commit_seq: row.commit_seq,
                    type_url: row.type_url,
                    schema_version: row.schema_version,
                    payload: row.payload,
                })?;
                if row.is_delta() {
                    self.observer.record_resident(value.payload.len());
                }
                page.push(value)?;
            }
        }
        self.check()?;
        if processed == 0 {
            return Ok((None, true));
        }
        Ok((
            Some(page.finish(processed, storage_read_receipt(self.observer.receipt()))?),
            eof || self.merge.is_exhausted(),
        ))
    }
}

#[cfg(test)]
mod tests;
