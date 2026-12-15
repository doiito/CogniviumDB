use cognivium_common::{Deadline, Result, StableError};
use cognivium_storage_columnar::{
    LazyPhysicalRow, LazyReadOperationObserver, PhysicalRow, RowOperation, SegmentReader,
};
use cognivium_types::CommitSeq;
use cognivium_types::ResourceId;

use crate::DeltaSnapshot;
use crate::cursor::{LazyMergeCursor, PhysicalMergeCursor};

mod type_scan_budget;
pub use type_scan_budget::TypeScanBudget;

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    deadline.map_or(Ok(()), |deadline| deadline.check())
}

pub fn visible_rows(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    visible_rows_sources(base, &[], delta, snapshot)
}

pub fn visible_rows_sources(
    base: Option<&SegmentReader>,
    runs: &[&SegmentReader],
    delta: &DeltaSnapshot,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    let readers = readers(base, runs);
    visible_rows_readers(&readers, delta, snapshot)
}

pub fn visible_rows_readers(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    let mut cursor = PhysicalMergeCursor::with_delta(readers, delta.cursor())?;
    let mut output = Vec::new();
    // Only a pending winner needs a key boundary. Flush it before checking
    // the incoming commit, even if the new key has only future versions.
    let mut visible: Option<PhysicalRow> = None;
    while let Some(row) = cursor.next_row()? {
        if visible
            .as_ref()
            .is_some_and(|winner| winner.resource_id != row.resource_id)
            && let Some(row) = visible.take()
        {
            output.push(row);
        }
        if row.commit_seq <= snapshot {
            visible = Some(row);
        }
    }
    if let Some(row) = visible {
        output.push(row);
    }
    Ok(output)
}

pub fn visible_puts_of_type(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    visible_puts_of_type_sources(base, &[], delta, type_url, snapshot)
}

pub fn visible_puts_of_type_sources(
    base: Option<&SegmentReader>,
    runs: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    let mut output = Vec::new();
    let batch_rows = base
        .into_iter()
        .chain(runs.iter().copied())
        .map(SegmentReader::max_lazy_materializations_per_batch)
        .min()
        .unwrap_or(65_536);
    drain_visible_puts_of_type_readers_with_budget(
        &readers(base, runs),
        delta,
        type_url,
        snapshot,
        batch_rows,
        None,
        &mut |batch| {
            output.extend(batch);
            Ok(true)
        },
    )?;
    Ok(output)
}

pub fn visit_visible_puts_of_type_sources(
    base: Option<&SegmentReader>,
    runs: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
    batch_rows: usize,
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> Result<bool>,
) -> Result<()> {
    let readers = readers(base, runs);
    visit_visible_puts_of_type_readers(&readers, delta, type_url, snapshot, batch_rows, visitor)
}

pub fn visit_visible_puts_of_type_readers(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
    batch_rows: usize,
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> Result<bool>,
) -> Result<()> {
    visit_visible_puts_of_type_readers_with_budget(
        readers, delta, type_url, snapshot, batch_rows, None, visitor,
    )
}

pub fn visit_visible_puts_of_type_readers_with_budget(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
    batch_rows: usize,
    budget: Option<TypeScanBudget<'_>>,
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> Result<bool>,
) -> Result<()> {
    drain_visible_puts_of_type_readers_with_budget(
        readers,
        delta,
        type_url,
        snapshot,
        batch_rows,
        budget,
        &mut |batch| visitor(batch.as_slice()),
    )
}

/// Delivers owned visible puts in ID order, reusing the backing batch where possible.
/// Returning true advances to the next batch, even when some rows were left
/// unconsumed. Returning false stops the scan. Admission covers the full input.
pub fn drain_visible_puts_of_type_readers_with_budget(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
    batch_rows: usize,
    budget: Option<TypeScanBudget<'_>>,
    visitor: &mut dyn FnMut(std::vec::Drain<'_, PhysicalRow>) -> Result<bool>,
) -> Result<()> {
    if type_url.trim().is_empty()
        || batch_rows == 0
        || readers
            .iter()
            .any(|reader| batch_rows > reader.max_lazy_materializations_per_batch())
    {
        return Err(StableError::new(
            "INVALID_DELTA_SCAN",
            "type URL and a batch size within lazy materialization limits are required",
        ));
    }
    if let Some(budget) = budget {
        budget.admit(readers, delta)?;
    }
    let deadline = budget.map(|budget| budget.deadline);
    if can_stream_unique_type(readers, delta, type_url, snapshot) {
        return visit_unique_type_rows(readers, snapshot, batch_rows, deadline, visitor);
    }
    let mut cursor = LazyMergeCursor::new_with_deadline(readers, delta.cursor(), deadline)?;
    let mut batch = Vec::with_capacity(batch_rows.min(65_536));
    let mut visible: Option<LazyPhysicalRow> = None;
    while let Some(row) = cursor.next_row()? {
        if visible
            .as_ref()
            .is_some_and(|winner| winner.header().resource_id != row.header().resource_id)
            && emit_visible(
                &mut visible,
                type_url,
                batch_rows,
                &mut batch,
                deadline,
                visitor,
            )?
        {
            return Ok(());
        }
        if row.header().commit_seq <= snapshot {
            visible = Some(row);
        }
    }
    if emit_visible(
        &mut visible,
        type_url,
        batch_rows,
        &mut batch,
        deadline,
        visitor,
    )? {
        return Ok(());
    }
    if !batch.is_empty() {
        check_deadline(deadline)?;
        let mut materialized = LazyPhysicalRow::materialize_batch(batch)?;
        check_deadline(deadline)?;
        let _ = visitor(materialized.drain(..))?;
    }
    check_deadline(deadline)
}

#[derive(Debug, Clone, Copy)]
pub struct RangeScanOptions<'a> {
    pub lower: &'a ResourceId,
    pub upper: &'a ResourceId,
    pub after: Option<&'a ResourceId>,
    pub snapshot: CommitSeq,
    pub max_rows: usize,
    pub max_materialized_bytes: usize,
    pub deadline: Option<Deadline>,
    pub observer: Option<&'a LazyReadOperationObserver>,
}

pub fn visit_visible_puts_in_range_readers(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    options: RangeScanOptions<'_>,
    visitor: &mut dyn FnMut(Vec<PhysicalRow>) -> Result<bool>,
) -> Result<()> {
    if options.lower >= options.upper
        || options.max_rows == 0
        || options.max_materialized_bytes == 0
        || options
            .after
            .is_some_and(|after| after < options.lower || after >= options.upper)
        || readers
            .iter()
            .any(|reader| options.max_rows > reader.max_lazy_materializations_per_batch())
    {
        return Err(StableError::new(
            "INVALID_DELTA_RANGE_SCAN",
            "range, cursor, and batch size must be valid and bounded",
        ));
    }
    if let Some(deadline) = options.deadline {
        deadline.check()?;
    }
    let start = options.after.unwrap_or(options.lower);
    let mut cursor = LazyMergeCursor::from_lower_bound(
        readers,
        delta.cursor_from(start),
        start,
        options.observer,
    )?;
    let mut output = RangeBatch::new(
        options.after,
        options.max_rows,
        options.max_materialized_bytes,
        options.deadline,
        visitor,
    );
    let mut visible: Option<LazyPhysicalRow> = None;
    while let Some(row) = cursor.next_row()? {
        if let Some(deadline) = options.deadline {
            deadline.check()?;
        }
        if row.header().resource_id >= *options.upper {
            break;
        }
        if visible
            .as_ref()
            .is_some_and(|winner| winner.header().resource_id != row.header().resource_id)
            && output.emit(&mut visible)?
        {
            return Ok(());
        }
        if row.header().commit_seq <= options.snapshot {
            visible = Some(row);
        }
    }
    if output.emit(&mut visible)? {
        return Ok(());
    }
    output.finish()
}

fn can_stream_unique_type(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
) -> bool {
    if !delta.is_empty()
        || readers
            .iter()
            .any(|reader| !reader.is_unique_put_type_through(type_url, snapshot))
    {
        return false;
    }
    let mut ranges = readers
        .iter()
        .filter_map(|reader| reader.resource_range())
        .collect::<Vec<_>>();
    ranges.sort_unstable();
    ranges.windows(2).all(|pair| pair[0].1 < pair[1].0)
}

fn visit_unique_type_rows(
    readers: &[&SegmentReader],
    snapshot: CommitSeq,
    batch_rows: usize,
    deadline: Option<Deadline>,
    visitor: &mut dyn FnMut(std::vec::Drain<'_, PhysicalRow>) -> Result<bool>,
) -> Result<()> {
    let mut cursor = PhysicalMergeCursor::through_with_deadline(readers, snapshot, deadline)?;
    let mut batch = Vec::with_capacity(batch_rows.min(65_536));
    while let Some(row) = cursor.next_row()? {
        batch.push(row);
        if batch.len() == batch_rows {
            let continuing = visitor(batch.drain(..))?;
            check_deadline(deadline)?;
            if !continuing {
                return Ok(());
            }
        }
    }
    if !batch.is_empty() {
        let _ = visitor(batch.drain(..))?;
    }
    check_deadline(deadline)
}

fn readers<'a>(
    base: Option<&'a SegmentReader>,
    runs: &[&'a SegmentReader],
) -> Vec<&'a SegmentReader> {
    base.into_iter().chain(runs.iter().copied()).collect()
}

fn emit_visible(
    visible: &mut Option<LazyPhysicalRow>,
    type_url: &str,
    batch_rows: usize,
    batch: &mut Vec<LazyPhysicalRow>,
    deadline: Option<Deadline>,
    visitor: &mut dyn FnMut(std::vec::Drain<'_, PhysicalRow>) -> Result<bool>,
) -> Result<bool> {
    if let Some(row) = visible.take()
        && row.header().operation == RowOperation::Put
        && row.header().type_url == type_url
    {
        batch.push(row);
        if batch.len() == batch_rows {
            check_deadline(deadline)?;
            let mut materialized = LazyPhysicalRow::materialize_batch(std::mem::take(batch))?;
            check_deadline(deadline)?;
            let keep_going = visitor(materialized.drain(..))?;
            check_deadline(deadline)?;
            return Ok(!keep_going);
        }
    }
    Ok(false)
}

struct RangeBatch<'a> {
    after: Option<&'a ResourceId>,
    max_rows: usize,
    max_materialized_bytes: usize,
    materialized_bytes: usize,
    deadline: Option<Deadline>,
    rows: Vec<LazyPhysicalRow>,
    visitor: &'a mut dyn FnMut(Vec<PhysicalRow>) -> Result<bool>,
}

impl<'a> RangeBatch<'a> {
    fn new(
        after: Option<&'a ResourceId>,
        max_rows: usize,
        max_materialized_bytes: usize,
        deadline: Option<Deadline>,
        visitor: &'a mut dyn FnMut(Vec<PhysicalRow>) -> Result<bool>,
    ) -> Self {
        Self {
            after,
            max_rows,
            max_materialized_bytes,
            materialized_bytes: 0,
            deadline,
            rows: Vec::with_capacity(max_rows.min(65_536)),
            visitor,
        }
    }

    fn emit(&mut self, visible: &mut Option<LazyPhysicalRow>) -> Result<bool> {
        if let Some(row) = visible.take()
            && row.header().operation == RowOperation::Put
            && self
                .after
                .is_none_or(|after| row.header().resource_id > *after)
        {
            self.materialized_bytes = self
                .materialized_bytes
                .checked_add(row.estimated_materialized_bytes()?)
                .ok_or_else(|| range_limit("range page materialized size overflow"))?;
            if self.materialized_bytes > self.max_materialized_bytes {
                return Err(range_limit(
                    "range page exceeds configured materialized byte limit",
                ));
            }
            self.rows.push(row);
            if self.rows.len() == self.max_rows {
                return self.visit();
            }
        }
        Ok(false)
    }

    fn finish(mut self) -> Result<()> {
        if !self.rows.is_empty() {
            let _ = self.visit()?;
        }
        Ok(())
    }

    fn visit(&mut self) -> Result<bool> {
        let materialized = materialize_range_batch(
            std::mem::take(&mut self.rows),
            self.max_materialized_bytes,
            self.deadline,
        )?;
        Ok(!(self.visitor)(materialized)?)
    }
}

fn materialize_range_batch(
    rows: Vec<LazyPhysicalRow>,
    max_materialized_bytes: usize,
    deadline: Option<Deadline>,
) -> Result<Vec<PhysicalRow>> {
    LazyPhysicalRow::materialize_optional_batch(
        rows.into_iter().map(Some).collect(),
        max_materialized_bytes,
        deadline,
    )?
    .into_iter()
    .map(|row| row.ok_or_else(|| range_limit("range materialization lost a row")))
    .collect()
}

fn range_limit(message: impl Into<String>) -> StableError {
    StableError {
        code: "STORAGE_LIMIT".into(),
        message: message.into(),
        retryable: true,
    }
}
