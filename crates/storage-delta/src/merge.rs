use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{LazyPhysicalRow, PhysicalRow, RowOperation, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

use crate::DeltaSnapshot;
use crate::cursor::{LazyMergeCursor, PhysicalMergeCursor};

pub fn visible_row(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    visible_row_sources(base, &[], delta, id, snapshot)
}

pub fn visible_row_sources(
    base: Option<&SegmentReader>,
    runs: &[&SegmentReader],
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let readers = readers(base, runs);
    visible_row_readers(&readers, delta, id, snapshot)
}

pub fn visible_row_readers(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let mut visible = None;
    for reader in readers {
        merge_candidate(&mut visible, reader.visible(id, snapshot)?)?;
    }
    merge_candidate(&mut visible, delta.visible(id, snapshot).cloned())?;
    Ok(visible)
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
    let mut cursor = PhysicalMergeCursor::new(readers, delta.all_rows())?;
    let mut output = Vec::new();
    let mut current_id = None;
    let mut visible = None;
    while let Some(row) = cursor.next_row()? {
        if current_id.as_ref().is_some_and(|id| id != &row.resource_id)
            && let Some(row) = visible.take()
        {
            output.push(row);
        }
        if current_id.as_ref() != Some(&row.resource_id) {
            current_id = Some(row.resource_id.clone());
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
    visit_visible_puts_of_type_sources(
        base,
        runs,
        delta,
        type_url,
        snapshot,
        batch_rows,
        &mut |batch| {
            output.extend_from_slice(batch);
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
    if can_stream_unique_type(readers, delta, type_url, snapshot) {
        return visit_unique_type_rows(readers, snapshot, batch_rows, visitor);
    }
    let mut cursor = LazyMergeCursor::new(readers, delta.all_rows())?;
    let mut batch = Vec::with_capacity(batch_rows.min(65_536));
    let mut current_id = None;
    let mut visible = None;
    while let Some(row) = cursor.next_row()? {
        if current_id
            .as_ref()
            .is_some_and(|id| id != &row.header().resource_id)
            && emit_visible(&mut visible, type_url, batch_rows, &mut batch, visitor)?
        {
            return Ok(());
        }
        if current_id.as_ref() != Some(&row.header().resource_id) {
            current_id = Some(row.header().resource_id.clone());
        }
        if row.header().commit_seq <= snapshot {
            visible = Some(row);
        }
    }
    if emit_visible(&mut visible, type_url, batch_rows, &mut batch, visitor)? {
        return Ok(());
    }
    if !batch.is_empty() {
        let materialized = LazyPhysicalRow::materialize_batch(batch)?;
        let _ = visitor(&materialized)?;
    }
    Ok(())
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
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> Result<bool>,
) -> Result<()> {
    let mut cursor = PhysicalMergeCursor::through(readers, Vec::new(), snapshot)?;
    let mut batch = Vec::with_capacity(batch_rows.min(65_536));
    while let Some(row) = cursor.next_row()? {
        batch.push(row);
        if batch.len() == batch_rows {
            if !visitor(&batch)? {
                return Ok(());
            }
            batch.clear();
        }
    }
    if !batch.is_empty() {
        let _ = visitor(&batch)?;
    }
    Ok(())
}

fn readers<'a>(
    base: Option<&'a SegmentReader>,
    runs: &[&'a SegmentReader],
) -> Vec<&'a SegmentReader> {
    base.into_iter().chain(runs.iter().copied()).collect()
}

fn merge_candidate(
    visible: &mut Option<PhysicalRow>,
    candidate: Option<PhysicalRow>,
) -> Result<()> {
    let Some(candidate) = candidate else {
        return Ok(());
    };
    match visible {
        Some(current) if current.commit_seq == candidate.commit_seq => Err(StableError::new(
            "DELTA_MERGE_CORRUPT",
            "MVCC key occurs in more than one point source",
        )),
        Some(current) if current.commit_seq > candidate.commit_seq => Ok(()),
        _ => {
            *visible = Some(candidate);
            Ok(())
        }
    }
}

fn emit_visible(
    visible: &mut Option<LazyPhysicalRow>,
    type_url: &str,
    batch_rows: usize,
    batch: &mut Vec<LazyPhysicalRow>,
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> Result<bool>,
) -> Result<bool> {
    if let Some(row) = visible.take()
        && row.header().operation == RowOperation::Put
        && row.header().type_url == type_url
    {
        batch.push(row);
        if batch.len() == batch_rows {
            let materialized = LazyPhysicalRow::materialize_batch(std::mem::take(batch))?;
            let keep_going = visitor(&materialized)?;
            return Ok(!keep_going);
        }
    }
    Ok(false)
}
