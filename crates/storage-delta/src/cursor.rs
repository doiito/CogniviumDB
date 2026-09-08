use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{PhysicalRow, SegmentCursor, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

enum SourceCursor {
    Segment(SegmentCursor),
    Rows(std::vec::IntoIter<PhysicalRow>),
}

impl SourceCursor {
    fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        match self {
            Self::Segment(cursor) => cursor.next_row(),
            Self::Rows(cursor) => Ok(cursor.next()),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct HeapEntry {
    row: PhysicalRow,
    source: usize,
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        row_key(&other.row)
            .cmp(&row_key(&self.row))
            .then_with(|| other.source.cmp(&self.source))
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(crate) struct KWayCursor {
    sources: Vec<SourceCursor>,
    heap: BinaryHeap<HeapEntry>,
    previous: Option<(ResourceId, CommitSeq)>,
}

impl KWayCursor {
    pub(crate) fn new(readers: &[&SegmentReader], tail: Vec<PhysicalRow>) -> Result<Self> {
        let mut sources = readers
            .iter()
            .map(|reader| SourceCursor::Segment(reader.cursor()))
            .collect::<Vec<_>>();
        if !tail.is_empty() {
            verify_sorted(&tail)?;
            sources.push(SourceCursor::Rows(tail.into_iter()));
        }
        let mut cursor = Self {
            sources,
            heap: BinaryHeap::new(),
            previous: None,
        };
        for source in 0..cursor.sources.len() {
            if let Some(row) = cursor.sources[source].next_row()? {
                cursor.heap.push(HeapEntry { row, source });
            }
        }
        Ok(cursor)
    }

    pub(crate) fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        let Some(entry) = self.heap.pop() else {
            return Ok(None);
        };
        if let Some(row) = self.sources[entry.source].next_row()? {
            self.heap.push(HeapEntry {
                row,
                source: entry.source,
            });
        }
        let key = (entry.row.resource_id.clone(), entry.row.commit_seq);
        if self.previous.as_ref() == Some(&key) {
            return Err(StableError::new(
                "DELTA_MERGE_CORRUPT",
                "MVCC key occurs in more than one merge source",
            ));
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous > &key)
        {
            return Err(StableError::new(
                "DELTA_MERGE_CORRUPT",
                "merge source order regressed",
            ));
        }
        self.previous = Some(key);
        Ok(Some(entry.row))
    }
}

pub fn merge_physical_rows(
    readers: &[&SegmentReader],
    tail: Vec<PhysicalRow>,
) -> Result<Vec<PhysicalRow>> {
    let capacity = readers
        .iter()
        .try_fold(tail.len(), |rows, reader| {
            rows.checked_add(reader.row_count())
        })
        .ok_or_else(|| StableError::new("DELTA_MERGE_LIMIT", "merge row count overflow"))?;
    let mut cursor = KWayCursor::new(readers, tail)?;
    let mut rows = Vec::with_capacity(capacity);
    while let Some(row) = cursor.next_row()? {
        rows.push(row);
    }
    Ok(rows)
}

pub fn merge_physical_rows_through(
    readers: &[&SegmentReader],
    tail: Vec<PhysicalRow>,
    target: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    let mut cursor = KWayCursor::new(readers, tail)?;
    let mut rows = Vec::new();
    while let Some(row) = cursor.next_row()? {
        if row.commit_seq <= target {
            rows.push(row);
        }
    }
    Ok(rows)
}

pub fn rows_after(reader: &SegmentReader, target: CommitSeq) -> Result<Vec<PhysicalRow>> {
    let mut cursor = reader.cursor();
    let mut rows = Vec::new();
    while let Some(row) = cursor.next_row()? {
        if row.commit_seq > target {
            rows.push(row);
        }
    }
    Ok(rows)
}

fn verify_sorted(rows: &[PhysicalRow]) -> Result<()> {
    if rows
        .windows(2)
        .any(|pair| row_key(&pair[0]) >= row_key(&pair[1]))
    {
        return Err(StableError::new(
            "DELTA_MERGE_CORRUPT",
            "in-memory merge source is not strictly ordered",
        ));
    }
    Ok(())
}

fn row_key(row: &PhysicalRow) -> (&ResourceId, CommitSeq) {
    (&row.resource_id, row.commit_seq)
}
