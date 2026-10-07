use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_storage_columnar::{
    LazyPhysicalRow, LazyReadOperationObserver, LazyRowCursor, PhysicalRow, RowHeader,
    SegmentCursor, SegmentReader,
};
use cognivium_types::{CommitSeq, ResourceId};

use crate::DeltaCursor;
use crate::selection::{PhysicalInput, SelectedSegmentCursor};

#[derive(Debug)]
enum SourceCursor {
    Segment(Box<SegmentCursor>),
    Selected(Box<SelectedSegmentCursor>),
    Rows(std::vec::IntoIter<PhysicalRow>),
    Delta(DeltaCursor),
}

impl SourceCursor {
    fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        match self {
            Self::Segment(cursor) => cursor.next_row(),
            Self::Selected(cursor) => cursor.next_row(),
            Self::Rows(cursor) => Ok(cursor.next()),
            Self::Delta(cursor) => Ok(cursor.next().map(|row| (**row).clone())),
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

#[derive(Debug)]
pub struct PhysicalMergeCursor {
    sources: Vec<SourceCursor>,
    heap: BinaryHeap<HeapEntry>,
    previous: Option<(ResourceId, CommitSeq)>,
    upper_commit: Option<CommitSeq>,
    deadline: Option<Deadline>,
}

impl PhysicalMergeCursor {
    /// Preserve the original eager cursor for unselected inputs; selected inputs
    /// inspect row headers before allocating or decoding their payloads.
    pub fn with_inputs(inputs: &[PhysicalInput<'_>]) -> Result<Self> {
        let sources = inputs
            .iter()
            .map(|input| match &input.selection {
                Some(selection) => SourceCursor::Selected(Box::new(SelectedSegmentCursor::new(
                    input.reader,
                    selection.clone(),
                ))),
                None => SourceCursor::Segment(Box::new(input.reader.cursor())),
            })
            .collect();
        Self::from_cursors(sources, None, None)
    }

    pub fn new(readers: &[&SegmentReader], tail: Vec<PhysicalRow>) -> Result<Self> {
        Self::with_upper_commit(readers, tail, None)
    }

    pub fn through(
        readers: &[&SegmentReader],
        tail: Vec<PhysicalRow>,
        upper_commit: CommitSeq,
    ) -> Result<Self> {
        Self::with_upper_commit(readers, tail, Some(upper_commit))
    }

    pub(crate) fn through_with_deadline(
        readers: &[&SegmentReader],
        upper_commit: CommitSeq,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        check_deadline(deadline)?;
        let sources = readers
            .iter()
            .map(|reader| SourceCursor::Segment(Box::new(reader.cursor())))
            .collect();
        Self::from_cursors(sources, Some(upper_commit), deadline)
    }

    fn with_upper_commit(
        readers: &[&SegmentReader],
        tail: Vec<PhysicalRow>,
        upper_commit: Option<CommitSeq>,
    ) -> Result<Self> {
        verify_sorted(&tail)?;
        Self::from_tail(readers, SourceCursor::Rows(tail.into_iter()), upper_commit)
    }

    pub fn with_delta(readers: &[&SegmentReader], delta: DeltaCursor) -> Result<Self> {
        Self::from_tail(readers, SourceCursor::Delta(delta), None)
    }

    pub fn through_delta(
        readers: &[&SegmentReader],
        delta: DeltaCursor,
        upper_commit: CommitSeq,
    ) -> Result<Self> {
        Self::from_tail(readers, SourceCursor::Delta(delta), Some(upper_commit))
    }

    fn from_tail(
        readers: &[&SegmentReader],
        tail: SourceCursor,
        upper_commit: Option<CommitSeq>,
    ) -> Result<Self> {
        let mut sources = readers
            .iter()
            .map(|reader| SourceCursor::Segment(Box::new(reader.cursor())))
            .collect::<Vec<_>>();
        sources.push(tail);
        Self::from_cursors(sources, upper_commit, None)
    }

    fn from_cursors(
        sources: Vec<SourceCursor>,
        upper_commit: Option<CommitSeq>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        let mut cursor = Self {
            sources,
            heap: BinaryHeap::new(),
            previous: None,
            upper_commit,
            deadline,
        };
        for source in 0..cursor.sources.len() {
            check_deadline(deadline)?;
            if let Some(row) = cursor.sources[source].next_row()? {
                cursor.heap.push(HeapEntry { row, source });
            }
            check_deadline(deadline)?;
        }
        Ok(cursor)
    }

    pub fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        loop {
            check_deadline(self.deadline)?;
            let Some(entry) = self.heap.pop() else {
                return Ok(None);
            };
            if let Some(row) = self.sources[entry.source].next_row()? {
                self.heap.push(HeapEntry {
                    row,
                    source: entry.source,
                });
            }
            check_deadline(self.deadline)?;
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
            if self
                .upper_commit
                .is_none_or(|upper| entry.row.commit_seq <= upper)
            {
                return Ok(Some(entry.row));
            }
        }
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
    let mut cursor = PhysicalMergeCursor::new(readers, tail)?;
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
    let mut cursor = PhysicalMergeCursor::through(readers, tail, target)?;
    let mut rows = Vec::new();
    while let Some(row) = cursor.next_row()? {
        rows.push(row);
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

#[derive(Debug)]
enum LazySourceCursor {
    Segment(Box<LazyRowCursor>),
    Delta(DeltaCursor),
}

impl LazySourceCursor {
    fn next_row(&mut self) -> Result<Option<LazyPhysicalRow>> {
        match self {
            Self::Segment(cursor) => cursor.next_row(),
            Self::Delta(cursor) => Ok(cursor.next().map(LazyPhysicalRow::retained)),
        }
    }
}

#[derive(Debug)]
struct LazyHeapEntry {
    row: LazyPhysicalRow,
    source: usize,
}

impl PartialEq for LazyHeapEntry {
    fn eq(&self, other: &Self) -> bool {
        lazy_row_key(self.row.header()) == lazy_row_key(other.row.header())
            && self.source == other.source
    }
}

impl Eq for LazyHeapEntry {}

impl Ord for LazyHeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        lazy_row_key(other.row.header())
            .cmp(&lazy_row_key(self.row.header()))
            .then_with(|| other.source.cmp(&self.source))
    }
}

impl PartialOrd for LazyHeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug)]
pub(crate) struct LazyMergeCursor {
    sources: Vec<LazySourceCursor>,
    heap: BinaryHeap<LazyHeapEntry>,
    previous: Option<(ResourceId, CommitSeq)>,
    deadline: Option<Deadline>,
}

impl LazyMergeCursor {
    pub(crate) fn new_with_deadline(
        readers: &[&SegmentReader],
        tail: DeltaCursor,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        Self::new_with_lower(readers, tail, None, None, deadline)
    }

    pub(crate) fn from_lower_bound(
        readers: &[&SegmentReader],
        tail: DeltaCursor,
        lower: &ResourceId,
        operation: Option<&LazyReadOperationObserver>,
    ) -> Result<Self> {
        Self::new_with_lower(readers, tail, Some(lower), operation, None)
    }

    fn new_with_lower(
        readers: &[&SegmentReader],
        tail: DeltaCursor,
        lower: Option<&ResourceId>,
        operation: Option<&LazyReadOperationObserver>,
        deadline: Option<Deadline>,
    ) -> Result<Self> {
        check_deadline(deadline)?;
        let mut sources = readers
            .iter()
            .map(|reader| {
                LazySourceCursor::Segment(Box::new(match lower {
                    Some(lower) => match operation {
                        Some(operation) => {
                            reader.lazy_cursor_from_observed(lower, operation.clone())
                        }
                        None => reader.lazy_cursor_from(lower),
                    },
                    None => reader.lazy_cursor(),
                }))
            })
            .collect::<Vec<_>>();
        sources.push(LazySourceCursor::Delta(tail));
        let mut cursor = Self {
            sources,
            heap: BinaryHeap::new(),
            previous: None,
            deadline,
        };
        for source in 0..cursor.sources.len() {
            check_deadline(deadline)?;
            if let Some(row) = cursor.sources[source].next_row()? {
                cursor.heap.push(LazyHeapEntry { row, source });
            }
            check_deadline(deadline)?;
        }
        Ok(cursor)
    }

    pub(crate) fn next_row(&mut self) -> Result<Option<LazyPhysicalRow>> {
        check_deadline(self.deadline)?;
        let Some(entry) = self.heap.pop() else {
            return Ok(None);
        };
        if let Some(row) = self.sources[entry.source].next_row()? {
            self.heap.push(LazyHeapEntry {
                row,
                source: entry.source,
            });
        }
        check_deadline(self.deadline)?;
        let key = (
            entry.row.header().resource_id.clone(),
            entry.row.header().commit_seq,
        );
        if self.previous.as_ref() == Some(&key) {
            return Err(StableError::new(
                "DELTA_MERGE_CORRUPT",
                "MVCC key occurs in more than one lazy merge source",
            ));
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| previous > &key)
        {
            return Err(StableError::new(
                "DELTA_MERGE_CORRUPT",
                "lazy merge source order regressed",
            ));
        }
        self.previous = Some(key);
        Ok(Some(entry.row))
    }
}

fn lazy_row_key(row: &RowHeader) -> (&ResourceId, CommitSeq) {
    (&row.resource_id, row.commit_seq)
}

fn check_deadline(deadline: Option<Deadline>) -> Result<()> {
    deadline.map_or(Ok(()), |deadline| deadline.check())
}
