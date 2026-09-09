//! Reusable, header-first input selection for physically disjoint maintenance.
use std::sync::Arc;

use cognivium_common::Result;
use cognivium_storage_columnar::{LazyRowCursor, PhysicalRow, RowHeader, SegmentReader};

/// A caller-owned physical selection, not an authorization or coverage proof.
/// Callers must prove that excluded versions remain available or may be removed.
pub trait RowSelection: std::fmt::Debug + Send + Sync {
    fn includes(&self, header: &RowHeader) -> Result<bool>;
}

#[derive(Debug, Clone)]
pub struct PhysicalInput<'a> {
    pub reader: &'a SegmentReader,
    pub selection: Option<Arc<dyn RowSelection>>,
}

impl<'a> PhysicalInput<'a> {
    pub fn all(reader: &'a SegmentReader) -> Self {
        Self {
            reader,
            selection: None,
        }
    }
    pub fn selected(reader: &'a SegmentReader, selection: Arc<dyn RowSelection>) -> Self {
        Self {
            reader,
            selection: Some(selection),
        }
    }
}

#[derive(Debug)]
pub struct SelectedSegmentCursor {
    cursor: LazyRowCursor,
    selection: Arc<dyn RowSelection>,
}

impl SelectedSegmentCursor {
    pub fn new(reader: &SegmentReader, selection: Arc<dyn RowSelection>) -> Self {
        Self {
            cursor: reader.lazy_cursor(),
            selection,
        }
    }

    pub fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        while let Some(row) = self.cursor.next_row()? {
            if self.selection.includes(row.header())? {
                return row.materialize().map(Some);
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests;
