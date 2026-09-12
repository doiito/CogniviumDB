use std::collections::btree_map;

use cognivium_common::{Result, StableError};

use crate::model::{DocumentKey, VectorRecord};

/// A restartable source is represented by constructing a fresh cursor for each
/// pass. The cursor retains at most one current record, which lets both in-memory
/// maps and disk-backed merge readers feed the canonical data encoder.
pub(crate) trait OrderedRecordCursor {
    fn advance(&mut self) -> Result<bool>;

    fn current(&self) -> Result<(&DocumentKey, &VectorRecord)>;
}

#[derive(Debug)]
pub(crate) struct MapRecordCursor<'a> {
    records: btree_map::Iter<'a, DocumentKey, VectorRecord>,
    current: Option<(&'a DocumentKey, &'a VectorRecord)>,
}

impl<'a> MapRecordCursor<'a> {
    pub(crate) fn new(records: &'a std::collections::BTreeMap<DocumentKey, VectorRecord>) -> Self {
        Self {
            records: records.iter(),
            current: None,
        }
    }
}

impl OrderedRecordCursor for MapRecordCursor<'_> {
    fn advance(&mut self) -> Result<bool> {
        self.current = self.records.next();
        Ok(self.current.is_some())
    }

    fn current(&self) -> Result<(&DocumentKey, &VectorRecord)> {
        self.current.ok_or_else(|| {
            StableError::new(
                "PAGED_VECTOR_CURSOR_STATE",
                "ordered record cursor has no current record",
            )
        })
    }
}
