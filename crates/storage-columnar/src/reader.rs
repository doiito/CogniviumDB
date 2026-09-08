use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::RwLock;

use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};

use crate::codec::{decode_group, encode, encode_sorted, parse};
use crate::model::{ColumnarLimits, GroupMetadata, PhysicalRow, RowOperation};

#[derive(Debug, Clone)]
pub struct SegmentReader {
    bytes: Arc<[u8]>,
    limits: ColumnarLimits,
    groups: Arc<[GroupMetadata]>,
    row_count: usize,
    min_commit: CommitSeq,
    max_commit: CommitSeq,
    decoded_groups: Arc<RwLock<BTreeMap<usize, Arc<[PhysicalRow]>>>>,
}

impl SegmentReader {
    pub fn build(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn build_sorted(rows: Vec<PhysicalRow>, limits: ColumnarLimits) -> Result<(Vec<u8>, Self)> {
        let bytes = encode_sorted(rows, &limits)?;
        let reader = Self::open(bytes.clone(), limits)?;
        Ok((bytes, reader))
    }

    pub fn open(bytes: Vec<u8>, limits: ColumnarLimits) -> Result<Self> {
        let parsed = parse(&bytes, &limits)?;
        Ok(Self {
            bytes: Arc::from(bytes),
            limits,
            groups: Arc::from(parsed.groups),
            row_count: parsed.row_count,
            min_commit: parsed.min_commit,
            max_commit: parsed.max_commit,
            decoded_groups: Arc::new(RwLock::new(BTreeMap::new())),
        })
    }

    pub const fn row_count(&self) -> usize {
        self.row_count
    }

    pub const fn min_commit(&self) -> CommitSeq {
        self.min_commit
    }

    pub const fn max_commit(&self) -> CommitSeq {
        self.max_commit
    }

    pub fn encoded_bytes(&self) -> Arc<[u8]> {
        self.bytes.clone()
    }

    pub fn verify(&self) -> Result<()> {
        parse(&self.bytes, &self.limits).map(|_| ())
    }

    pub fn all_rows(&self) -> Result<Vec<PhysicalRow>> {
        let mut rows = Vec::with_capacity(self.row_count);
        for group in self.groups.iter() {
            rows.extend(self.decode(group)?.iter().cloned());
        }
        Ok(rows)
    }

    pub fn cursor(&self) -> SegmentCursor {
        SegmentCursor {
            reader: self.clone(),
            group_index: 0,
            row_index: 0,
            rows: None,
        }
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Result<Option<PhysicalRow>> {
        let mut visible = None;
        for group in self.groups.iter().filter(|group| {
            group.min_id.as_str() <= id.as_str()
                && id.as_str() <= group.max_id.as_str()
                && group.min_commit <= snapshot
        }) {
            let rows = self.decode(group)?;
            let first = rows.partition_point(|row| row.resource_id.as_str() < id.as_str());
            let after =
                rows[first..].partition_point(|row| row.resource_id.as_str() == id.as_str());
            let matching = &rows[first..first + after];
            let visible_end = matching.partition_point(|row| row.commit_seq <= snapshot);
            if let Some(row) = matching.get(..visible_end).and_then(|rows| rows.last())
                && visible
                    .as_ref()
                    .is_none_or(|current: &PhysicalRow| current.commit_seq < row.commit_seq)
            {
                visible = Some(row.clone());
            }
        }
        Ok(visible)
    }

    pub fn visible_rows(&self, snapshot: CommitSeq) -> Result<Vec<PhysicalRow>> {
        let mut visible = BTreeMap::<ResourceId, PhysicalRow>::new();
        for group in self
            .groups
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            for row in self
                .decode(group)?
                .iter()
                .filter(|row| row.commit_seq <= snapshot)
            {
                visible.insert(row.resource_id.clone(), row.clone());
            }
        }
        Ok(visible.into_values().collect())
    }

    pub fn visible_puts_of_type(
        &self,
        type_url: &str,
        snapshot: CommitSeq,
    ) -> Result<Vec<PhysicalRow>> {
        Ok(self
            .visible_rows(snapshot)?
            .into_iter()
            .filter(|row| row.operation == RowOperation::Put && row.type_url == type_url)
            .collect())
    }

    fn decode(&self, group: &GroupMetadata) -> Result<Arc<[PhysicalRow]>> {
        if let Some(rows) = self
            .decoded_groups
            .read()
            .map_err(|_| lock_error())?
            .get(&group.first_row)
            .cloned()
        {
            return Ok(rows);
        }
        let block = &self.bytes[group.offset..group.offset + group.length];
        let decoded: Arc<[PhysicalRow]> = Arc::from(
            decode_group(block, &self.limits, group.offset, group.first_row)
                .map(|(_, rows)| rows)?,
        );
        let mut cache = self.decoded_groups.write().map_err(|_| lock_error())?;
        Ok(cache
            .entry(group.first_row)
            .or_insert_with(|| decoded.clone())
            .clone())
    }
}

#[derive(Debug)]
pub struct SegmentCursor {
    reader: SegmentReader,
    group_index: usize,
    row_index: usize,
    rows: Option<Arc<[PhysicalRow]>>,
}

impl SegmentCursor {
    pub fn next_row(&mut self) -> Result<Option<PhysicalRow>> {
        loop {
            if let Some(rows) = &self.rows
                && let Some(row) = rows.get(self.row_index)
            {
                self.row_index += 1;
                return Ok(Some(row.clone()));
            }
            let Some(group) = self.reader.groups.get(self.group_index) else {
                return Ok(None);
            };
            self.rows = Some(self.reader.decode(group)?);
            self.group_index += 1;
            self.row_index = 0;
        }
    }
}

fn lock_error() -> StableError {
    StableError::new("LOCK_POISONED", "columnar row-group cache lock poisoned")
}
