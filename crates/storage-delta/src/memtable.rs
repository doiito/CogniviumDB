use std::collections::{BTreeMap, BTreeSet};

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow};
use cognivium_types::{CommitSeq, ResourceId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaLimits {
    pub max_rows: usize,
    pub max_bytes: usize,
    pub columnar: ColumnarLimits,
}

impl Default for DeltaLimits {
    fn default() -> Self {
        Self {
            max_rows: 100_000,
            max_bytes: 512 * 1024 * 1024,
            columnar: ColumnarLimits::default(),
        }
    }
}

impl DeltaLimits {
    pub fn validate(&self) -> Result<()> {
        self.columnar.validate()?;
        if self.max_rows == 0 || self.max_bytes == 0 {
            return Err(StableError::new(
                "INVALID_DELTA_LIMITS",
                "delta memtable limits are invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct DeltaSnapshot {
    rows: BTreeMap<(ResourceId, CommitSeq), PhysicalRow>,
    logical_bytes: usize,
}

impl DeltaSnapshot {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub const fn logical_bytes(&self) -> usize {
        self.logical_bytes
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Option<&PhysicalRow> {
        self.rows
            .range((id.clone(), CommitSeq(0))..=(id.clone(), snapshot))
            .next_back()
            .map(|(_, row)| row)
    }

    pub fn visible_rows(&self, snapshot: CommitSeq) -> BTreeMap<ResourceId, PhysicalRow> {
        let mut visible = BTreeMap::new();
        for row in self.rows.values().filter(|row| row.commit_seq <= snapshot) {
            visible.insert(row.resource_id.clone(), row.clone());
        }
        visible
    }

    pub fn rows_through(&self, target: CommitSeq) -> Vec<PhysicalRow> {
        self.rows
            .values()
            .filter(|row| row.commit_seq <= target)
            .cloned()
            .collect()
    }

    pub fn all_rows(&self) -> Vec<PhysicalRow> {
        self.rows.values().cloned().collect()
    }
}

#[derive(Debug, Clone)]
pub struct DeltaMemTable {
    limits: DeltaLimits,
    rows: BTreeMap<(ResourceId, CommitSeq), PhysicalRow>,
    logical_bytes: usize,
}

impl DeltaMemTable {
    pub fn new(limits: DeltaLimits) -> Result<Self> {
        limits.validate()?;
        Ok(Self {
            limits,
            rows: BTreeMap::new(),
            logical_bytes: 0,
        })
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub const fn logical_bytes(&self) -> usize {
        self.logical_bytes
    }

    pub fn snapshot(&self) -> DeltaSnapshot {
        DeltaSnapshot {
            rows: self.rows.clone(),
            logical_bytes: self.logical_bytes,
        }
    }

    pub fn apply(&mut self, rows: &[PhysicalRow]) -> Result<()> {
        let mut keys = BTreeSet::new();
        let mut added_bytes = 0usize;
        for row in rows {
            self.limits.columnar.validate_row(row)?;
            let key = (row.resource_id.clone(), row.commit_seq);
            if self.rows.contains_key(&key) || !keys.insert(key) {
                return Err(StableError::new(
                    "DUPLICATE_DELTA_KEY",
                    "delta batch contains an existing MVCC key",
                ));
            }
            added_bytes = added_bytes
                .checked_add(logical_row_bytes(row)?)
                .ok_or_else(|| limit("delta byte count overflow"))?;
        }
        let final_rows = self
            .rows
            .len()
            .checked_add(rows.len())
            .ok_or_else(|| limit("delta row count overflow"))?;
        let final_bytes = self
            .logical_bytes
            .checked_add(added_bytes)
            .ok_or_else(|| limit("delta byte count overflow"))?;
        if final_rows > self.limits.max_rows || final_bytes > self.limits.max_bytes {
            return Err(StableError {
                code: "STORAGE_BACKPRESSURE".into(),
                message: "delta memtable reached its configured hard limit".into(),
                retryable: true,
            });
        }
        for row in rows {
            self.rows
                .insert((row.resource_id.clone(), row.commit_seq), row.clone());
        }
        self.logical_bytes = final_bytes;
        Ok(())
    }

    pub fn remove_through(&mut self, target: CommitSeq) -> Result<usize> {
        let keys = self
            .rows
            .iter()
            .filter(|(_, row)| row.commit_seq <= target)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        let removed = keys.len();
        let mut removed_bytes = 0usize;
        for key in keys {
            let row = self
                .rows
                .remove(&key)
                .ok_or_else(|| corrupt("delta key disappeared during removal"))?;
            removed_bytes = removed_bytes
                .checked_add(logical_row_bytes(&row)?)
                .ok_or_else(|| corrupt("removed delta byte count overflow"))?;
        }
        self.logical_bytes = self
            .logical_bytes
            .checked_sub(removed_bytes)
            .ok_or_else(|| corrupt("delta logical bytes underflow"))?;
        Ok(removed)
    }
}

fn logical_row_bytes(row: &PhysicalRow) -> Result<usize> {
    row.resource_id
        .as_str()
        .len()
        .checked_add(row.type_url.len())
        .and_then(|value| value.checked_add(row.payload.len()))
        .and_then(|value| value.checked_add(32))
        .ok_or_else(|| limit("delta row byte count overflow"))
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("DELTA_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("DELTA_LIMIT", message)
}
