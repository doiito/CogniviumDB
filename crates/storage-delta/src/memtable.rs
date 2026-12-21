use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use cognivium_common::{MemoryUsage, Result, Retained, SharedMemoryBudget, StableError};
use cognivium_persistent_map::{Cursor, Entry, PersistentMap};
use cognivium_storage_columnar::{ColumnarLimits, PhysicalRow, TypePresence};
use cognivium_types::{CommitSeq, ResourceId};

type Key = (ResourceId, CommitSeq);
pub type SharedDeltaRow = Arc<Retained<PhysicalRow>>;
type Rows = PersistentMap<Key, SharedDeltaRow>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaLimits {
    pub max_rows: usize,
    pub max_bytes: usize,
    /// Shared by live roots, old snapshots and deferred row handles.
    pub max_retained_bytes: usize,
    pub columnar: ColumnarLimits,
}

impl Default for DeltaLimits {
    fn default() -> Self {
        Self {
            max_rows: 100_000,
            max_bytes: 512 * 1024 * 1024,
            max_retained_bytes: 1024 * 1024 * 1024,
            columnar: ColumnarLimits::default(),
        }
    }
}

impl DeltaLimits {
    pub fn validate(&self) -> Result<()> {
        self.columnar.validate()?;
        if self.max_rows == 0 || self.max_bytes == 0 || self.max_retained_bytes == 0 {
            return Err(StableError::new(
                "INVALID_DELTA_LIMITS",
                "delta memtable limits are invalid",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct DeltaSnapshot {
    types: TypePresence,
    rows: Rows,
    logical_bytes: usize,
}

impl Default for DeltaSnapshot {
    fn default() -> Self {
        Self {
            rows: Rows::new(SharedMemoryBudget::new(0)),
            types: TypePresence::default(),
            logical_bytes: 0,
        }
    }
}

impl DeltaSnapshot {
    pub fn type_presence(&self) -> TypePresence {
        self.types
    }

    /// Empty logical suffix sponsored by the caller's existing account.
    /// Shares its identity without allocating a new pool or any map nodes.
    pub fn empty_with_memory(memory: SharedMemoryBudget) -> Self {
        Self {
            rows: Rows::new(memory),
            types: TypePresence::default(),
            logical_bytes: 0,
        }
    }

    pub fn resource_range(&self) -> Option<(&ResourceId, &ResourceId)> {
        Some((&self.rows.first()?.key.0, &self.rows.last()?.key.0))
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
    pub fn retained_usage(&self) -> MemoryUsage {
        self.rows.budget().usage()
    }

    fn visible_entry(
        &self,
        id: &ResourceId,
        snapshot: CommitSeq,
    ) -> Option<&Entry<Key, SharedDeltaRow>> {
        self.rows
            .floor_pair(id, &snapshot)
            .filter(|entry| &entry.key.0 == id)
    }

    pub fn visible(&self, id: &ResourceId, snapshot: CommitSeq) -> Option<&PhysicalRow> {
        self.visible_entry(id, snapshot).map(|entry| &**entry.value)
    }

    pub fn visible_shared(&self, id: &ResourceId, snapshot: CommitSeq) -> Option<SharedDeltaRow> {
        self.visible_entry(id, snapshot)
            .map(|entry| entry.value.clone())
    }

    pub fn cursor(&self) -> DeltaCursor {
        DeltaCursor {
            rows: self.rows.cursor(),
        }
    }

    pub fn cursor_from(&self, lower: &ResourceId) -> DeltaCursor {
        DeltaCursor {
            rows: self.rows.lower_bound_cursor(&(lower.clone(), CommitSeq(0))),
        }
    }

    /// Explicit materializing compatibility helpers; production merges use cursor().
    pub fn visible_rows(&self, snapshot: CommitSeq) -> BTreeMap<ResourceId, PhysicalRow> {
        let mut visible = BTreeMap::new();
        for row in self.cursor().filter(|row| row.commit_seq <= snapshot) {
            visible.insert(row.resource_id.clone(), (**row).clone());
        }
        visible
    }

    pub fn rows_through(&self, target: CommitSeq) -> Vec<PhysicalRow> {
        self.cursor()
            .filter(|row| row.commit_seq <= target)
            .map(|row| (**row).clone())
            .collect()
    }

    pub fn all_rows(&self) -> Vec<PhysicalRow> {
        self.cursor().map(|row| (**row).clone()).collect()
    }
}

#[derive(Debug)]
pub struct DeltaCursor {
    rows: Cursor<Key, SharedDeltaRow>,
}

impl Iterator for DeltaCursor {
    type Item = SharedDeltaRow;
    fn next(&mut self) -> Option<Self::Item> {
        self.rows.next().map(|entry| entry.value.clone())
    }
}

#[derive(Debug, Clone)]
pub struct DeltaMemTable {
    types: TypePresence,
    limits: DeltaLimits,
    rows: Rows,
    logical_bytes: usize,
}

impl DeltaMemTable {
    pub fn new(limits: DeltaLimits) -> Result<Self> {
        let budget = SharedMemoryBudget::new(limits.max_retained_bytes);
        Self::with_budget(limits, budget)
    }

    pub fn with_budget(limits: DeltaLimits, budget: SharedMemoryBudget) -> Result<Self> {
        limits.validate()?;
        if budget.usage().limit != limits.max_retained_bytes {
            return Err(StableError::new(
                "INVALID_DELTA_LIMITS",
                "shared pool limit does not match delta configuration",
            ));
        }
        Ok(Self {
            limits,
            rows: Rows::new(budget),
            types: TypePresence::default(),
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
    pub fn retained_usage(&self) -> MemoryUsage {
        self.rows.budget().usage()
    }

    pub fn snapshot(&self) -> DeltaSnapshot {
        DeltaSnapshot {
            types: self.types,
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
            if self.rows.get(&key).is_some() || !keys.insert(key) {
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
            return Err(backpressure(
                "delta memtable reached its configured hard limit",
            ));
        }
        // Install only after every reservation succeeds; failure drops the candidate.
        let mut candidate = self.rows.clone();
        let mut types = self.types;
        for row in rows {
            types.include(&row.type_url);
            let retained = Arc::new(
                Retained::new(self.rows.budget(), retained_row_heap_bytes(row)?, || {
                    row.clone()
                })
                .map_err(memory_error)?,
            );
            let key_heap = row
                .resource_id
                .as_str()
                .len()
                .checked_add(16)
                .ok_or_else(|| limit("delta key size overflow"))?;
            candidate
                .try_insert_with((row.resource_id.clone(), row.commit_seq), key_heap, || {
                    retained
                })
                .map_err(memory_error)?;
        }
        self.rows = candidate;
        self.types = types;
        self.logical_bytes = final_bytes;
        Ok(())
    }

    pub fn remove_through(&mut self, target: CommitSeq) -> Result<usize> {
        let mut removed = 0usize;
        let mut removed_bytes = 0usize;
        for entry in self.rows.cursor().filter(|entry| entry.key.1 <= target) {
            removed += 1;
            removed_bytes = removed_bytes
                .checked_add(logical_row_bytes(&entry.value)?)
                .ok_or_else(|| limit("removed delta byte count overflow"))?;
        }
        let bytes = self
            .logical_bytes
            .checked_sub(removed_bytes)
            .ok_or_else(|| StableError::new("DELTA_CORRUPT", "delta logical bytes underflow"))?;
        if removed == self.rows.len() {
            self.rows.clear();
            self.types = TypePresence::default();
        } else {
            // Remaining entries may share filter bits with removed rows.
            // Keep conservative positives until the table is empty.
            let mut candidate = self.rows.clone();
            for entry in self.rows.cursor().filter(|entry| entry.key.1 <= target) {
                candidate.try_remove(&entry.key).map_err(memory_error)?;
            }
            self.rows = candidate;
        }
        self.logical_bytes = bytes;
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

fn retained_row_heap_bytes(row: &PhysicalRow) -> Result<usize> {
    // Clones use exact lengths; three separately owned buffers get overhead.
    row.resource_id
        .as_str()
        .len()
        .checked_add(row.type_url.len())
        .and_then(|n| n.checked_add(row.payload.len()))
        .and_then(|n| n.checked_add(3 * 16))
        .ok_or_else(|| limit("delta retained row size overflow"))
}

fn memory_error(error: StableError) -> StableError {
    if error.code == "MEMORY_BUDGET_EXCEEDED" {
        backpressure(error.message)
    } else {
        error
    }
}
fn backpressure(message: impl Into<String>) -> StableError {
    StableError {
        code: "STORAGE_BACKPRESSURE".into(),
        message: message.into(),
        retryable: true,
    }
}
fn limit(message: impl Into<String>) -> StableError {
    StableError::new("DELTA_LIMIT", message)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod bench;
