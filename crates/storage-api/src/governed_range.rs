use super::*;
use cognivium_common::{MemoryReservation, Retained, SharedMemoryBudget, SharedResourceBudget};

/// One immutable range and cumulative account. Providers enforce their existing
/// row/byte ceilings, plus a positive bound on resolved logical IDs per page.
#[derive(Debug, Clone)]
pub struct GovernedIdRangeRequest {
    pub lower_inclusive: ResourceId,
    pub upper_exclusive: ResourceId,
    pub after: Option<ResourceId>,
    pub max_rows: usize,
    pub max_scanned_ids: usize,
    pub max_materialized_bytes: usize,
    /// Optional winning-row payload cap, checked before payload read/copy.
    /// Some(0) permits only empty payloads; None preserves the provider ceiling.
    pub max_row_payload_bytes: Option<usize>,
    pub work: SharedResourceBudget,
    pub memory: SharedMemoryBudget,
    pub observer: Option<ReadOperationObserver>,
}

pub trait GovernedIdRangeCursor: Send + std::fmt::Debug {
    /// None is terminal EOF. Empty pages must contain positive logical-ID
    /// progress. Any error/unwind permanently fences this cursor; Drop cancels.
    /// Call under the original caller's device-I/O scope on every invocation.
    fn next_page(&mut self) -> Result<Option<GovernedIdRangePage>>;
}

/// Borrow-only rows with independent allocation owners. The receipt is
/// cumulative for this cursor, not a delta to add to earlier page receipts.
pub struct GovernedIdRangePage {
    rows: Vec<Retained<SnapshotRow>>,
    processed_ids: usize,
    read: StorageReadReceipt,
    _frame: MemoryReservation,
}
impl std::fmt::Debug for GovernedIdRangePage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedIdRangePage")
            .field("rows", &self.rows.len())
            .field("processed_ids", &self.processed_ids)
            .finish_non_exhaustive()
    }
}
impl GovernedIdRangePage {
    pub fn rows(&self) -> &[Retained<SnapshotRow>] {
        &self.rows
    }
    /// Internal storage progress, including deleted/invisible IDs. Public
    /// authorization protocols must not expose raw scan/denial information.
    pub fn processed_ids(&self) -> usize {
        self.processed_ids
    }
    pub fn read(&self) -> StorageReadReceipt {
        self.read
    }
}

/// Provider construction port. It admits the entire container before Vec
/// allocation and only accepts already-owned rows under the original account.
pub struct GovernedIdRangePageBuilder {
    rows: Vec<Retained<SnapshotRow>>,
    max_rows: usize,
    frame: MemoryReservation,
}
impl std::fmt::Debug for GovernedIdRangePageBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedIdRangePageBuilder")
            .field("rows", &self.rows.len())
            .field("max_rows", &self.max_rows)
            .finish_non_exhaustive()
    }
}
impl GovernedIdRangePageBuilder {
    pub fn frame_bytes(max_rows: usize) -> Result<usize> {
        if max_rows == 0 {
            return Err(invalid());
        }
        max_rows
            .checked_mul(size_of::<Retained<SnapshotRow>>())
            .and_then(|n| n.checked_add(size_of::<Self>() + size_of::<GovernedIdRangePage>() + 128))
            .ok_or_else(|| {
                StableError::new("STORAGE_LIMIT", "owned page allocation plan overflows")
            })
    }
    pub fn new(memory: &SharedMemoryBudget, max_rows: usize) -> Result<Self> {
        let frame = memory.reserve(Self::frame_bytes(max_rows)?)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(max_rows)
            .map_err(|_| StableError::new("STORAGE_LIMIT", "owned page allocation failed"))?;
        Ok(Self {
            rows,
            max_rows,
            frame,
        })
    }
    pub fn row_count(&self) -> usize {
        self.rows.len()
    }
    pub fn push(&mut self, row: Retained<SnapshotRow>) -> Result<()> {
        if self.rows.len() >= self.max_rows {
            return Err(invalid());
        }
        self.rows.push(row);
        Ok(())
    }
    pub fn finish(
        self,
        processed_ids: usize,
        read: StorageReadReceipt,
    ) -> Result<GovernedIdRangePage> {
        if processed_ids == 0 || self.rows.len() > processed_ids {
            return Err(invalid());
        }
        Ok(GovernedIdRangePage {
            rows: self.rows,
            processed_ids,
            read,
            _frame: self.frame,
        })
    }
}
fn invalid() -> StableError {
    StableError::new(
        "INVALID_RANGE_PAGE",
        "owned page must fit its row cap and have positive logical progress",
    )
}

#[cfg(test)]
mod tests;
