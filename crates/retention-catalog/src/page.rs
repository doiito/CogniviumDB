//! Bounded, retained metadata pages; never clone complete generation configs.

use std::mem::size_of;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use cognivium_common::{
    MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError,
};
use cognivium_types::Generation;
use serde::Serialize;

use super::{RetentionCatalog, RetentionGenerationRecord, RetentionLifecycleState};

pub const MAX_RETENTION_PAGE_ROWS: usize = 256;
pub const MAX_RETENTION_PAGE_EXAMINED: usize = 4_096;
const MAX_PAGE_ENCODED_BYTES: usize = 4 * 1024 * 1024;

/// Tight field-shape bound for one compact JSON metadata object: eight u64s,
/// the longest quoted state and one bool. Null is shorter than a maximum u64.
/// This is not a bound for an HTTP response envelope or pretty-printed JSON.
pub const RETENTION_ROW_JSON_UPPER_BYTES: usize = br#"{"generation":,"state":,"target_seq":,"base_seq":,"delta_seq":,"artifact_bytes":,"activated_at":,"retired_at":,"reclaimed_at":,"has_failure":}"#.len()
    + 8 * 20 + 11 + 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct RetentionGenerationMetadata {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub target_seq: u64,
    pub base_seq: u64,
    pub delta_seq: u64,
    pub artifact_bytes: Option<u64>,
    pub activated_at: Option<u64>,
    pub retired_at: Option<u64>,
    pub reclaimed_at: Option<u64>,
    pub has_failure: bool,
}

impl From<&RetentionGenerationRecord> for RetentionGenerationMetadata {
    fn from(record: &RetentionGenerationRecord) -> Self {
        Self {
            generation: record.descriptor.generation.0,
            state: record.state,
            target_seq: record.target_seq.0,
            base_seq: record.watermark.base_seq.0,
            delta_seq: record.watermark.delta_seq.0,
            artifact_bytes: record.artifact.as_ref().map(|binding| binding.total_bytes),
            activated_at: record.activated_at.map(|seq| seq.0),
            retired_at: record.retired_at.map(|seq| seq.0),
            reclaimed_at: record.reclaimed_at.map(|seq| seq.0),
            has_failure: record.failure_code.is_some(),
        }
    }
}

/// Process-local continuation, not a serializable authorization token.
/// Private construction prevents rebinding a cursor to another catalog/filter.
#[derive(Debug, Clone)]
pub struct RetentionCatalogCursor {
    identity: Arc<()>,
    revision: u64,
    filter: Option<RetentionLifecycleState>,
    after: Generation,
}

#[derive(Debug, Clone, Copy)]
pub struct RetentionCatalogPageRequest<'a> {
    pub after: Option<&'a RetentionCatalogCursor>,
    pub state: Option<RetentionLifecycleState>,
    pub limit: usize,
    pub maximum_examined: usize,
    /// Bound for the compact JSON array of metadata rows only.
    pub maximum_encoded_bytes: usize,
}

impl Default for RetentionCatalogPageRequest<'_> {
    fn default() -> Self {
        Self {
            after: None,
            state: None,
            limit: 64,
            maximum_examined: 256,
            maximum_encoded_bytes: 1 + 64 * (RETENTION_ROW_JSON_UPPER_BYTES + 1),
        }
    }
}

impl RetentionCatalogPageRequest<'_> {
    fn capacity(self) -> Result<usize> {
        if !(1..=MAX_RETENTION_PAGE_ROWS).contains(&self.limit)
            || !(1..=MAX_RETENTION_PAGE_EXAMINED).contains(&self.maximum_examined)
            || !(RETENTION_ROW_JSON_UPPER_BYTES + 2..=MAX_PAGE_ENCODED_BYTES)
                .contains(&self.maximum_encoded_bytes)
        {
            return Err(StableError::new(
                "RETENTION_CATALOG_PAGE_LIMIT",
                "retention catalog page limits are invalid",
            ));
        }
        Ok(self
            .limit
            .min(self.maximum_examined)
            .min((self.maximum_encoded_bytes - 1) / (RETENTION_ROW_JSON_UPPER_BYTES + 1)))
    }
}

/// Owns its output allocation until the rows are dropped. Intentionally not
/// Clone and without an into-Vec method that could drop the memory reservation.
#[derive(Debug)]
pub struct RetentionCatalogPage {
    rows: Vec<RetentionGenerationMetadata>,
    continuation: Option<RetentionCatalogCursor>,
    revision: u64,
    examined: usize,
    encoded_rows_upper_bound: usize,
    _memory: MemoryReservation,
}

impl RetentionCatalogPage {
    pub fn rows(&self) -> &[RetentionGenerationMetadata] {
        &self.rows
    }

    pub fn continuation(&self) -> Option<&RetentionCatalogCursor> {
        self.continuation.as_ref()
    }

    pub const fn revision(&self) -> u64 {
        self.revision
    }

    pub const fn examined(&self) -> usize {
        self.examined
    }

    pub const fn encoded_rows_upper_bound(&self) -> usize {
        self.encoded_rows_upper_bound
    }
}

impl RetentionCatalog {
    pub fn page(
        &self,
        request: RetentionCatalogPageRequest<'_>,
        memory: &SharedMemoryBudget,
        work: &mut ResourceBudget,
    ) -> Result<RetentionCatalogPage> {
        let capacity = request.capacity()?;
        work.check_deadline()?;
        let state = self.try_read()?;
        if let Some(cursor) = request.after
            && (!Arc::ptr_eq(&self.identity, &cursor.identity)
                || cursor.revision != state.summary.revision
                || cursor.filter != request.state)
        {
            return Err(StableError::new(
                "RETENTION_CATALOG_CURSOR",
                "retention catalog cursor identity, revision or filter differs",
            ));
        }
        work.check_deadline()?;
        let capacity = capacity.min(state.entries.len());
        let mut reservation = memory.reserve(page_memory(capacity)?)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(capacity).map_err(|_| StableError {
            code: "RETENTION_CATALOG_PAGE_MEMORY".into(),
            message: "retention catalog page allocation failed".into(),
            retryable: true,
        })?;
        // Account for any additional capacity reported by the allocator before
        // populating the page. Allocation ownership is distinct from RSS.
        reservation.grow(page_memory(rows.capacity())? - reservation.bytes())?;
        let mut after = request.after.map(|cursor| cursor.after);
        let lower = after.map_or(Unbounded, Excluded);
        let mut entries = state.entries.range((lower, Unbounded));
        let mut examined = 0;
        while examined < request.maximum_examined && rows.len() < capacity {
            let Some((generation, record)) = entries.next() else {
                break;
            };
            work.consume_candidates(1)?;
            examined += 1;
            after = Some(*generation);
            if request.state.is_none_or(|filter| filter == record.state) {
                rows.push(RetentionGenerationMetadata::from(record));
            }
        }
        let maximum = state
            .entries
            .last_key_value()
            .map(|(generation, _)| *generation);
        let continuation = after
            .filter(|last| maximum.is_some_and(|maximum| *last < maximum))
            .map(|after| RetentionCatalogCursor {
                identity: self.identity.clone(),
                revision: state.summary.revision,
                filter: request.state,
                after,
            });
        work.check_deadline()?;
        Ok(RetentionCatalogPage {
            encoded_rows_upper_bound: if rows.is_empty() {
                2
            } else {
                1 + rows.len() * (RETENTION_ROW_JSON_UPPER_BYTES + 1)
            },
            rows,
            continuation,
            revision: state.summary.revision,
            examined,
            _memory: reservation,
        })
    }
}

fn page_memory(capacity: usize) -> Result<usize> {
    capacity
        .checked_mul(size_of::<RetentionGenerationMetadata>())
        .and_then(|bytes| {
            bytes.checked_add(size_of::<RetentionCatalogPage>() + 4 * size_of::<usize>())
        })
        .ok_or_else(|| {
            StableError::new(
                "RETENTION_CATALOG_PAGE_MEMORY",
                "retention catalog page memory size overflows",
            )
        })
}
