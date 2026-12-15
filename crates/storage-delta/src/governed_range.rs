//! Owned, header-first MVCC range merging under one original request account.
use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_common::{
    MemoryReservation, Result, SharedMemoryBudget, SharedResourceBudget, StableError,
};
use cognivium_storage_columnar::{GovernedLazyRowCursor, LazyReadOperationObserver, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

use crate::{DeltaCursor, DeltaSnapshot};
mod row;
pub use row::GovernedRangeRow;
mod state;

/// Bounds and account are captured once. Cloning a work handle never refills it.
#[derive(Debug, Clone)]
pub struct GovernedRangeMergeOptions<'a> {
    pub lower: &'a ResourceId,
    pub upper: &'a ResourceId,
    pub after: Option<&'a ResourceId>,
    pub snapshot: CommitSeq,
    pub work: SharedResourceBudget,
    pub memory: SharedMemoryBudget,
    pub observer: Option<LazyReadOperationObserver>,
}

/// One fully resolved logical ID. An empty winner still represents progress.
/// Tombstones and future-only histories must count toward a page's scan limit.
#[derive(Debug)]
pub struct GovernedRangeStep {
    winner: Option<GovernedRangeRow>,
}
impl GovernedRangeStep {
    pub fn winner(&self) -> Option<&GovernedRangeRow> {
        self.winner.as_ref()
    }
}

pub struct GovernedRangeMergeCursor {
    state: Option<State>,
    finished: bool,
}
impl std::fmt::Debug for GovernedRangeMergeCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedRangeMergeCursor")
            .finish_non_exhaustive()
    }
}

enum Source {
    Columnar(Box<GovernedLazyRowCursor>),
    Delta(DeltaCursor),
}
struct State {
    sources: Vec<Option<Source>>,
    heap: BinaryHeap<HeapEntry>,
    upper: ResourceId,
    after: Option<ResourceId>,
    snapshot: CommitSeq,
    work: SharedResourceBudget,
    memory: SharedMemoryBudget,
    // Declared last: source buffers and cloned bounds drop before admission.
    _frame: MemoryReservation,
}
struct HeapEntry {
    row: GovernedRangeRow,
    source: usize,
}
impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.row.key() == other.row.key() && self.source == other.source
    }
}
impl Eq for HeapEntry {}
impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row
            .key()
            .cmp(&self.row.key())
            .then_with(|| other.source.cmp(&self.source))
    }
}
impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl GovernedRangeMergeCursor {
    /// Includes all source/heap slots, bounds and the persistent AVL cursor's
    /// stack. AVL height is less than twice the machine word's bit count for
    /// any representable node count; its nodes/rows keep their original owner.
    pub fn frame_bytes(
        source_count: usize,
        options: &GovernedRangeMergeOptions<'_>,
    ) -> Result<usize> {
        let bounds = options
            .lower
            .as_str()
            .len()
            .checked_add(options.upper.as_str().len())
            .and_then(|n| n.checked_add(options.after.map_or(0, |id| id.as_str().len())))
            .and_then(|n| n.checked_mul(2))
            .ok_or_else(limit)?;
        source_count
            .checked_add(1)
            .and_then(|n| n.checked_mul(size_of::<Option<Source>>() + size_of::<HeapEntry>()))
            .and_then(|n| n.checked_add(size_of::<Self>() + size_of::<State>()))
            .and_then(|n| n.checked_add(2 * usize::BITS as usize * size_of::<usize>()))
            .and_then(|n| n.checked_add(bounds))
            .and_then(|n| n.checked_add(4096))
            .ok_or_else(limit)
    }

    pub fn new(
        readers: &[&SegmentReader],
        delta: &DeltaSnapshot,
        options: GovernedRangeMergeOptions<'_>,
    ) -> Result<Self> {
        if options.lower >= options.upper
            || options
                .after
                .is_some_and(|after| after < options.lower || after >= options.upper)
        {
            return Err(StableError::new(
                "INVALID_DELTA_SCAN",
                "owned range bounds or exclusive cursor are invalid",
            ));
        }
        if !options.work.shares_parent_memory(&options.memory) {
            return Err(StableError::new(
                "CURSOR_BUDGET_CONTRACT",
                "range work and memory must share the original account",
            ));
        }
        options.work.with_budget(|budget| budget.check_deadline())?;
        let frame = options
            .memory
            .reserve(Self::frame_bytes(readers.len(), &options)?)?;
        let state = State::new(readers, delta, options, frame)?;
        Ok(Self {
            state: Some(state),
            finished: false,
        })
    }

    /// Advances exactly one complete logical ID, including invisible/deleted
    /// IDs. Errors/unwind permanently close the cursor and release all state.
    pub fn next_id(&mut self) -> Result<Option<GovernedRangeStep>> {
        if self.finished {
            return Ok(None);
        }
        let mut state = self.state.take().ok_or_else(|| {
            StableError::new(
                "CURSOR_FENCED",
                "owned range cursor is closed after failure",
            )
        })?;
        let result = state.next_id()?;
        if result.is_some() {
            self.state = Some(state);
        } else {
            self.finished = true;
        }
        Ok(result)
    }

    /// All relevant sources have already reached EOF/the fixed upper bound.
    /// No allocation or source visit is needed to learn this state.
    pub fn is_exhausted(&self) -> bool {
        self.finished
            || self
                .state
                .as_ref()
                .is_some_and(|state| state.heap.is_empty())
    }
}

fn limit() -> StableError {
    StableError::new(
        "DELTA_MERGE_LIMIT",
        "owned range allocation plan overflows or allocation failed",
    )
}
fn corrupt() -> StableError {
    StableError::new(
        "DELTA_MERGE_CORRUPT",
        "owned merge source contains duplicate or regressing MVCC keys",
    )
}

#[cfg(test)]
mod tests;
