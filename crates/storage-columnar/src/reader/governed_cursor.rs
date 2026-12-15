//! Metadata-only source cursor; group and result owners carry query admission.
use super::*;
use crate::cursor_memory::BOOKKEEPING_BYTES;
use crate::read_memory::ReadMemoryPool;
use cognivium_common::{MemoryReservation, Retained, SharedMemoryBudget, SharedResourceBudget};

pub struct GovernedLazyRowCursor {
    state: Option<SourceState>,
    finished: bool,
    _frame: MemoryReservation,
}
struct SourceState {
    source: BudgetedLazyRowCursor,
    memory: SharedMemoryBudget,
    payload_memory: ReadMemoryPool,
    group_owner: Option<Arc<MemoryReservation>>,
}

/// Not cloneable: the header and deferred payload retain their original group
/// and query account. Materialized values receive a separate owned reservation.
pub struct GovernedLazyPhysicalRow {
    row: LazyPhysicalRow,
    work: SharedResourceBudget,
    memory: SharedMemoryBudget,
    _group_owner: Arc<MemoryReservation>,
}

impl std::fmt::Debug for GovernedLazyRowCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedLazyRowCursor")
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for GovernedLazyPhysicalRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GovernedLazyPhysicalRow")
            .finish_non_exhaustive()
    }
}

impl SegmentReader {
    pub fn governed_cursor_frame_bytes(lower: &ResourceId) -> Result<usize> {
        size_of::<GovernedLazyRowCursor>()
            .checked_add(lower.as_str().len())
            .and_then(|n| n.checked_add(BOOKKEEPING_BYTES))
            .ok_or_else(|| StableError::new("COLUMNAR_LIMIT", "cursor frame plan overflows"))
    }

    /// V3 separates authority metadata from payload. V2 retains its existing
    /// compatibility cursors but cannot emulate this metadata-only contract.
    pub fn governed_lazy_cursor_from(
        &self,
        lower: &ResourceId,
        operation: Option<LazyReadOperationObserver>,
        work: SharedResourceBudget,
        memory: SharedMemoryBudget,
    ) -> Result<GovernedLazyRowCursor> {
        if self.format_major != 3 && !(cfg!(feature = "metadata-tail") && self.format_major == 4) {
            return Err(StableError::new(
                "UNSUPPORTED_COLUMNAR_OPERATION",
                "governed metadata cursor requires supported V3 group metadata",
            ));
        }
        if !work.shares_parent_memory(&memory) {
            return Err(StableError::new(
                "CURSOR_BUDGET_CONTRACT",
                "cursor work and memory must share the original account",
            ));
        }
        let frame = memory.reserve(Self::governed_cursor_frame_bytes(lower)?)?;
        let source = self.budgeted_lazy_cursor_from(lower, operation, work)?;
        Ok(GovernedLazyRowCursor {
            state: Some(SourceState {
                source,
                payload_memory: ReadMemoryPool::new(&memory),
                memory,
                group_owner: None,
            }),
            finished: false,
            _frame: frame,
        })
    }
}

impl GovernedLazyRowCursor {
    pub fn next_row(&mut self) -> Result<Option<GovernedLazyPhysicalRow>> {
        if self.finished {
            return Ok(None);
        }
        // Taking state makes errors and unwind release every pending header and
        // source buffer. A subsequent call cannot revive a failed cursor.
        let mut state = self.state.take().ok_or_else(|| {
            StableError::new(
                "CURSOR_FENCED",
                "governed source cursor is closed after failure",
            )
        })?;
        let result = state.next_row()?;
        if result.is_some() {
            self.state = Some(state);
        } else {
            self.finished = true;
        }
        Ok(result)
    }
}

impl SourceState {
    fn next_row(&mut self) -> Result<Option<GovernedLazyPhysicalRow>> {
        loop {
            self.source
                .work
                .with_budget(|budget| budget.check_deadline())?;
            if let Some(row) = self.source.cursor.rows.next() {
                if self
                    .source
                    .cursor
                    .lower_bound
                    .as_ref()
                    .is_some_and(|lower| row.header().resource_id < *lower)
                {
                    continue;
                }
                self.source.cursor.lower_bound = None;
                return Ok(Some(GovernedLazyPhysicalRow {
                    row,
                    work: self.source.work.clone(),
                    memory: self.memory.clone(),
                    _group_owner: self.group_owner.clone().expect("group admitted before row"),
                }));
            }
            // Drop the exhausted Vec before new admission. Returned rows keep
            // the previous group's charge independently when a heap pins it.
            self.source.cursor.rows = Vec::new().into_iter();
            self.group_owner = None;
            let Some(group) = self
                .source
                .cursor
                .reader
                .groups
                .get(self.source.cursor.group_index)
            else {
                return Ok(None);
            };
            let plan = group.governed_header_memory.ok_or_else(|| {
                StableError::new(
                    "UNSUPPORTED_COLUMNAR_OPERATION",
                    "metadata group lacks governed admission",
                )
            })?;
            let mut owner = self.memory.reserve(plan.peak_bytes())?;
            self.source
                .work
                .with_budget(|budget| budget.consume_candidates(group.row_count))?;
            let rows = self.source.cursor.reader.lazy_group_with_payload_memory(
                group,
                self.source.cursor.operation.as_ref(),
                &self.payload_memory,
            )?;
            if rows.len() != group.row_count {
                return Err(corrupt("governed metadata row count changed"));
            }
            // Dictionaries, ordinals and conversion arrays have been dropped.
            // Keep only the charge required by the live iterator/owned rows.
            owner.shrink(plan.peak_bytes() - plan.retained_bytes())?;
            self.source.cursor.rows = rows.into_iter();
            self.group_owner = Some(Arc::new(owner));
            self.source.cursor.group_index += 1;
            self.source
                .work
                .with_budget(|budget| budget.check_deadline())?;
        }
    }
}

impl GovernedLazyPhysicalRow {
    pub fn header(&self) -> &crate::RowHeader {
        self.row.header()
    }
    pub fn payload_len(&self) -> usize {
        self.row.payload_len()
    }
    pub fn estimated_materialized_bytes(&self) -> Result<usize> {
        self.row.estimated_materialized_bytes()
    }
    pub fn materialize(&self) -> Result<Retained<PhysicalRow>> {
        self.materialize_with(|row| row)
    }
    /// Maps by moving the original owned fields into the provider's row type;
    /// the mapper must not add allocations beyond those original fields.
    pub fn materialize_with<T>(&self, map: impl FnOnce(PhysicalRow) -> T) -> Result<Retained<T>> {
        self.work.with_budget(|budget| budget.check_deadline())?;
        let bytes = self.estimated_materialized_bytes()?;
        Retained::try_new(&self.memory, bytes, || {
            self.work
                .with_budget(|budget| budget.consume_io(self.payload_len() as u64))?;
            let row = self.row.materialize()?;
            self.work.with_budget(|budget| budget.check_deadline())?;
            Ok(map(row))
        })
    }
}

#[cfg(test)]
mod tests;
