//! Source/seek and group admission without changing the compatibility cursor.
use super::*;
use cognivium_common::SharedResourceBudget;

/// One immutable source and one cumulative work account. Group admission pays
/// for every header, including skipped lower-bound rows and unused history.
/// This owner is not cloneable and cannot accept a replacement work account.
pub struct BudgetedLazyRowCursor {
    pub(super) cursor: LazyRowCursor,
    pub(super) work: SharedResourceBudget,
}

impl std::fmt::Debug for BudgetedLazyRowCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BudgetedLazyRowCursor")
            .finish_non_exhaustive()
    }
}

impl SegmentReader {
    /// Charges one source/seek/termination unit before creating a cursor.
    /// Each loaded group then charges its full row count before any group I/O
    /// or header decoding. Early stop and errors do not refund admission.
    ///
    /// This port limits candidate work. The caller retains responsibility for
    /// cursor/page memory and logical/source I/O limits and their ownership.
    pub fn budgeted_lazy_cursor_from(
        &self,
        lower: &ResourceId,
        operation: Option<LazyReadOperationObserver>,
        work: SharedResourceBudget,
    ) -> Result<BudgetedLazyRowCursor> {
        work.with_budget(|budget| budget.consume_candidates(1))?;
        let cursor = match operation {
            Some(operation) => self.lazy_cursor_from_observed(lower, operation),
            None => self.lazy_cursor_from(lower),
        };
        Ok(BudgetedLazyRowCursor { cursor, work })
    }
}

impl BudgetedLazyRowCursor {
    pub fn next_row(&mut self) -> Result<Option<LazyPhysicalRow>> {
        loop {
            self.work.with_budget(|budget| budget.check_deadline())?;
            if let Some(row) = self.cursor.rows.next() {
                if self
                    .cursor
                    .lower_bound
                    .as_ref()
                    .is_some_and(|lower| row.header().resource_id < *lower)
                {
                    continue;
                }
                self.cursor.lower_bound = None;
                return Ok(Some(row));
            }
            let Some(group) = self.cursor.reader.groups.get(self.cursor.group_index) else {
                return Ok(None);
            };
            self.work
                .with_budget(|budget| budget.consume_candidates(group.row_count))?;
            self.cursor.rows = self
                .cursor
                .reader
                .lazy_group(group, self.cursor.operation.as_ref())?
                .into_iter();
            self.cursor.group_index += 1;
            // Recheck before publishing even when an admitted source completed
            // after the original deadline or another owner tightened it.
            self.work.with_budget(|budget| budget.check_deadline())?;
        }
    }
}

#[cfg(test)]
mod tests;
