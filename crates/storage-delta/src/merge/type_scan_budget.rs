use cognivium_common::{Deadline, Result, SharedResourceBudget, StableError};
use cognivium_storage_columnar::SegmentReader;

use crate::DeltaSnapshot;

/// Conservative full-scan admission; an early stop never refunds unused work.
#[derive(Debug, Clone, Copy)]
pub struct TypeScanBudget<'a> {
    pub deadline: Deadline,
    pub work: &'a SharedResourceBudget,
}

impl TypeScanBudget<'_> {
    pub(super) fn admit(self, readers: &[&SegmentReader], delta: &DeltaSnapshot) -> Result<()> {
        self.deadline.check()?;
        let overflow = || StableError::new("STORAGE_LIMIT", "scan work plan overflows");
        let initial = delta.len().checked_add(1).ok_or_else(overflow)?;
        let units = readers.iter().try_fold(initial, |sum, reader| {
            sum.checked_add(reader.row_count())
                .and_then(|sum| sum.checked_add(1))
                .ok_or_else(overflow)
        })?;
        self.work.with_budget(|budget| {
            if self.deadline > budget.deadline() {
                return Err(StableError::new(
                    "SCAN_BUDGET_CONTRACT",
                    "source scan cannot extend the original budget deadline",
                ));
            }
            budget.consume_candidates(units)
        })
    }
}
