//! Transfers the already-debited policy/query account into owned continuations.
use super::*;
use cognivium_common::{Result as CommonResult, SharedResourceBudget};

#[derive(Debug, Clone)]
pub(super) struct QueryWork(SharedResourceBudget);

impl QueryWork {
    pub(super) fn shared(&self) -> &SharedResourceBudget {
        &self.0
    }
    pub(super) fn shares_account(&self, other: &Self) -> bool {
        self.0.shares_account(&other.0)
    }
    pub(super) fn new(budget: ResourceBudget, memory: &SharedMemoryBudget) -> CommonResult<Self> {
        SharedResourceBudget::new(budget, memory).map(Self)
    }

    pub(super) fn consume_candidates(&self, count: usize) -> CommonResult<()> {
        self.0
            .with_budget(|budget| budget.consume_candidates(count))
    }

    pub(super) fn with<T>(
        &self,
        operation: impl FnOnce(&mut ResourceBudget) -> Result<T>,
    ) -> Result<T> {
        // Keep the Engine error intact while the shared guard still checks its
        // deadline and allowance contract, including an operation's failure.
        self.0
            .with_budget(|budget| Ok(operation(budget)))
            .map_err(budget_error)?
    }

    #[cfg(test)]
    pub(super) fn remaining_candidates(&self) -> usize {
        self.0.snapshot().unwrap().remaining_candidates
    }
}
