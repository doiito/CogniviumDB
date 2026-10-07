//! One cumulative work/I/O account across ownership and execution phases.
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use crate::{Deadline, MemoryReservation, ResourceBudget, Result, SharedMemoryBudget, StableError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourceBudgetSnapshot {
    pub remaining_candidates: usize,
    pub remaining_io_bytes: u64,
    pub deadline: Deadline,
}

impl From<&ResourceBudget> for ResourceBudgetSnapshot {
    fn from(budget: &ResourceBudget) -> Self {
        Self {
            remaining_candidates: budget.remaining_candidates(),
            remaining_io_bytes: budget.remaining_io_bytes(),
            deadline: budget.deadline(),
        }
    }
}

#[derive(Debug)]
struct State {
    budget: ResourceBudget,
    fenced: bool,
}

#[derive(Debug)]
struct Account {
    state: Mutex<State>,
    memory: SharedMemoryBudget,
    _reservation: MemoryReservation,
}

/// Cloning this handle shares the account, never replenishes allowance.
/// Trusted callbacks must use consume/ensure/check on the borrowed budget;
/// replacing it or cloning it for independent work violates the contract.
/// The entry/exit guard detects observable increases, not an in-callback reset
/// to an earlier value. This adapter is not a sandbox for native plugins.
#[derive(Debug, Clone)]
pub struct SharedResourceBudget(Arc<Account>);

impl SharedResourceBudget {
    pub fn new(budget: ResourceBudget, memory: &SharedMemoryBudget) -> Result<Self> {
        budget.check_deadline()?;
        let reservation = memory.reserve(std::mem::size_of::<Account>() + 64)?;
        Ok(Self(Arc::new(Account {
            state: Mutex::new(State {
                budget,
                fenced: false,
            }),
            memory: memory.clone(),
            _reservation: reservation,
        })))
    }

    pub fn shares_account(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.0.memory.shares_account(memory)
    }

    pub fn snapshot(&self) -> Result<ResourceBudgetSnapshot> {
        Ok(ResourceBudgetSnapshot::from(&self.lock()?.budget))
    }

    pub fn with_budget<T>(
        &self,
        operation: impl FnOnce(&mut ResourceBudget) -> Result<T>,
    ) -> Result<T> {
        let mut state = self.lock()?;
        state.budget.check_deadline()?;
        let before = ResourceBudgetSnapshot::from(&state.budget);
        let result = operation(&mut state.budget);
        let after = ResourceBudgetSnapshot::from(&state.budget);
        if after.remaining_candidates > before.remaining_candidates
            || after.remaining_io_bytes > before.remaining_io_bytes
            || after.deadline > before.deadline
        {
            state.fenced = true;
            return Err(StableError::new(
                "RESOURCE_BUDGET_CONTRACT",
                "shared budget allowance increased or deadline extended",
            ));
        }
        let value = result?;
        state.budget.check_deadline()?;
        Ok(value)
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.0.state.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => StableError {
                code: "RESOURCE_BUDGET_BUSY".into(),
                message: "shared budget is already in use".into(),
                retryable: true,
            },
            TryLockError::Poisoned(_) => StableError::new(
                "RESOURCE_BUDGET_POISONED",
                "shared budget account is poisoned",
            ),
        })?;
        if state.fenced {
            return Err(StableError::new(
                "RESOURCE_BUDGET_CONTRACT",
                "shared budget account is fenced",
            ));
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests;
