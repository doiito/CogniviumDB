use std::time::Instant;

use crate::PolicyError;

/// One caller-owned budget shared by row, relationship and field checks.
#[derive(Debug)]
pub struct EvaluationBudget {
    remaining_steps: u64,
    deadline: Instant,
}

impl EvaluationBudget {
    pub fn new(steps: u64, deadline: Instant) -> Self {
        Self {
            remaining_steps: steps,
            deadline,
        }
    }

    pub fn remaining_steps(&self) -> u64 {
        self.remaining_steps
    }

    pub(crate) fn charge(&mut self, steps: u64) -> Result<(), PolicyError> {
        if Instant::now() >= self.deadline {
            return Err(PolicyError::DeadlineExceeded);
        }
        match self.remaining_steps.checked_sub(steps) {
            Some(remaining) => {
                self.remaining_steps = remaining;
                Ok(())
            }
            None => {
                self.remaining_steps = 0;
                Err(PolicyError::WorkBudgetExceeded)
            }
        }
    }
}
