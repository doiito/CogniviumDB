use cognivium_common::{Deadline, ResourceBudget};

/// One request's SPI-charged work. Stage-local I/O/deadline limits never refill it.
#[derive(Debug)]
pub(crate) struct IndexWorkBudget {
    remaining: usize,
}

impl IndexWorkBudget {
    pub(crate) fn new(maximum: usize) -> Self {
        Self { remaining: maximum }
    }

    pub(crate) fn execute<T, E>(
        &mut self,
        io_bytes: u64,
        deadline: Deadline,
        operation: impl FnOnce(&mut ResourceBudget) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut stage = ResourceBudget::new(self.remaining, io_bytes, deadline);
        let result = operation(&mut stage);
        // Failed stages may already have done work; never refund that work.
        self.remaining = stage.remaining_candidates();
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::StableError;
    use std::time::Duration;

    #[test]
    fn exact_boundary_and_failed_stage_do_not_refill_shared_work() {
        let mut work = IndexWorkBudget::new(257);
        let stage = Deadline::after(Duration::from_secs(1));
        let failure: Result<(), StableError> = work.execute(64, stage, |budget| {
            budget.consume_candidates(256)?;
            budget.consume_candidates(2)
        });
        assert_eq!(failure.unwrap_err().code, "BUDGET_EXCEEDED");
        assert_eq!(work.remaining, 1);
        work.execute(32, stage, |budget| {
            assert_eq!(budget.remaining_io_bytes(), 32);
            assert_eq!(budget.deadline(), stage);
            budget.consume_candidates(1)
        })
        .unwrap();
        let failure = work.execute(64, stage, |budget| budget.consume_candidates(1));
        assert_eq!(failure.unwrap_err().code, "BUDGET_EXCEEDED");
        assert_eq!(work.remaining, 0);
    }

    #[test]
    fn io_failure_keeps_consumed_work_and_expired_stage_cannot_execute_work() {
        let mut work = IndexWorkBudget::new(10);
        let result = work.execute(1, Deadline::unbounded(), |budget| {
            budget.consume_candidates(3)?;
            budget.consume_io(2)
        });
        assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
        assert_eq!(work.remaining, 7);
        assert!(
            work.execute(1, Deadline::after(Duration::ZERO), |budget| {
                budget.consume_candidates(1)
            })
            .is_err()
        );
        assert_eq!(work.remaining, 7);
    }
}
