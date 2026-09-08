use std::collections::BTreeSet;
use std::ops::ControlFlow;

use cognivium_common::{ResourceBudget, Result, StableError};

/// Collects globally stable IDs from a provider traversal whose native order
/// is not ID-major. It reads, but never consumes, the shared candidate budget.
#[derive(Debug)]
pub(crate) struct StableIdCollector {
    selected: BTreeSet<String>,
    limit: usize,
    remaining: usize,
    fail_on_overflow: bool,
    visits: usize,
}

impl StableIdCollector {
    pub(crate) fn new(limit: usize, budget: &ResourceBudget) -> Result<Self> {
        budget.check_deadline()?;
        let remaining = budget.remaining_candidates();
        Ok(Self {
            selected: BTreeSet::new(),
            limit,
            remaining,
            fail_on_overflow: limit > remaining,
            visits: 0,
        })
    }

    pub(crate) const fn accepts_candidates(&self) -> bool {
        self.limit > 0
    }

    pub(crate) fn offer(&mut self, id: &str, budget: &ResourceBudget) -> ControlFlow<StableError> {
        self.visits = self.visits.saturating_add(1);
        if self.visits % 256 == 0 {
            if let Err(error) = budget.check_deadline() {
                return ControlFlow::Break(error);
            }
        }
        if !self.selected.insert(id.to_owned()) {
            return ControlFlow::Continue(());
        }
        if self.fail_on_overflow && self.selected.len() > self.remaining {
            return ControlFlow::Break(StableError::new(
                "BUDGET_EXCEEDED",
                "candidate budget exceeded",
            ));
        }
        if !self.fail_on_overflow && self.selected.len() > self.limit {
            self.selected.pop_last();
        }
        ControlFlow::Continue(())
    }

    pub(crate) fn finish(self, budget: &ResourceBudget) -> Result<Vec<String>> {
        budget.check_deadline()?;
        Ok(self.selected.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use cognivium_common::Deadline;

    use super::*;

    fn budget(candidates: usize) -> ResourceBudget {
        ResourceBudget::new(candidates, 1, Deadline::after(Duration::from_secs(1)))
    }

    #[test]
    fn keeps_global_smallest_ids_deduplicates_and_does_not_consume() {
        let allowance = budget(3);
        let mut collector = StableIdCollector::new(2, &allowance).unwrap();
        for id in ["z", "b", "a", "b", "m"] {
            assert!(collector.offer(id, &allowance).is_continue());
        }
        assert_eq!(collector.finish(&allowance).unwrap(), vec!["a", "b"]);
        assert_eq!(allowance.remaining_candidates(), 3);

        let zero = budget(0);
        let collector = StableIdCollector::new(0, &zero).unwrap();
        assert!(!collector.accepts_candidates());
        assert!(collector.finish(&zero).unwrap().is_empty());
    }

    #[test]
    fn fails_at_one_over_remaining_and_honors_deadline() {
        let budget = budget(1);
        let mut collector = StableIdCollector::new(10, &budget).unwrap();
        assert!(collector.offer("same", &budget).is_continue());
        assert!(collector.offer("same", &budget).is_continue());
        assert!(matches!(
            collector.offer("second", &budget),
            ControlFlow::Break(StableError { code, .. }) if code == "BUDGET_EXCEEDED"
        ));
        assert_eq!(budget.remaining_candidates(), 1);

        let expired = ResourceBudget::new(1, 1, Deadline::after(Duration::ZERO));
        assert_eq!(
            StableIdCollector::new(1, &expired).unwrap_err().code,
            "DEADLINE_EXCEEDED"
        );
    }
}
