use std::collections::BTreeSet;
use std::ops::ControlFlow;

use cognivium_common::{ResourceBudget, Result, StableError};

/// Collects globally stable IDs from a provider traversal whose native order
/// is not ID-major. It reads, but never consumes, the shared candidate budget.
#[derive(Debug)]
pub(crate) struct Collector<T> {
    selected: BTreeSet<T>,
    limit: usize,
    remaining: usize,
    fail_on_overflow: bool,
    visits: usize,
}

pub(crate) type StableIdCollector = Collector<String>;
pub(crate) type SortedPostingCollector<'a> = Collector<&'a str>;

impl StableIdCollector {
    pub(crate) fn offer(&mut self, id: &str, budget: &ResourceBudget) -> ControlFlow<StableError> {
        self.insert(id, budget)
    }
}

impl<'a> SortedPostingCollector<'a> {
    pub(crate) fn offer_posting(
        &mut self,
        ids: &'a BTreeSet<String>,
        budget: &ResourceBudget,
    ) -> Result<()> {
        budget.check_deadline()?;
        for id in ids {
            // Only this posting is ID-ordered. The next value can still improve
            // the global top k, including when this posting was skipped.
            if self.selected.len() == self.limit
                && self
                    .selected
                    .last()
                    .is_none_or(|largest| id.as_str() >= *largest)
            {
                break;
            }
            if let ControlFlow::Break(error) = self.insert(id.as_str(), budget) {
                return Err(error);
            }
        }
        Ok(())
    }
}

impl<T: Ord + Into<String>> Collector<T> {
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

    fn insert(&mut self, id: impl Into<T>, budget: &ResourceBudget) -> ControlFlow<StableError> {
        self.visits = self.visits.saturating_add(1);
        if self.visits.is_multiple_of(256)
            && let Err(error) = budget.check_deadline()
        {
            return ControlFlow::Break(error);
        }
        if !self.selected.insert(id.into()) {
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
        Ok(self.selected.into_iter().map(Into::into).collect())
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
    fn bounded_scalar_skips_long_sorted_tails_and_still_accepts_smaller_ids() {
        let long: BTreeSet<_> = (0..65_536).map(|i| format!("z-{i:06}")).collect();
        let other = BTreeSet::from(["a".to_owned(), "z-000000".into(), "z-000001".into()]);
        let allowance = budget(3);
        let mut collector = SortedPostingCollector::new(3, &allowance).unwrap();
        collector.offer_posting(&long, &allowance).unwrap();
        assert_eq!(collector.visits, 3);
        assert_eq!(collector.selected.len(), 3);
        assert_eq!(
            collector.selected.first().unwrap().as_ptr(),
            long.first().unwrap().as_ptr()
        );
        println!(
            "posting_ids={} borrowed_insert_attempts={} selected={}",
            long.len(),
            collector.visits,
            collector.selected.len()
        );
        collector.offer_posting(&other, &allowance).unwrap();
        assert_eq!(
            collector.finish(&allowance).unwrap(),
            ["a", "z-000000", "z-000001"]
        );
        assert_eq!(allowance.remaining_candidates(), 3);
    }

    #[test]
    fn bounded_scalar_deduplicates_before_budget_rejection_and_checks_deadlines() {
        let first = BTreeSet::from(["a".to_owned(), "b".into()]);
        let second = BTreeSet::from(["b".to_owned(), "c".into()]);
        let allowance = budget(2);
        let mut collector = SortedPostingCollector::new(4, &allowance).unwrap();
        collector.offer_posting(&first, &allowance).unwrap();
        collector.offer_posting(&first, &allowance).unwrap();
        assert_eq!(
            collector
                .offer_posting(&second, &allowance)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(allowance.remaining_candidates(), 2);
        let mut collector = SortedPostingCollector::new(1, &allowance).unwrap();
        collector.offer_posting(&first, &allowance).unwrap();
        let expired = ResourceBudget::new(2, 0, Deadline::after(Duration::ZERO));
        assert_eq!(
            collector.offer_posting(&second, &expired).unwrap_err().code,
            "DEADLINE_EXCEEDED"
        );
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
