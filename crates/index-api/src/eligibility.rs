//! Shared adapter for pre-truncation filtering. Only buffer opted-in batches.
use super::{CandidateEligibility, ResourceBudget, ResourceId, Result, StableError, TenantId};
use std::borrow::Cow;

pub const ELIGIBILITY_BATCH_SIZE: usize = u32::BITS as usize;

/// Visit candidates in provider order, including rejected entries for accounting.
/// Use usize::MAX when every candidate must be evaluated before ranking. For an
/// already ordered stream, never read beyond the last potentially necessary ID.
pub fn visit_filtered<'a, T>(
    tenant: &TenantId,
    mut input: impl Iterator<Item = Result<(Cow<'a, ResourceId>, T)>>,
    mut remaining: usize,
    filter: &mut dyn CandidateEligibility,
    budget: &mut ResourceBudget,
    mut visit: impl FnMut(Cow<'a, ResourceId>, T, bool, &mut ResourceBudget) -> Result<()>,
) -> Result<()> {
    if !filter.supports_batch() {
        while remaining > 0 {
            budget.check_deadline()?;
            let Some(item) = input.next() else { break };
            let (id, row) = item?;
            let keep = filter.allows(tenant, id.as_ref(), budget)?;
            visit(id, row, keep, budget)?;
            remaining -= usize::from(keep);
        }
        return Ok(());
    }
    let mut batch = Vec::with_capacity(remaining.min(ELIGIBILITY_BATCH_SIZE));
    while remaining > 0 {
        budget.check_deadline()?;
        for item in input.by_ref().take(remaining.min(ELIGIBILITY_BATCH_SIZE)) {
            batch.push(item?);
        }
        let Some((first, _)) = batch.first() else {
            break;
        };
        let mut ids = [first.as_ref(); ELIGIBILITY_BATCH_SIZE];
        for (target, (id, _)) in ids.iter_mut().zip(&batch) {
            *target = id.as_ref();
        }
        let mask = filter.allows_batch(tenant, &ids[..batch.len()], budget)?;
        if batch.len() < ELIGIBILITY_BATCH_SIZE && mask >> batch.len() != 0 {
            return Err(StableError::new(
                "INVALID_CANDIDATE_MASK",
                "eligibility mask exceeds input length",
            ));
        }
        for (i, (id, row)) in batch.drain(..).enumerate() {
            budget.check_deadline()?;
            let keep = mask & (1 << i) != 0;
            visit(id, row, keep, budget)?;
            remaining -= usize::from(keep);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Deadline;
    use std::time::Duration;

    #[derive(Default)]
    struct Filter {
        batch: bool,
        calls: Vec<usize>,
        invalid: bool,
        fail: bool,
    }
    impl CandidateEligibility for Filter {
        fn supports_batch(&self) -> bool {
            self.batch
        }
        fn allows(
            &mut self,
            _: &TenantId,
            id: &ResourceId,
            b: &mut ResourceBudget,
        ) -> Result<bool> {
            assert!(!self.batch);
            self.calls.push(1);
            b.consume_io(1)?;
            Ok(id.as_str() != "deny")
        }
        fn allows_batch(
            &mut self,
            _: &TenantId,
            ids: &[&ResourceId],
            b: &mut ResourceBudget,
        ) -> Result<u32> {
            assert!(self.batch);
            self.calls.push(ids.len());
            b.consume_io(ids.len() as u64)?;
            if self.fail && self.calls.len() == 2 {
                return Err(StableError::new("LATE", "second batch failed"));
            }
            let mut bits = 0;
            for (i, id) in ids.iter().enumerate() {
                if id.as_str() != "deny" {
                    bits |= 1 << i;
                }
            }
            Ok(if self.invalid { u32::MAX } else { bits })
        }
    }
    fn run(filter: &mut Filter, limit: usize, io: u64) -> Result<(Vec<(usize, bool)>, u64)> {
        let mut b = ResourceBudget::new(0, io, Deadline::after(Duration::from_secs(3)));
        let tenant = TenantId::parse("tenant-a").unwrap();
        let input = (0..69).map(|i| {
            Ok((
                Cow::Owned(ResourceId::parse(if i % 3 == 2 {
                    "allow"
                } else {
                    "deny"
                })?),
                i,
            ))
        });
        let mut output = Vec::new();
        visit_filtered(&tenant, input, limit, filter, &mut b, |_, i, keep, _| {
            output.push((i, keep));
            Ok(())
        })?;
        Ok((output, b.remaining_io_bytes()))
    }
    #[test]
    fn equal_order_and_cost_with_tail_and_stop() {
        for limit in [0, 1, 2, 7, 21, 22, 23, usize::MAX] {
            let mut batch = Filter {
                batch: true,
                ..Default::default()
            };
            let scalar = run(&mut Filter::default(), limit, 69).unwrap();
            assert_eq!(run(&mut batch, limit, 69).unwrap(), scalar);
            assert_eq!(batch.calls.iter().sum::<usize>(), limit.min(23) * 3);
            if limit == usize::MAX {
                assert_eq!(batch.calls, [32, 32, 5]);
            }
        }
    }
    #[test]
    fn bad_mask_failing_callback_and_shared_budget_abort() {
        let mut f = Filter {
            batch: true,
            invalid: true,
            ..Default::default()
        };
        assert_eq!(
            run(&mut f, 2, 69).unwrap_err().code,
            "INVALID_CANDIDATE_MASK"
        );
        let mut f = Filter {
            batch: true,
            fail: true,
            ..Default::default()
        };
        assert_eq!(run(&mut f, usize::MAX, 69).unwrap_err().code, "LATE");
        assert_eq!(f.calls, [32, 32]);
        let mut f = Filter {
            batch: true,
            ..Default::default()
        };
        assert_eq!(
            run(&mut f, usize::MAX, 68).unwrap_err().code,
            "BUDGET_EXCEEDED"
        );
    }
}
