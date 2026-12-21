//! Bound the ranking workspace by the largest K residual decoder reservations.
use std::{cmp::Reverse, collections::BinaryHeap};

use super::{MemoryReservation, Result, SharedMemoryBudget, memory_error, memory_overflow};
use crate::{engine::query::evidence_memory::retained_claim_bytes, model::Claim};

pub(super) struct RankingMemory {
    largest: BinaryHeap<Reverse<usize>>,
    owner: MemoryReservation,
    limit: usize,
}

impl RankingMemory {
    pub(super) fn new(memory: &SharedMemoryBudget, limit: usize) -> Result<Self> {
        Ok(Self {
            largest: BinaryHeap::new(),
            owner: memory.reserve(0).map_err(memory_error)?,
            limit,
        })
    }

    // Called only after the decoder and closure reader have finished. Keep
    // all of the original reservation if the retained bound cannot be proven.
    pub(super) fn retain(&mut self, claim: &Claim, owner: &mut MemoryReservation) -> Result<usize> {
        let Ok(retained) = retained_claim_bytes(claim) else {
            return Ok(0);
        };
        self.partition(owner, retained)
    }

    fn partition(&mut self, owner: &mut MemoryReservation, retained: usize) -> Result<usize> {
        let excess = owner.bytes().saturating_sub(retained);
        if excess == 0 || self.limit == 0 {
            return Ok(0);
        }
        // Claim slots fund heap metadata. No allocation based on the request
        // limit alone. At most one new entry per paid source row.
        let increase = if self.largest.len() < self.limit {
            self.largest.try_reserve(1).map_err(|_| memory_overflow())?;
            self.largest.push(Reverse(excess));
            excess
        } else {
            let mut smallest = self
                .largest
                .peek_mut()
                .expect("positive limit and full heap");
            let increase = excess.saturating_sub(smallest.0);
            if increase > 0 {
                *smallest = Reverse(excess);
            }
            increase
        };
        if increase > 0 {
            let mut share = owner.split_off(increase).map_err(memory_error)?;
            self.owner.absorb_from(&mut share).map_err(memory_error)?;
        }
        owner.shrink(excess - increase).map_err(memory_error)?;
        Ok(excess)
    }

    // Ranking truncates the fused candidates before cloning Claims. Thus
    // every possible selected subset fits even when the largest rows lost.
    pub(super) fn transfer(
        mut self,
        mut selected: impl Iterator<Item = usize>,
        result: &mut MemoryReservation,
    ) -> Result<()> {
        let bytes = selected.try_fold(0usize, |sum, extra| {
            sum.checked_add(extra).ok_or_else(memory_overflow)
        })?;
        drop(self.largest);
        let mut transfer = self.owner.split_off(bytes).map_err(memory_error)?;
        result.absorb_from(&mut transfer).map_err(memory_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn largest_residuals_fund_smaller_winners_with_no_readmission() {
        let parent = SharedMemoryBudget::new(10_000);
        let memory = parent.child(20_000);
        let mut ranking = RankingMemory::new(&memory, 2).unwrap();
        let mut fees = Vec::new();
        for (i, (extra, top)) in [
            (300, 300),
            (700, 1000),
            (500, 1200),
            (500, 1200),
            (900, 1600),
        ]
        .into_iter()
        .enumerate()
        {
            let mut owner = memory.reserve(1000 + extra).unwrap();
            assert_eq!(ranking.partition(&mut owner, 1000).unwrap(), extra);
            assert_eq!(owner.bytes(), 1000);
            fees.push(owner);
            assert_eq!(parent.usage().used, 1000 * (i + 1) + top);
        }
        let mut result = memory.reserve(0).unwrap();
        let full = parent.reserve(parent.available_bytes()).unwrap();
        ranking
            .transfer([300, 500].into_iter(), &mut result)
            .unwrap();
        for i in [0, 2] {
            result.absorb_from(&mut fees[i]).unwrap();
        }
        assert_eq!(result.bytes(), 2800);
        drop(full);
        drop(fees);
        assert_eq!(parent.usage().used, 2800);
        drop(result);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn no_unproven_refund_and_invalid_result_never_overdraws_the_account() {
        let memory = SharedMemoryBudget::new(4096);
        let mut ranking = RankingMemory::new(&memory, 1).unwrap();
        let mut fee = memory.reserve(4096).unwrap();
        assert_eq!(ranking.partition(&mut fee, usize::MAX).unwrap(), 0);
        assert_eq!(fee.bytes(), 4096);
        assert_eq!(ranking.partition(&mut fee, 3000).unwrap(), 1096);
        let mut result = memory.reserve(0).unwrap();
        assert!(ranking.transfer([1097].into_iter(), &mut result).is_err());
        assert_eq!(result.bytes(), 0);
        assert_eq!(memory.usage().used, 3000);
        drop(fee);
        assert_eq!(memory.usage().used, 0);
    }
}
