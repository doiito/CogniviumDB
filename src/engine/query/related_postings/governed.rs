//! Preserve the original posting order for admission, then present sorted
//! distinct neighbors to the unchanged edge authorizer in bounded batches.
use super::super::{Error, Result, consume_query_scan};
use super::Neighbors;
use crate::engine::query_context::MAXIMUM_DERIVED_RELATIONSHIP_BATCH;

pub(in crate::engine::query) struct GovernedBatches<'a> {
    neighbors: Neighbors<'a>,
    ordinals: Vec<usize>,
}

impl<'a> Neighbors<'a> {
    pub(in crate::engine::query) fn admit(
        self,
        expanded: &mut usize,
        limit: usize,
        mut reserve: impl FnMut() -> Result<()>,
    ) -> Result<GovernedBatches<'a>> {
        let mut count = 0_usize;
        for &id in self.left {
            consume_query_scan(expanded, limit)?;
            if id != self.current {
                reserve()?;
                count += 1;
            }
        }
        // Both postings are strictly increasing. This cursor replaces the
        // old membership test without reordering scan and scratch failures.
        let mut left = self.left.iter().copied().peekable();
        for &id in self.right {
            consume_query_scan(expanded, limit)?;
            while left.peek().is_some_and(|&seen| seen < id) {
                left.next();
            }
            if id != self.current && left.peek() != Some(&id) {
                reserve()?;
                count += 1;
            }
        }
        let mut ordinals = Vec::new();
        ordinals
            .try_reserve_exact(count.min(MAXIMUM_DERIVED_RELATIONSHIP_BATCH))
            .map_err(|_| Error::Backpressure {
                code: "SECURITY_QUERY_BUDGET".into(),
                message: "related neighbor batch allocation failed".into(),
            })?;
        Ok(GovernedBatches {
            neighbors: self,
            ordinals,
        })
    }
}

impl GovernedBatches<'_> {
    pub(in crate::engine::query) fn next_batch(&mut self) -> Option<&[usize]> {
        self.ordinals.clear();
        self.ordinals.extend(
            self.neighbors
                .by_ref()
                .take(MAXIMUM_DERIVED_RELATIONSHIP_BATCH),
        );
        (!self.ordinals.is_empty()).then_some(&self.ordinals)
    }
}
