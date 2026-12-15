//! Per-source state for RELATED. Reaching an ordinal again at another
//! depth can require more edge checks, but never a second terminal output.
use super::{Result, query_budget_exceeded};
use std::collections::{BTreeMap, btree_map::Entry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Visit {
    pub(super) emit: bool,
    pub(super) enqueue: bool,
}

pub(super) struct Visits {
    max_hops: u8,
    // These are positions in a bounded query directory, not persistent IDs.
    // Presence means the first terminal decision has already been made.
    depths: BTreeMap<u32, u8>,
}

fn position(index: usize) -> Result<u32> {
    u32::try_from(index).map_err(|_| query_budget_exceeded())
}

impl Visits {
    pub(super) fn new(start: usize, max_hops: u8) -> Result<Self> {
        if !(1..=8).contains(&max_hops) {
            return Err(query_budget_exceeded());
        }
        let mut depths = BTreeMap::new();
        if max_hops > 1 {
            depths.insert(position(start)?, 1);
        }
        Ok(Self { max_hops, depths })
    }

    /// The caller offers each authorized, distinct non-self neighbor in
    /// order. Reserve only new work and commit no changes on rejection.
    pub(super) fn record(
        &mut self,
        neighbor: usize,
        depth: u8,
        admit: impl FnOnce(Visit) -> Result<()>,
    ) -> Result<Visit> {
        debug_assert!((1..=self.max_hops).contains(&depth));
        if self.max_hops == 1 {
            // Exactly one expansion. The ordered posting union already
            // removed duplicates and the source.
            let step = Visit {
                emit: true,
                enqueue: false,
            };
            admit(step)?;
            return Ok(step);
        }
        let entry = self.depths.entry(position(neighbor)?);
        let bit = if depth < self.max_hops {
            1_u8 << depth
        } else {
            0
        };
        let step = match &entry {
            Entry::Vacant(_) => Visit {
                emit: true,
                enqueue: bit != 0,
            },
            Entry::Occupied(seen) => Visit {
                emit: false,
                enqueue: bit & !*seen.get() != 0,
            },
        };
        if step.emit || step.enqueue {
            admit(step)?;
            *entry.or_insert(0) |= bit;
        }
        Ok(step)
    }
}

#[cfg(test)]
mod tests;
