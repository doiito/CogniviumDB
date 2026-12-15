//! Keep only a bounded prefix while still validating every matching document.
use std::cmp::Ordering;

use super::{ResourceId, Result, corrupt};

type Hit = (ResourceId, f32);

pub(super) struct RankedHits {
    hits: Vec<Hit>,
    limit: usize,
    window: usize,
}

impl RankedHits {
    pub(super) fn new(candidates: usize, limit: usize) -> Self {
        debug_assert_ne!(limit, 0);
        Self {
            // Phrase matching can reject most candidates before scoring.
            hits: Vec::with_capacity(candidates.min(limit)),
            limit,
            window: candidates.min(limit.saturating_mul(2)),
        }
    }

    pub(super) fn push(&mut self, id: String, score: f32) -> Result<()> {
        if !score.is_finite() {
            return Err(corrupt("BM25 score is non-finite"));
        }
        let id = ResourceId::parse(id).map_err(|_| corrupt("candidate resource ID is invalid"))?;
        if self.hits.len() == self.window {
            self.keep_best();
        }
        if self.hits.len() == self.hits.capacity() {
            self.hits.reserve_exact(self.window - self.hits.len());
        }
        self.hits.push((id, score));
        Ok(())
    }

    fn keep_best(&mut self) {
        if self.hits.len() > self.limit {
            // Every discarded hit already has at least limit better hits.
            self.hits.select_nth_unstable_by(self.limit, rank);
            self.hits.truncate(self.limit);
        }
    }

    pub(super) fn finish(mut self) -> Vec<Hit> {
        self.keep_best();
        // A single tenant's candidate map emits each resource ID once.
        self.hits.sort_unstable_by(rank);
        self.hits
    }
}

// Match bm25_core::sort_ranked, including its deterministic tie break.
fn rank(left: &Hit, right: &Hit) -> Ordering {
    right
        .1
        .total_cmp(&left.1)
        .then_with(|| left.0.cmp(&right.0))
}

#[cfg(test)]
mod tests;
