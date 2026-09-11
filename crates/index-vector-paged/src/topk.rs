use std::cmp::Ordering;
use std::collections::BinaryHeap;

use cognivium_types::{ResourceId, ScoredId};

#[derive(Debug, Clone)]
struct Ranked {
    id: ResourceId,
    score: f32,
}

impl PartialEq for Ranked {
    fn eq(&self, other: &Self) -> bool {
        self.score.to_bits() == other.score.to_bits() && self.id == other.id
    }
}

impl Eq for Ranked {}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.id.cmp(&other.id))
    }
}

#[derive(Debug)]
pub(crate) struct StableTopK {
    limit: usize,
    values: BinaryHeap<Ranked>,
}

impl StableTopK {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            values: BinaryHeap::with_capacity(limit.saturating_add(1)),
        }
    }

    pub(crate) fn insert(&mut self, id: ResourceId, score: f32) {
        self.values.push(Ranked { id, score });
        if self.values.len() > self.limit {
            self.values.pop();
        }
    }

    pub(crate) fn finish(self) -> Vec<ScoredId> {
        let mut values = self.values.into_vec();
        values.sort_by(|left, right| {
            right
                .score
                .total_cmp(&left.score)
                .then_with(|| left.id.cmp(&right.id))
        });
        values
            .into_iter()
            .map(|value| ScoredId {
                id: value.id,
                score: value.score,
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_best_scores_with_stable_id_ties() {
        let mut top = StableTopK::new(3);
        for (id, score) in [("z", 2.0), ("c", 1.0), ("a", 1.0), ("b", 1.0)] {
            top.insert(ResourceId::parse(id).unwrap(), score);
        }
        let result = top.finish();
        assert_eq!(result[0].id.as_str(), "z");
        assert_eq!(result[1].id.as_str(), "a");
        assert_eq!(result[2].id.as_str(), "b");
    }
}
