//! Exact same total order as sorting the full frontier before each visit.
use cognivium_types::ResourceId;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
pub(super) struct Pending<'a> {
    pub(super) node: usize,
    pub(super) distance: f32,
    pub(super) id: &'a ResourceId,
}

impl Ord for Pending<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // BinaryHeap pops the greatest key. The nearest, lowest ID wins.
        other
            .distance
            .total_cmp(&self.distance)
            .then_with(|| other.id.cmp(self.id))
            .then_with(|| other.node.cmp(&self.node))
    }
}

impl PartialOrd for Pending<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Pending<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Pending<'_> {}
