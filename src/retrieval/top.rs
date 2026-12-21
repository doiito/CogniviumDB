//! Exact fallback retains only the best channel members. IDs are borrowed
//! from the admitted source until the channel is complete.
use std::cmp::Ordering;
use std::collections::BinaryHeap;

#[derive(Debug)]
struct Entry<'a>(&'a str, f32);

impl Ord for Entry<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.1.total_cmp(&self.1).then_with(|| self.0.cmp(other.0))
    }
}
impl PartialOrd for Entry<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Entry<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Entry<'_> {}

#[derive(Default)]
pub(super) struct Top<'a>(BinaryHeap<Entry<'a>>);
impl<'a> Top<'a> {
    pub(super) fn offer(&mut self, id: &'a str, score: f32, k: usize) {
        let item = Entry(id, score);
        if self.0.len() < k {
            self.0.push(item);
        } else if self.0.peek().is_some_and(|worst| &item < worst) {
            *self.0.peek_mut().expect("nonempty heap") = item;
        }
    }
    pub(super) fn finish(self) -> Vec<(String, f32)> {
        self.0
            .into_sorted_vec()
            .into_iter()
            .map(|Entry(id, score)| (id.to_owned(), score))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn matches_full_sort_with_ties_and_special_scores() {
        let keys: Vec<_> = (0..1025)
            .map(|i| format!("编号-{}", i * 89 % 1025))
            .collect();
        for k in [0, 1, 5, 256, 1025, 100_000] {
            let mut heap = Top::default();
            let mut expected = Vec::new();
            for (i, key) in keys.iter().enumerate() {
                let score = [
                    0.0,
                    -0.0,
                    1.0,
                    f32::NAN,
                    -1.0,
                    f32::INFINITY,
                    f32::NEG_INFINITY,
                ][i % 7];
                expected.push((key.clone(), score));
                heap.offer(key, score, k);
                assert!(heap.0.len() <= k);
            }
            expected.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            expected.truncate(k);
            let bits = |values: Vec<(String, f32)>| {
                values
                    .into_iter()
                    .map(|(id, score)| (id, score.to_bits()))
                    .collect::<Vec<_>>()
            };
            assert_eq!(bits(heap.finish()), bits(expected));
        }
    }
}
