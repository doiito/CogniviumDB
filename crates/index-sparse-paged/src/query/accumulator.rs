//! Keep one long, ordered posting list contiguous. The tree owns every other ID.
use super::{
    CommitSeq, PagedWeightedPosting, ResourceId, Result, Scores, accumulate_overlay,
    accumulate_posting, check_new_score, corrupt, merge_score,
};
use std::iter::Peekable;

type Value = (f64, CommitSeq);
type Row = (ResourceId, Value);

#[derive(Default)]
pub(super) struct Accumulator {
    tree: Scores,
    run: Vec<Row>,
}

impl Accumulator {
    pub(super) fn len(&self) -> usize {
        self.tree.len() + self.run.len()
    }

    // Only a full, unmasked term can fill the reservation. Its declared length
    // must fit even if every ID is new. All remaining slots belong to the tree.
    pub(super) fn begin_term(
        &mut self,
        count: u32,
        cap: u64,
        unmasked: bool,
        slot: u32,
    ) -> Term<'_> {
        let count = count as usize;
        let mut append = false;
        if unmasked
            && self.run.is_empty()
            && count >= 512
            && self.tree.len() <= count / 4
            && count as u64 <= cap.saturating_sub(self.tree.len() as u64)
            && slot as usize >= size_of::<Row>()
        {
            let mut run = Vec::new();
            if run.try_reserve_exact(count).is_ok() && run.capacity() == count {
                self.run = run;
                append = true;
            }
        }
        Term {
            acc: self,
            append,
            next: 0,
            cap,
        }
    }

    pub(super) fn overlay(
        &mut self,
        posting: &PagedWeightedPosting,
        weight: f32,
        cap: u64,
    ) -> Result<()> {
        if let Ok(i) = self
            .run
            .binary_search_by(|(key, _)| key.cmp(&posting.resource_id))
        {
            return merge_score(
                &mut self.run[i].1,
                posting.source_commit,
                f64::from(posting.weight) * f64::from(weight),
            );
        }
        accumulate_overlay(&mut self.tree, posting, weight, cap - self.run.len() as u64)
    }
}

pub(super) struct Term<'a> {
    acc: &'a mut Accumulator,
    append: bool,
    next: usize,
    cap: u64,
}

impl Term<'_> {
    pub(super) fn add(&mut self, posting: PagedWeightedPosting, weight: f32) -> Result<()> {
        let Accumulator { run, tree } = &mut *self.acc;
        if self.append {
            if run.len() == run.capacity() {
                return Err(corrupt("posting count exceeds its declared extent"));
            }
            let contribution = f64::from(posting.weight) * f64::from(weight);
            let value = if let Some(mut earlier) = tree.remove(&posting.resource_id) {
                merge_score(&mut earlier, posting.source_commit, contribution)?;
                earlier
            } else {
                check_new_score(false, contribution)?;
                (contribution, posting.source_commit)
            };
            run.push((posting.resource_id, value));
            return Ok(());
        }
        // Page and extent validation require strictly increasing IDs. Walk
        // nearby hits directly, using a binary search across larger gaps.
        if self.next < run.len() {
            let id = &posting.resource_id;
            if run[self.next].0 < *id {
                self.next += 1;
                if self.next < run.len() && run[self.next].0 < *id {
                    self.next += run[self.next..].partition_point(|(key, _)| key < id);
                }
            }
            if self.next < run.len() && &run[self.next].0 == id {
                let value = &mut run[self.next].1;
                self.next += 1;
                return merge_score(
                    value,
                    posting.source_commit,
                    f64::from(posting.weight) * f64::from(weight),
                );
            }
        }
        accumulate_posting(tree, posting, weight, self.cap - run.len() as u64)
    }
}

pub(super) struct Ordered {
    run: std::vec::IntoIter<Row>,
    tree: Peekable<std::collections::btree_map::IntoIter<ResourceId, Value>>,
}

impl IntoIterator for Accumulator {
    type Item = Row;
    type IntoIter = Ordered;

    fn into_iter(self) -> Ordered {
        Ordered {
            run: self.run.into_iter(),
            tree: self.tree.into_iter().peekable(),
        }
    }
}

impl Iterator for Ordered {
    type Item = Row;
    fn next(&mut self) -> Option<Row> {
        let Some(a) = self.run.as_slice().first() else {
            return self.tree.next();
        };
        if self.tree.len() != 0 && self.tree.peek().is_some_and(|b| b.0 < a.0) {
            self.tree.next()
        } else {
            self.run.next()
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.tree.len() + self.run.len();
        (n, Some(n))
    }
}
impl ExactSizeIterator for Ordered {}
