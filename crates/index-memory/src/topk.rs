//! Keep borrowed IDs only until the final candidate set is known.
use super::*;
use std::cmp::Ordering;
use std::collections::BinaryHeap;

#[derive(Debug)]
struct Hit<'a> {
    id: &'a str,
    score: f32,
}

// Descending score, then ascending ID. The worst retained row is at
// the heap root, and into_sorted_vec gives the provider's output order.
impl Ord for Hit<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .score
            .total_cmp(&self.score)
            .then_with(|| self.id.cmp(other.id))
    }
}
impl PartialOrd for Hit<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Hit<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Hit<'_> {}

pub(super) fn ranked(
    data: &Data,
    tenant: &str,
    limit: usize,
    budget: &ResourceBudget,
    score: impl Fn(&str, &Document) -> Option<f32>,
) -> Result<Vec<(ResourceId, f32)>> {
    budget.check_deadline()?;
    if limit == 0 {
        return Ok(Vec::new());
    }
    // Do not allocate based on a caller-provided limit. A short candidate
    // budget fails atomically at the first provably unaffordable result.
    let mut heap = BinaryHeap::new();
    let start = (tenant.to_owned(), String::new());
    for (i, ((owner, id), doc)) in data.documents.range(start..).enumerate() {
        if i % 256 == 0 {
            budget.check_deadline()?;
        }
        if owner != tenant {
            break;
        }
        let Some(score) = score(id, doc) else {
            continue;
        };
        let hit = Hit { id, score };
        if heap.len() < limit {
            budget.ensure_candidates(heap.len() + 1)?;
            heap.push(hit);
        } else if heap.peek().is_some_and(|worst| &hit < worst) {
            *heap.peek_mut().expect("full nonempty heap") = hit;
        }
    }
    budget.check_deadline()?;
    Ok(heap
        .into_sorted_vec()
        .into_iter()
        .map(|hit| (valid_id(hit.id), hit.score))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cognivium_common::Deadline;
    use std::time::Duration;

    fn data() -> Data {
        let mut rows = Data::default();
        for i in 0..1024_u32 {
            let owner = if i % 5 == 0 { "other" } else { "tenant" };
            let score = match i % 31 {
                0 => -0.0,
                1 => 0.0,
                2 => f32::NEG_INFINITY,
                3 => f32::INFINITY,
                4 => f32::NAN,
                _ => (i % 7) as f32,
            };
            rows.documents.insert(
                (owner.into(), format!("节点:{i}")),
                Document {
                    fields: BTreeMap::new(),
                    text: String::new(),
                    vector: vec![score],
                },
            );
        }
        rows
    }

    #[test]
    fn bounded_selection_matches_complete_order_with_ties_and_foreign_rows() {
        let data = data();
        let score = |id: &str, doc: &Document| (!id.ends_with('4')).then_some(doc.vector[0]);
        let mut reference: Vec<_> = data
            .documents
            .iter()
            .filter(|((owner, _), _)| owner == "tenant")
            .filter_map(|((_, id), doc)| score(id, doc).map(|s| (valid_id(id), s)))
            .collect();
        reference.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for limit in [0, 1, 5, 37, 255, reference.len(), usize::MAX] {
            let expected = &reference[..limit.min(reference.len())];
            let work = ResourceBudget::new(expected.len(), 0, Deadline::unbounded());
            let actual = ranked(&data, "tenant", limit, &work, score).unwrap();
            assert_eq!(actual.len(), expected.len());
            for (a, b) in actual.iter().zip(expected) {
                assert_eq!(a.0, b.0);
                assert_eq!(a.1.to_bits(), b.1.to_bits());
            }
            assert_eq!(work.remaining_candidates(), expected.len());
        }
    }

    #[test]
    fn insufficient_or_expired_work_never_returns_partial_rankings() {
        let data = data();
        let budget = ResourceBudget::new(4, 0, Deadline::unbounded());
        assert_eq!(
            ranked(&data, "tenant", 5, &budget, |_, _| Some(0.0))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(budget.remaining_candidates(), 4);
        let expired = ResourceBudget::new(5, 0, Deadline::after(Duration::ZERO));
        assert!(ranked(&data, "tenant", 5, &expired, |_, _| panic!("expired")).is_err());
    }
}
