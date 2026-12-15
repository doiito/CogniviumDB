use super::Neighbors;
use std::collections::BTreeSet;

fn reference(current: usize, left: &[usize], right: &[usize]) -> BTreeSet<usize> {
    let mut neighbors = BTreeSet::new();
    for &id in left.iter().chain(right) {
        if id != current {
            neighbors.insert(id);
        }
    }
    neighbors
}

#[test]
fn unions_match_the_materialized_tree_and_charge_raw_positions() {
    let lists: Vec<Vec<usize>> = (0..64)
        .map(|mask| (0..6).filter(|i| mask & (1 << i) != 0).collect())
        .collect();
    for left in &lists {
        for right in &lists {
            for current in 0..=6 {
                let merged = Neighbors::new(current, [Some(left), Some(right)]);
                let exact = 1 + left.len() + right.len();
                let mut count = 1;
                merged.charge(&mut count, exact).unwrap();
                assert_eq!(count, exact);
                assert!(merged.eq(reference(current, left, right)));
                let mut charged = 1;
                let mut reservations = 0;
                let mut batches = merged
                    .admit(&mut charged, exact, || {
                        reservations += 1;
                        Ok(())
                    })
                    .unwrap();
                let actual = batches.next_batch().unwrap_or_default();
                assert_eq!(charged, exact);
                assert_eq!(reservations, actual.len());
                assert!(merged.eq(actual.iter().copied()));
                assert!(batches.next_batch().is_none());
                if exact > 1 {
                    let mut short = 1;
                    assert!(merged.charge(&mut short, exact - 1).is_err());
                }
            }
        }
    }
}

#[test]
fn one_sided_neighbors_handle_high_ordinals_and_overflow() {
    let list = [0, 3, usize::MAX];
    let neighbors = Neighbors::new(3, [None, Some(&list)]);
    assert!(neighbors.eq([0, usize::MAX]));
    let mut count = usize::MAX - 2;
    assert!(neighbors.charge(&mut count, usize::MAX).is_err());
    assert_eq!(Neighbors::new(0, [None, None]).next(), None);
}

#[test]
fn dense_neighbors_stream_in_ordinal_order() {
    let dense = (0..8192).collect::<Vec<_>>();
    let sparse = [0, 16, 8191, 8192];
    for right in [dense.as_slice(), sparse.as_slice(), &[]] {
        let stream = Neighbors::new(16, [Some(&dense), Some(right)]);
        assert!(stream.eq(reference(16, &dense, right)));
    }
}

#[test]
fn governed_batches_preserve_batch_boundaries_and_scratch_order() {
    use crate::engine::query_context::MAXIMUM_DERIVED_RELATIONSHIP_BATCH as BATCH;
    let first = (0..=BATCH * 2 + 1).collect::<Vec<_>>();
    let second = [0, BATCH, BATCH * 2, BATCH * 2 + 2];
    let merged = Neighbors::new(0, [Some(&first), Some(&second)]);
    let mut count = 0;
    let mut batches = merged.admit(&mut count, usize::MAX, || Ok(())).unwrap();
    assert_eq!(count, first.len() + second.len());
    assert_eq!(batches.next_batch().unwrap(), &first[1..=BATCH]);
    assert_eq!(batches.next_batch().unwrap(), &first[BATCH + 1..=2 * BATCH]);
    assert_eq!(
        batches.next_batch().unwrap(),
        &[2 * BATCH + 1, 2 * BATCH + 2]
    );
    assert!(batches.next_batch().is_none());

    // The last neighbor appears only after two overlapping entries and self.
    let edge = Neighbors::new(2, [Some(&[1, 2, 3]), Some(&[1, 2, 3, 4])]);
    for (limit, expected) in [(6, "query execution budget exceeded"), (7, "scratch")] {
        let mut scanned = 0;
        let mut reserved = 0;
        let result = edge.admit(&mut scanned, limit, || {
            reserved += 1;
            if reserved == 3 {
                Err(super::super::Error::InvalidInput("scratch".into()))
            } else {
                Ok(())
            }
        });
        assert!(matches!(result, Err(super::super::Error::InvalidInput(msg)) if msg == expected));
        assert_eq!(scanned, 7);
        assert_eq!(reserved, if limit == 6 { 2 } else { 3 });
    }
}
