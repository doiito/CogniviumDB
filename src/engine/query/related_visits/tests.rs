use super::{Visit, Visits, query_budget_exceeded};
use std::collections::{BTreeSet, VecDeque};

/// Drive both implementations from the old frontier. Comparing every step
/// also checks which nodes and edges the next authorization batch will see.
fn replay(graph: &[Vec<usize>], start: usize, hops: u8) -> (usize, usize) {
    let mut visits = Visits::new(start, hops).unwrap();
    let mut visited = BTreeSet::from([(start, 0_u8)]);
    let mut emitted = BTreeSet::new();
    let mut queue = VecDeque::from([(start, 0_u8)]);
    while let Some((id, depth)) = queue.pop_front() {
        let next = depth + 1;
        for &neighbor in &graph[id] {
            let expected = Visit {
                emit: neighbor != start && emitted.insert(neighbor),
                enqueue: next < hops && visited.insert((neighbor, next)),
            };
            let mut charge = None;
            let step = visits
                .record(neighbor, next, |change| {
                    charge = Some(change);
                    Ok(())
                })
                .unwrap();
            assert_eq!(step, expected);
            assert_eq!(
                charge,
                (expected.emit || expected.enqueue).then_some(expected)
            );
            if expected.enqueue {
                queue.push_back((neighbor, next));
            }
        }
    }
    assert_eq!(
        visits.depths.len(),
        if hops == 1 { 0 } else { emitted.len() + 1 }
    );
    (visited.len() + emitted.len(), visits.depths.len())
}

#[test]
fn all_four_node_directed_graphs_match_frontier_and_charges() {
    for mut bits in 0_u16..4096 {
        let mut graph = vec![vec![]; 4];
        for (src, row) in graph.iter_mut().enumerate() {
            for dst in 0..4 {
                if src != dst {
                    if bits & 1 != 0 {
                        row.push(dst);
                    }
                    bits >>= 1;
                }
            }
        }
        for start in 0..4 {
            for hops in 1..=8 {
                replay(&graph, start, hops);
            }
        }
    }
}

#[test]
fn compact_states_cover_cycles_and_wide_terminal_layers() {
    let chain = |n: usize| {
        (0..n)
            .map(|from| (0..n).filter(|to| from.abs_diff(*to) == 1).collect())
            .collect::<Vec<_>>()
    };
    assert_eq!(replay(&chain(3), 0, 2), (4, 3));
    assert_eq!(replay(&chain(9), 0, 8), (28, 9));
    let ring = [vec![1, 3], vec![0, 2], vec![1, 3], vec![0, 2]];
    assert_eq!(replay(&ring, 0, 8), (18, 4));
    let dense = (0..32)
        .map(|from| (0..32).filter(|to| from != *to).collect())
        .collect::<Vec<_>>();
    assert_eq!(replay(&dense, 0, 8), (255, 32));
    let mut wide = vec![vec![]; 8192];
    wide[0] = vec![1];
    wide[1] = (2..8192).collect();
    assert_eq!(replay(&wide, 0, 2), (8193, 8192));
    assert_eq!(replay(&wide, 1, 1), (8191, 0));
}

#[test]
fn admission_failure_does_not_commit_new_or_revisited_depth() {
    assert!(Visits::new(0, 9).is_err());
    let mut visits = Visits::new(0, 8).unwrap();
    for depth in 1..=7 {
        let before = visits.depths.clone();
        assert!(
            visits
                .record(1, depth, |_| Err(query_budget_exceeded()))
                .is_err()
        );
        assert_eq!(visits.depths, before);
        assert_eq!(
            visits.record(1, depth, |_| Ok(())).unwrap(),
            Visit {
                emit: depth == 1,
                enqueue: true
            }
        );
    }
    assert_eq!(
        visits
            .record(1, 8, |_| panic!("duplicate charged"))
            .unwrap(),
        Visit {
            emit: false,
            enqueue: false
        }
    );
    assert_eq!(
        visits.record(2, 8, |_| Ok(())).unwrap(),
        Visit {
            emit: true,
            enqueue: false
        }
    );
    assert_eq!(visits.depths[&1], 0b1111_1110);
    assert_eq!(visits.depths[&2], 0);
    #[cfg(target_pointer_width = "64")]
    assert!(
        visits
            .record(usize::MAX, 8, |_| panic!("invalid ordinal"))
            .is_err()
    );
}
