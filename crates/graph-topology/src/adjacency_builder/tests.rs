use crate::{CsrCscTopology, TopologyEdge};
use std::cell::Cell;

type AdjacencyBuilder = super::AdjacencyBuilder<u64>;

fn old_layout(rows: Vec<Vec<u32>>) -> (Vec<u64>, Vec<u32>) {
    let mut offsets = vec![0];
    let mut ordinals = Vec::new();
    for row in rows {
        ordinals.extend(row);
        offsets.push(ordinals.len() as u64);
    }
    (offsets, ordinals)
}

#[test]
fn continuous_arrays_match_both_original_directions_on_skew_and_gaps() {
    for vertices in [0_u32, 1, 257, 65_536] {
        let mut input = Vec::new();
        let mut csr = vec![Vec::new(); vertices as usize];
        let mut csc = vec![Vec::new(); vertices as usize];
        for v in 0..vertices {
            let (source, destination) = if v % 2 == 0 { (0, Some(v)) } else { (v, None) };
            for _ in 0..=u32::from(v % 11 == 0) {
                let id = input.len() as u32;
                input.push(TopologyEdge {
                    id,
                    source,
                    destination,
                });
                csr[source as usize].push(id);
                if let Some(target) = destination {
                    csc[target as usize].push(id);
                }
            }
        }
        input.reverse();
        let actual = CsrCscTopology::build(input).unwrap();
        let parts = actual.parts();
        let (out_offsets, out_values) = old_layout(csr);
        let (in_offsets, in_values) = old_layout(csc);
        assert_eq!(parts.csr_offsets, out_offsets);
        assert_eq!(parts.csc_offsets, in_offsets);
        assert_eq!(parts.csr_edge_ordinals, out_values);
        assert_eq!(parts.csc_edge_ordinals, in_values);
        for array in [&parts.csr_edge_ordinals, &parts.csc_edge_ordinals] {
            assert_eq!(array.capacity(), array.len());
        }
        println!(
            "vertices={vertices} prior_row_headers={} csr={} csc={}",
            2 * vertices as usize * size_of::<Vec<u32>>(),
            out_values.len(),
            in_values.len()
        );
        assert_eq!(CsrCscTopology::from_parts(parts.clone()).unwrap(), actual);
    }
}

#[test]
fn build_and_reopen_avoid_duplicate_dictionary_copies() {
    thread_local! { static CLONES: Cell<usize> = const { Cell::new(0) }; }
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Key(u32);
    impl Clone for Key {
        fn clone(&self) -> Self {
            CLONES.set(CLONES.get() + 1);
            Self(self.0)
        }
    }
    let input = (0..2_048)
        .map(|id| TopologyEdge {
            id: Key(id),
            source: Key(1),
            destination: Some(Key(id % 8)),
        })
        .collect();
    CLONES.set(0);
    let built = CsrCscTopology::build(input).unwrap();
    assert_eq!(built.vertex_count(), 8);
    let copies = CLONES.replace(0);
    assert_eq!(copies, 2 * built.vertex_count() + built.edge_count());
    let restored = CsrCscTopology::from_parts(built.into_parts()).unwrap();
    assert_eq!(
        CLONES.get(),
        restored.vertex_count() + restored.edge_count()
    );
    println!(
        "vertices=8 edges=2048 build_copies={copies} reopen_copies={}",
        CLONES.get()
    );
}

#[test]
fn invalid_counts_and_positions_fail_before_unbounded_allocation() {
    assert!(AdjacencyBuilder::new(usize::MAX).is_err());
    let mut rows = AdjacencyBuilder::new(2).unwrap();
    assert!(rows.count(2).is_err());
    assert!(rows.place(0, 0).is_err());
    rows.offsets[0] = u64::MAX;
    assert!(rows.count(0).is_err());
    rows.offsets[1] = 1;
    assert!(rows.prepare(1).is_err());
    let mut excessive = AdjacencyBuilder::new(1).unwrap();
    excessive.count(0).unwrap();
    assert!(excessive.prepare(0).is_err());
    assert!(excessive.ordinals.is_empty());
}

#[test]
fn compact_offsets_check_degree_and_total_before_allocating_ordinals() {
    let mut rows = super::AdjacencyBuilder::<u32>::new(2).unwrap();
    rows.offsets[0] = u32::MAX - 1;
    rows.count(0).unwrap();
    assert_eq!(rows.offsets[0], u32::MAX);
    assert_eq!(rows.count(0).unwrap_err().code, "GRAPH_TOPOLOGY_LIMIT");
    assert_eq!(rows.offsets[0], u32::MAX);
    rows.count(1).unwrap();
    assert_eq!(
        rows.prepare(usize::MAX).unwrap_err().code,
        "GRAPH_TOPOLOGY_LIMIT"
    );
    assert!(rows.ordinals.is_empty());
    let mut empty = super::AdjacencyBuilder::<u32>::new(1).unwrap();
    assert_eq!(
        empty.place(0, 0).unwrap_err().code,
        "GRAPH_TOPOLOGY_CORRUPT"
    );
}

#[test]
fn malformed_nonmonotone_and_duplicate_dictionaries_are_rejected() {
    let graph = CsrCscTopology::build(vec![
        TopologyEdge {
            id: 0,
            source: 1,
            destination: Some(2),
        },
        TopologyEdge {
            id: 1,
            source: 2,
            destination: Some(1),
        },
    ])
    .unwrap();
    let mut bad = graph.parts().clone();
    bad.edges[1].id = bad.edges[0].id;
    assert!(CsrCscTopology::from_parts(bad).is_err());
    let mut bad = graph.parts().clone();
    bad.vertices.reverse();
    assert!(CsrCscTopology::from_parts(bad).is_err());
    let mut bad = graph.into_parts();
    bad.csc_offsets[1] = u64::MAX;
    assert!(CsrCscTopology::from_parts(bad).is_err());
}
