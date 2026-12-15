use super::{CsrCscTopology, TopologyEdge, TopologyParts, compact};

#[test]
fn original_wide_parts_still_support_struct_literals_and_destructuring() {
    let offsets = vec![0_u64; 2];
    let parts = TopologyParts::<u32, u32> {
        vertices: vec![1],
        edges: vec![],
        csr_offsets: offsets.clone(),
        csr_edge_ordinals: vec![],
        csc_offsets: offsets.clone(),
        csc_edge_ordinals: vec![],
    };
    let topology = CsrCscTopology::from_parts(parts).unwrap();
    let TopologyParts {
        csr_offsets,
        csc_offsets,
        ..
    } = topology.into_parts();
    assert_eq!(csr_offsets, offsets);
    assert_eq!(csc_offsets, offsets);
}

#[test]
fn equal_bidirectional_slices_and_half_the_resident_offset_capacity() {
    for vertices in [0_u32, 1, 257, 65_536] {
        let mut input = Vec::new();
        for v in 0..vertices {
            let (source, destination) = if v % 2 == 0 { (0, Some(v)) } else { (v, None) };
            for _ in 0..=u32::from(v.is_multiple_of(11)) {
                input.push(TopologyEdge {
                    id: input.len() as u32,
                    source,
                    destination,
                });
            }
        }
        input.reverse();
        let original = CsrCscTopology::build(input.clone()).unwrap();
        let graph = compact::CsrCscTopology::build(input).unwrap();
        let before = original.parts();
        let after = graph.parts();
        assert_eq!(graph.vertex_count(), vertices as usize);
        assert_eq!(before.vertices, after.vertices);
        assert_eq!(before.edges, after.edges);
        assert_eq!(before.csr_edge_ordinals, after.csr_edge_ordinals);
        assert_eq!(before.csc_edge_ordinals, after.csc_edge_ordinals);
        for (wide, narrow) in [
            (&before.csr_offsets, &after.csr_offsets),
            (&before.csc_offsets, &after.csc_offsets),
        ] {
            assert_eq!(wide.len(), vertices as usize + 1);
            assert!(
                wide.iter()
                    .copied()
                    .eq(narrow.iter().copied().map(u64::from))
            );
        }
        let wide_bytes =
            (before.csr_offsets.capacity() + before.csc_offsets.capacity()) * size_of::<u64>();
        let compact_bytes =
            (after.csr_offsets.capacity() + after.csc_offsets.capacity()) * size_of::<u32>();
        assert_eq!(wide_bytes, compact_bytes * 2);
        assert_eq!(compact_bytes, (vertices as usize + 1) * 8);
        let restored = compact::CsrCscTopology::from_parts(after.clone()).unwrap();
        assert_eq!(restored, graph);
        for v in 0..=vertices {
            assert_eq!(original.outgoing(&v), restored.outgoing(&v));
            assert_eq!(original.incoming(&v), restored.incoming(&v));
        }
        println!(
            "vertices={vertices} edges={} adjacent={} wide_bytes={wide_bytes} compact_bytes={compact_bytes}",
            graph.edge_count(),
            graph.adjacency_count()
        );
    }
}

#[test]
fn rejects_decreasing_boundaries_bad_terminal_offsets_and_wrong_ordinals() {
    let original = compact::CsrCscTopology::build(vec![
        TopologyEdge {
            id: 0,
            source: 0,
            destination: Some(1),
        },
        TopologyEdge {
            id: 1,
            source: 1,
            destination: Some(2),
        },
    ])
    .unwrap()
    .into_parts();
    for case in 0..7 {
        let mut bad = original.clone();
        match case {
            0 => bad.csr_offsets[0] = 1,
            1 => bad.csr_offsets[2] = 0,
            2 => bad.csc_offsets[3] = u32::MAX,
            3 => bad.csr_edge_ordinals[1] = 0,
            4 => bad.csc_edge_ordinals[0] = u32::MAX,
            5 => bad.csr_offsets.clear(),
            _ => bad.csc_offsets[1] = 1,
        }
        assert_eq!(
            compact::CsrCscTopology::from_parts(bad).unwrap_err().code,
            "GRAPH_TOPOLOGY_CORRUPT"
        );
    }
}
