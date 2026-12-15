//! Compare the cardinality proof with the original per-edge counts.
use super::{Offset, Result, TopologyEdge, TopologyEntry, corrupt, layout};

type Parts<O> = layout::TopologyParts<u32, u32, O>;
type Graph<O> = layout::CsrCscTopology<u32, u32, O>;

// Fixtures here always have valid offsets and sorted dictionaries. Validate
// the rows independently of the production slice helper, in the original order.
fn counted<O: Offset>(parts: &Parts<O>) -> Result<usize> {
    let mut csr = vec![0_u8; parts.edges.len()];
    let mut csc = vec![0_u8; parts.edges.len()];
    for vertex in 0..parts.vertices.len() {
        for (offsets, values, outgoing, counts) in [
            (&parts.csr_offsets, &parts.csr_edge_ordinals, true, &mut csr),
            (
                &parts.csc_offsets,
                &parts.csc_edge_ordinals,
                false,
                &mut csc,
            ),
        ] {
            let start = offsets[vertex].into() as usize;
            let end = offsets[vertex + 1].into() as usize;
            let row = &values[start..end];
            if row.windows(2).any(|pair| pair[0] >= pair[1]) {
                return Err(corrupt("adjacency slice is not strictly ordered"));
            }
            for &ordinal in row {
                let pos = ordinal as usize;
                let edge = parts
                    .edges
                    .get(pos)
                    .ok_or_else(|| corrupt("adjacency references an invalid edge"))?;
                let endpoint = if outgoing {
                    Some(edge.source_ordinal)
                } else {
                    edge.destination_ordinal
                };
                if endpoint != Some(vertex as u32) {
                    return Err(corrupt("adjacency edge is aligned to the wrong vertex"));
                }
                counts[pos] = counts[pos]
                    .checked_add(1)
                    .ok_or_else(|| corrupt("duplicate edge incidence"))?;
            }
        }
    }
    for (i, edge) in parts.edges.iter().enumerate() {
        if edge.source_ordinal as usize >= parts.vertices.len()
            || edge
                .destination_ordinal
                .is_some_and(|v| v as usize >= parts.vertices.len())
            || csr[i] != 1
            || csc[i] != u8::from(edge.destination_ordinal.is_some())
        {
            return Err(corrupt("edge incidence counts are invalid"));
        }
    }
    Ok(csr.capacity() + csc.capacity())
}

fn enumerate<O: Offset + From<u32>>() {
    // Two vertices, up to two entries per direction. Include invalid ordinal 2.
    let mut layouts = vec![vec![]];
    for a in 0..=2 {
        layouts.push(vec![a]);
        for b in 0..=2 {
            layouts.push(vec![a, b]);
        }
    }
    let rows: Vec<_> = layouts
        .iter()
        .flat_map(|values| {
            let len = values.len() as u32;
            (0..=len).map(move |split| ([0, split, len].map(O::from), values))
        })
        .collect();
    let edge = |id, variant: u32| TopologyEntry {
        id,
        source_ordinal: variant / 3,
        destination_ordinal: [None, Some(0), Some(1)][(variant % 3) as usize],
    };
    let mut tested = 0;
    let mut valid = 0;
    for endpoints in 0..36 {
        for &(out_offsets, out) in &rows {
            for &(in_offsets, incoming) in &rows {
                let parts = Parts {
                    vertices: vec![0, 1],
                    edges: vec![edge(0, endpoints / 6), edge(1, endpoints % 6)],
                    csr_offsets: out_offsets.to_vec(),
                    csr_edge_ordinals: out.clone(),
                    csc_offsets: in_offsets.to_vec(),
                    csc_edge_ordinals: incoming.clone(),
                };
                let expected = counted(&parts).map(|_| ());
                let current = Graph::from_parts(parts).map(|_| ());
                assert_eq!(current, expected, "endpoints={endpoints} case={tested}");
                tested += 1;
                valid += usize::from(current.is_ok());
            }
        }
    }
    assert_eq!((tested, valid), (41_616, 36));
    println!("width={} cases={tested} accepted={valid}", size_of::<O>());
}

#[test]
fn exhaustive_wide_incidence_equivalence() {
    enumerate::<u64>();
}

#[test]
fn exhaustive_compact_incidence_equivalence() {
    enumerate::<u32>();
}

#[test]
fn endpoint_errors_and_slice_precedence() {
    let empty = Parts::<u32> {
        vertices: vec![0],
        edges: vec![TopologyEntry {
            id: 0,
            source_ordinal: 0,
            destination_ordinal: Some(0),
        }],
        csr_offsets: vec![0, 0],
        csr_edge_ordinals: vec![],
        csc_offsets: vec![0, 0],
        csc_edge_ordinals: vec![],
    };
    let check = |parts: Parts<u32>, reason: &str| {
        assert_eq!(counted(&parts).unwrap_err(), corrupt(reason));
        assert_eq!(Graph::from_parts(parts).unwrap_err(), corrupt(reason));
    };
    for (src, dst) in [(0, Some(0)), (u32::MAX, None), (0, Some(u32::MAX))] {
        let mut parts = empty.clone();
        parts.edges[0].source_ordinal = src;
        parts.edges[0].destination_ordinal = dst;
        check(parts.clone(), "edge incidence counts are invalid");
        // The missing CSR entry must not hide the malformed CSC row.
        parts.csc_offsets[1] = 1;
        parts.csc_edge_ordinals.push(u32::MAX);
        check(parts.clone(), "adjacency references an invalid edge");
        parts.csc_offsets[1] = 2;
        parts.csc_edge_ordinals.push(u32::MAX);
        check(parts, "adjacency slice is not strictly ordered");
    }
}

#[test]
fn counted_workspace_for_empty_parallel_and_skewed_graphs() {
    for edges in [0_u32, 1, 257, 65_536] {
        let input = (0..edges)
            .map(|id| TopologyEdge {
                id,
                source: 0,
                destination: (id % 3 != 1).then_some(id % 17),
            })
            .collect();
        let graph = Graph::<u32>::build(input).unwrap();
        let bytes = counted(graph.parts()).unwrap();
        assert_eq!(bytes, 2 * edges as usize);
        let restored = Graph::from_parts(graph.into_parts()).unwrap();
        restored.verify().unwrap();
        assert_eq!(restored.outgoing(&0).len(), edges as usize);
        println!("edges={edges} counted_array_bytes={bytes}");
    }
}
