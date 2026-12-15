use super::*;

// Hand-encode a pre-existing artifact without invoking the current writer.
// The second edge has no destination, so the two terminal offsets differ.
fn original_bytes(legacy: bool) -> (Vec<u8>, [usize; 2]) {
    let mut data = if legacy {
        b"CGGTOP01".to_vec()
    } else {
        b"CGGTOP02".to_vec()
    };
    if !legacy {
        for count in [2_u64, 2, 2, 2, 2, 2, 3, 2, 3, 1] {
            data.extend(count.to_le_bytes());
        }
    }
    let key = |data: &mut Vec<u8>, id: u8| {
        data.extend(1_u32.to_le_bytes());
        data.push(b't');
        data.extend(1_u32.to_le_bytes());
        data.push(id);
    };
    data.extend(2_u64.to_le_bytes());
    key(&mut data, b'a');
    key(&mut data, b'b');
    data.extend(2_u64.to_le_bytes());
    key(&mut data, b'x');
    data.extend(0_u32.to_le_bytes());
    data.push(1);
    data.extend(1_u32.to_le_bytes());
    key(&mut data, b'y');
    data.extend(0_u32.to_le_bytes());
    data.push(0);
    let csr = data.len() + 8;
    for value in [3_u64, 0, 2, 2, 2] {
        data.extend(value.to_le_bytes());
    }
    data.extend(0_u32.to_le_bytes());
    data.extend(1_u32.to_le_bytes());
    let csc = data.len() + 8;
    for value in [3_u64, 0, 0, 1, 1] {
        data.extend(value.to_le_bytes());
    }
    data.extend(0_u32.to_le_bytes());
    (data, [csr, csc])
}

#[test]
fn original_files_reopen_with_compact_offsets_and_reencode_identically() {
    let config = GraphConfig::default();
    let (v2, _) = original_bytes(false);
    for legacy in [false, true] {
        let (data, _) = original_bytes(legacy);
        let graph = decode_topology(&data, &config).unwrap();
        let parts = graph.parts();
        assert_eq!(parts.csr_offsets, [0_u32, 2, 2]);
        assert_eq!(parts.csc_offsets, [0_u32, 0, 1]);
        assert_eq!(parts.csr_offsets.capacity(), 3);
        assert_eq!(parts.csc_offsets.capacity(), 3);
        assert_eq!(graph.outgoing(&parts.vertices[0]), &[0, 1]);
        assert_eq!(graph.incoming(&parts.vertices[1]), &[0]);
        assert_eq!(
            topology_shape(parts).unwrap(),
            inspect_topology(&data, &config).unwrap()
        );
        assert_eq!(encode_topology(&graph).unwrap(), v2);
    }
}

#[test]
fn high_bits_in_either_direction_never_truncate_to_an_accepted_offset() {
    let config = GraphConfig::default();
    for legacy in [true, false] {
        let (data, starts) = original_bytes(legacy);
        for start in starts {
            for position in [start, start + 8, start + 16] {
                let mut bad = data.clone();
                bad[position + 4] = 1;
                assert_eq!(
                    decode_topology(&bad, &config).unwrap_err().code,
                    "GRAPH_INDEX_CORRUPT"
                );
                assert!(decode_topology(&data[..position + 7], &config).is_err());
            }
        }
    }
}

#[test]
fn word_conversion_accepts_maximum_and_rejects_the_next_value() {
    for value in [0_u64, u64::from(u32::MAX), 1_u64 << 32, u64::MAX] {
        let mut data = TOPOLOGY_MAGIC_V1.to_vec();
        data.extend(1_u64.to_le_bytes());
        data.extend(value.to_le_bytes());
        let mut reader = Reader::new(&data, TOPOLOGY_MAGIC_V1).unwrap();
        match u32::try_from(value) {
            Ok(expected) => assert_eq!(reader.offsets(1).unwrap(), [expected]),
            Err(_) => assert_eq!(reader.offsets(1).unwrap_err().code, "GRAPH_INDEX_CORRUPT"),
        }
    }
}
