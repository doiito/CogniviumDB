use super::*;

fn route(first: &str, last: &str, offset: u64, ordinal: u64) -> RouteEntry {
    RouteEntry {
        first_key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: first.into(),
        }
        .encode()
        .unwrap(),
        last_key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: last.into(),
        }
        .encode()
        .unwrap(),
        offset,
        bytes: 256,
        ordinal,
        record_count: 4,
        child_crc: ordinal as u32 * 17,
    }
}

#[test]
fn leaf_and_branch_nodes_round_trip_with_complete_key_fences() {
    let leaf = TreeNode {
        table: RetentionTable::Claim,
        level: 0,
        ordinal: 1,
        next_leaf_offset: 4_096,
        next_leaf_bytes: 512,
        entries: vec![route("a", "b", 128, 1), route("c", "d", 384, 2)],
    };
    let bytes = encode_tree_node(&leaf, NodeLimits::default()).unwrap();
    assert_eq!(
        decode_tree_node(&bytes, RetentionTable::Claim, NodeLimits::default()).unwrap(),
        leaf
    );
    assert_eq!(
        blake3::hash(&bytes).to_hex().to_string(),
        "40a5a1ce145364916cde1d21d9b10e217dd67673f19c92533a2b67ffb2c6472f"
    );

    let branch = TreeNode {
        level: 1,
        next_leaf_offset: 0,
        next_leaf_bytes: 0,
        ..leaf
    };
    let bytes = encode_tree_node(&branch, NodeLimits::default()).unwrap();
    assert_eq!(
        decode_tree_node(&bytes, RetentionTable::Claim, NodeLimits::default()).unwrap(),
        branch
    );
}

#[test]
fn node_rejects_overlap_wrong_table_limits_and_every_integrity_region() {
    let node = TreeNode {
        table: RetentionTable::Claim,
        level: 0,
        ordinal: 7,
        next_leaf_offset: 0,
        next_leaf_bytes: 0,
        entries: vec![route("a", "b", 128, 1), route("c", "d", 384, 2)],
    };
    let bytes = encode_tree_node(&node, NodeLimits::default()).unwrap();
    assert!(decode_tree_node(&bytes, RetentionTable::Evidence, NodeLimits::default()).is_err());
    for offset in [0_usize, 20, 68, 80, 100, bytes.len() - 1] {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(decode_tree_node(&damaged, RetentionTable::Claim, NodeLimits::default()).is_err());
    }

    let mut overlapping = node.clone();
    overlapping.entries[1].first_key = overlapping.entries[0].last_key.clone();
    assert!(encode_tree_node(&overlapping, NodeLimits::default()).is_err());
    let mut gap = node.clone();
    gap.entries[1].offset += 1;
    assert!(encode_tree_node(&gap, NodeLimits::default()).is_err());
    assert!(
        encode_tree_node(
            &node,
            NodeLimits {
                maximum_entries: 1,
                ..NodeLimits::default()
            }
        )
        .is_err()
    );
    let invalid_branch = TreeNode {
        level: 1,
        next_leaf_offset: 4_096,
        next_leaf_bytes: 512,
        ..node
    };
    assert!(encode_tree_node(&invalid_branch, NodeLimits::default()).is_err());
}
