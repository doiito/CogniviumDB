use std::{io::Cursor, time::Duration};

use cognivium_common::{Deadline, Digest};

use super::*;

fn configuration() -> TreeConfiguration {
    TreeConfiguration::new(
        AlgorithmKey::blake3_binary_v1(),
        MINIMUM_LEAF_BYTES,
        Vec::new(),
    )
    .unwrap()
}

fn payload(leaves: usize) -> Vec<u8> {
    let length = leaves * MINIMUM_LEAF_BYTES as usize;
    (0..length)
        .map(|ordinal| {
            let value = ordinal as u64;
            value
                .wrapping_mul(0x9e37_79b9_7f4a_7c15)
                .rotate_left((ordinal % 63) as u32) as u8
        })
        .collect()
}

fn build(bytes: &[u8]) -> (TreeBuildReceipt, Vec<u8>) {
    let registry = IntegrityTreeRegistry::with_builtins();
    let plan = TreeBuildPlan::new(
        bytes.len() as u64,
        configuration(),
        &registry,
        TreeLimits::default(),
    )
    .unwrap();
    let mut sidecar = Vec::new();
    let receipt = build_tree(&mut Cursor::new(bytes), &mut sidecar, &plan, &registry).unwrap();
    (receipt, sidecar)
}

fn open_resident(receipt: &TreeBuildReceipt, sidecar: &[u8]) -> TreeIndex {
    TreeIndex::open(
        &mut Cursor::new(sidecar),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
    )
    .unwrap()
}

fn open_paged(receipt: &TreeBuildReceipt, sidecar: &[u8]) -> TreeIndex {
    TreeIndex::open_paged(
        Cursor::new(sidecar.to_vec()),
        receipt.envelope.clone(),
        &IntegrityTreeRegistry::with_builtins(),
        TreeLimits::default(),
        TreePageCacheConfig {
            page_bytes: 4 * 1024,
            slots: 2,
        },
    )
    .unwrap()
}

fn limits() -> TreeDifferenceLimits {
    TreeDifferenceLimits {
        maximum_ranges: 16,
        maximum_compared_nodes: 1_000,
    }
}

fn oracle_ranges(original: &[u8], changed: &[u8]) -> Vec<LeafRange> {
    let leaf_bytes = MINIMUM_LEAF_BYTES as usize;
    let leaf_count = original.len().div_ceil(leaf_bytes);
    let mut ranges: Vec<LeafRange> = Vec::new();
    for ordinal in 0..leaf_count {
        let start = ordinal * leaf_bytes;
        let end = (start + leaf_bytes).min(original.len());
        if original[start..end] != changed[start..end] {
            let ordinal = ordinal as u64;
            if let Some(last) = ranges.last_mut()
                && last.end == ordinal
            {
                last.end += 1;
            } else {
                ranges.push(LeafRange {
                    first: ordinal,
                    end: ordinal + 1,
                });
            }
        }
    }
    ranges
}

#[test]
fn hierarchical_difference_matches_oracle_and_prunes_sparse_subtrees() {
    let mut changed = payload(65);
    let original = changed.clone();
    let leaf_bytes = MINIMUM_LEAF_BYTES as usize;
    for leaf in [1_usize, 17, 18, 64] {
        changed[leaf * leaf_bytes + 7] ^= 0x80;
    }
    let (left_receipt, left_sidecar) = build(&original);
    let (right_receipt, right_sidecar) = build(&changed);
    let left = open_resident(&left_receipt, &left_sidecar);
    let right = open_resident(&right_receipt, &right_sidecar);

    let report = left.difference_report(&right, limits()).unwrap();
    assert_eq!(report.ranges, oracle_ranges(&original, &changed));
    assert_eq!(
        report.ranges,
        vec![
            LeafRange { first: 1, end: 2 },
            LeafRange { first: 17, end: 19 },
            LeafRange { first: 64, end: 65 },
        ]
    );
    assert_eq!(report.differing_leaves, 4);
    assert!(report.compared_nodes < report.leaf_count);
    report.validate().unwrap();

    let encoded = serde_json::to_vec(&report).unwrap();
    let decoded: TreeDifferenceReport = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, report);
    assert_eq!(
        report.report_digest,
        Digest {
            algorithm: "blake3".to_owned(),
            value: "7ee3b148c015b12e2a0330474f6ffddc52ef2e8228c9aea5385b8d741c294ba7".to_owned(),
        }
    );
}

#[test]
fn one_leaf_is_logarithmic_and_dense_changes_visit_every_nonroot_node() {
    let original = payload(65);
    let mut sparse = original.clone();
    sparse[64 * MINIMUM_LEAF_BYTES as usize + 11] ^= 0x10;
    let (left_receipt, left_sidecar) = build(&original);
    let (sparse_receipt, sparse_sidecar) = build(&sparse);
    let left = open_resident(&left_receipt, &left_sidecar);
    let sparse = open_resident(&sparse_receipt, &sparse_sidecar);
    let sparse_report = left.difference_report(&sparse, limits()).unwrap();
    assert_eq!(sparse_report.differing_leaves, 1);
    assert!(sparse_report.compared_nodes <= 14);

    let mut dense_bytes = original.clone();
    for leaf in 0..65 {
        dense_bytes[leaf * MINIMUM_LEAF_BYTES as usize] ^= 0x08;
    }
    let (dense_receipt, dense_sidecar) = build(&dense_bytes);
    let dense = open_resident(&dense_receipt, &dense_sidecar);
    let dense_report = left.difference_report(&dense, limits()).unwrap();
    assert_eq!(dense_report.ranges, oracle_ranges(&original, &dense_bytes));
    assert_eq!(dense_report.differing_leaves, 65);
    assert_eq!(dense_report.compared_nodes, 134);
}

#[test]
fn paged_and_resident_reports_are_identical() {
    let mut changed = payload(33);
    let original = changed.clone();
    let leaf_bytes = MINIMUM_LEAF_BYTES as usize;
    for leaf in [0_usize, 12, 32] {
        changed[leaf * leaf_bytes + 19] ^= 0x40;
    }
    let (left_receipt, left_sidecar) = build(&original);
    let (right_receipt, right_sidecar) = build(&changed);
    let resident_left = open_resident(&left_receipt, &left_sidecar);
    let resident_right = open_resident(&right_receipt, &right_sidecar);
    let paged_left = open_paged(&left_receipt, &left_sidecar);
    let paged_right = open_paged(&right_receipt, &right_sidecar);

    assert_eq!(
        resident_left
            .difference_report(&resident_right, limits())
            .unwrap(),
        paged_left
            .difference_report(&paged_right, limits())
            .unwrap()
    );
}

#[test]
fn difference_limits_deadline_and_shape_fail_closed() {
    let mut changed = payload(17);
    let original = changed.clone();
    let leaf_bytes = MINIMUM_LEAF_BYTES as usize;
    for leaf in [1_usize, 3, 5] {
        changed[leaf * leaf_bytes] ^= 0x20;
    }
    let (left_receipt, left_sidecar) = build(&original);
    let (right_receipt, right_sidecar) = build(&changed);
    let left = open_resident(&left_receipt, &left_sidecar);
    let right = open_resident(&right_receipt, &right_sidecar);
    let complete = left.difference_report(&right, limits()).unwrap();

    left.difference_report(
        &right,
        TreeDifferenceLimits {
            maximum_ranges: 3,
            maximum_compared_nodes: complete.compared_nodes,
        },
    )
    .unwrap();
    let node_error = left
        .difference_report(
            &right,
            TreeDifferenceLimits {
                maximum_ranges: 3,
                maximum_compared_nodes: complete.compared_nodes - 1,
            },
        )
        .unwrap_err();
    assert_eq!(node_error.code, "INTEGRITY_TREE_LIMIT");
    let range_error = left
        .difference_report(
            &right,
            TreeDifferenceLimits {
                maximum_ranges: 2,
                maximum_compared_nodes: 1_000,
            },
        )
        .unwrap_err();
    assert_eq!(range_error.code, "INTEGRITY_TREE_LIMIT");
    assert!(
        left.difference_report(
            &right,
            TreeDifferenceLimits {
                maximum_ranges: 0,
                maximum_compared_nodes: 1,
            },
        )
        .is_err()
    );

    let deadline_error = left
        .difference_report_with_deadline(&right, limits(), Deadline::after(Duration::ZERO))
        .unwrap_err();
    assert_eq!(deadline_error.code, "DEADLINE_EXCEEDED");

    let (different_receipt, different_sidecar) = build(&payload(18));
    let different = open_resident(&different_receipt, &different_sidecar);
    assert!(left.difference_report(&different, limits()).is_err());
}

#[test]
fn equal_roots_need_no_node_reads_and_noncanonical_reports_are_rejected() {
    let bytes = payload(9);
    let (receipt, sidecar) = build(&bytes);
    let left = open_resident(&receipt, &sidecar);
    let right = open_paged(&receipt, &sidecar);
    let report = left.difference_report(&right, limits()).unwrap();
    assert_eq!(report.compared_nodes, 0);
    assert_eq!(report.differing_leaves, 0);
    assert!(report.ranges.is_empty());

    let mut tampered = report.clone();
    tampered.right_root_digest = Digest::blake3(b"different-root");
    tampered.differing_leaves = 2;
    tampered.ranges = vec![
        LeafRange { first: 1, end: 2 },
        LeafRange { first: 2, end: 3 },
    ];
    tampered.report_digest = tampered.canonical_digest();
    assert!(tampered.validate().is_err());
}
