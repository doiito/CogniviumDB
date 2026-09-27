use cognivium_types::TenantId;

use super::*;

fn key(tenant: &str, partition_ordinal: u32) -> PartitionDirectoryKey {
    PartitionDirectoryKey::new(TenantId::parse(tenant).unwrap(), partition_ordinal)
}

fn range(seed: u64) -> PartitionRange {
    PartitionRange {
        record_count: seed + 1,
        fp32_offset: 96 + seed * 1_000,
        fp32_bytes: 800,
        fp32_page_count: 2,
        fp32_first_page_crc32: seed as u32 ^ 0xa5a5_5a5a,
        quant_offset: 128 + seed * 400,
        quant_bytes: 320,
        quant_page_count: 2,
        quant_first_page_crc32: seed as u32 ^ 0x5a5a_a5a5,
    }
}

fn record(tenant: &str, partition_ordinal: u32, seed: u64) -> PartitionDirectoryRecord {
    PartitionDirectoryRecord {
        key: key(tenant, partition_ordinal),
        range: range(seed),
    }
}

fn identity() -> PartitionDirectoryFileIdentity {
    PartitionDirectoryFileIdentity {
        partition_count: 256,
        fp32_data_header_bytes: 96,
        quant_data_header_bytes: 128,
        fp32_data_file_bytes: 100_000_000,
        quant_data_file_bytes: 40_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        quantization_model_digest: *blake3::hash(b"quantization-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

fn contiguous_records(
    tenant_count: u32,
    partitions_per_tenant: u32,
) -> (
    Vec<PartitionDirectoryRecord>,
    PartitionDirectoryFileIdentity,
) {
    let mut fp32_offset = 96_u64;
    let mut quant_offset = 128_u64;
    let mut records = Vec::new();
    for tenant in 0..tenant_count {
        for partition in 0..partitions_per_tenant {
            let record_count = u64::from((partition % 5) + 1);
            let fp32_bytes = 256 + record_count * 32;
            let quant_bytes = 128 + record_count * 8;
            records.push(PartitionDirectoryRecord {
                key: key(&format!("tenant-{tenant:08}"), partition),
                range: PartitionRange {
                    record_count,
                    fp32_offset,
                    fp32_bytes,
                    fp32_page_count: 1,
                    fp32_first_page_crc32: tenant ^ partition ^ 0xa5a5_5a5a,
                    quant_offset,
                    quant_bytes,
                    quant_page_count: 1,
                    quant_first_page_crc32: tenant ^ partition ^ 0x5a5a_a5a5,
                },
            });
            fp32_offset += fp32_bytes;
            quant_offset += quant_bytes;
        }
    }
    let mut identity = identity();
    identity.partition_count = partitions_per_tenant.max(1);
    identity.fp32_data_file_bytes = fp32_offset;
    identity.quant_data_file_bytes = quant_offset;
    (records, identity)
}

#[test]
fn partition_key_uses_tenant_bytes_then_numeric_ordinal() {
    assert!(key("a", 10) < key("a", 200));
    assert!(key("a", u32::MAX) < key("b", 0));
}

#[test]
fn partition_range_is_bound_to_both_data_files_and_partition_count() {
    let identity = identity();
    assert_eq!(
        range(1).validate(&key("tenant", 255), identity).unwrap(),
        range(1)
    );

    let cases = [
        PartitionDirectoryRecord {
            key: key("tenant", 256),
            range: range(1),
        },
        PartitionDirectoryRecord {
            key: key("tenant", 1),
            range: PartitionRange {
                record_count: 0,
                ..range(1)
            },
        },
        PartitionDirectoryRecord {
            key: key("tenant", 1),
            range: PartitionRange {
                fp32_offset: 95,
                ..range(1)
            },
        },
        PartitionDirectoryRecord {
            key: key("tenant", 1),
            range: PartitionRange {
                quant_offset: 127,
                ..range(1)
            },
        },
        PartitionDirectoryRecord {
            key: key("tenant", 1),
            range: PartitionRange {
                fp32_offset: identity.fp32_data_file_bytes - 1,
                ..range(1)
            },
        },
        PartitionDirectoryRecord {
            key: key("tenant", 1),
            range: PartitionRange {
                quant_offset: identity.quant_data_file_bytes - 1,
                ..range(1)
            },
        },
    ];
    for invalid in cases {
        assert_eq!(
            invalid
                .range
                .validate(&invalid.key, identity)
                .unwrap_err()
                .code,
            "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
        );
    }
}

#[test]
fn leaf_round_trip_routes_numeric_ordinals_and_checks_every_byte() {
    let records = vec![
        record("tenant-a", 2, 0),
        record("tenant-a", 10, 1),
        record("tenant-b", 0, 2),
    ];
    let encoded = encode_partition_directory_leaf(&records, 91_000, 16 * 1024).unwrap();
    assert_eq!(encoded.direct_entry_count, 3);
    assert_eq!(encoded.subtree_entry_count, 3);
    assert_eq!(encoded.subtree_record_count, 6);
    let decoded = decode_partition_directory_node(&encoded.bytes, 16 * 1024).unwrap();
    assert_eq!(decoded.kind, PartitionDirectoryNodeKind::Leaf);
    assert_eq!(decoded.next_leaf_offset, 91_000);
    assert_eq!(
        decoded.route(&key("tenant-a", 10)),
        Some(&PartitionDirectoryNodeEntry::Leaf(records[1].clone()))
    );
    assert!(decoded.route(&key("tenant-a", 3)).is_none());

    for offset in 0..encoded.bytes.len() {
        let mut damaged = encoded.bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_partition_directory_node(&damaged, 16 * 1024).is_err(),
            "node byte {offset} was not protected"
        );
    }
}

#[test]
fn duplicate_or_invalid_leaf_records_fail_closed() {
    let duplicate = vec![record("tenant", 1, 0), record("tenant", 1, 1)];
    assert_eq!(
        encode_partition_directory_leaf(&duplicate, 0, 16 * 1024)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
    );
    let invalid = PartitionDirectoryRecord {
        key: key("tenant", 1),
        range: PartitionRange {
            fp32_bytes: 0,
            ..range(0)
        },
    };
    assert!(encode_partition_directory_leaf(&[invalid], 0, 16 * 1024).is_err());
}

#[test]
fn internal_round_trip_preserves_fences_and_subtree_counts() {
    let left =
        encode_partition_directory_leaf(&[record("a", 0, 0), record("a", 1, 1)], 20_000, 16 * 1024)
            .unwrap();
    let right =
        encode_partition_directory_leaf(&[record("b", 0, 2), record("b", 5, 3)], 0, 16 * 1024)
            .unwrap();
    let children = vec![
        PartitionDirectoryChild {
            first_key: left.first_key,
            last_key: left.last_key,
            child_offset: 256,
            child_bytes: left.bytes.len() as u32,
            child_level: 0,
            entry_count: left.subtree_entry_count,
            record_count: left.subtree_record_count,
            child_crc32: left.crc32,
        },
        PartitionDirectoryChild {
            first_key: right.first_key,
            last_key: right.last_key,
            child_offset: 20_000,
            child_bytes: right.bytes.len() as u32,
            child_level: 0,
            entry_count: right.subtree_entry_count,
            record_count: right.subtree_record_count,
            child_crc32: right.crc32,
        },
    ];
    let encoded = encode_partition_directory_internal(1, &children, 16 * 1024).unwrap();
    assert_eq!(encoded.subtree_entry_count, 4);
    assert_eq!(encoded.subtree_record_count, 10);
    let decoded = decode_partition_directory_node(&encoded.bytes, 16 * 1024).unwrap();
    assert_eq!(decoded.kind, PartitionDirectoryNodeKind::Internal);
    assert_eq!(
        decoded.route(&key("b", 3)),
        Some(&PartitionDirectoryNodeEntry::Internal(children[1].clone()))
    );
    assert!(decoded.route(&key("c", 0)).is_none());
}

#[test]
fn empty_file_header_is_canonical_identity_bound_and_fully_protected() {
    let bytes = build_empty_partition_directory_file(16 * 1024, identity()).unwrap();
    assert_eq!(bytes.len(), PARTITION_DIRECTORY_FILE_HEADER_BYTES);
    let summary = inspect_partition_directory_file_header(&bytes, 16 * 1024, identity()).unwrap();
    assert_eq!(summary.entry_count, 0);
    assert_eq!(summary.nodes_digest, *blake3::hash(&[]).as_bytes());
    assert_eq!(
        bytes,
        build_empty_partition_directory_file(16 * 1024, identity()).unwrap()
    );

    let mut wrong = identity();
    wrong.partition_count += 1;
    assert!(inspect_partition_directory_file_header(&bytes, 16 * 1024, wrong).is_err());
    for offset in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            inspect_partition_directory_file_header(&damaged, 16 * 1024, identity()).is_err(),
            "header byte {offset} was not protected"
        );
    }
}

#[test]
fn nonempty_file_header_requires_last_root_and_consistent_counts() {
    let summary = PartitionDirectoryFileSummary {
        entry_count: 10,
        node_count: 1,
        leaf_count: 1,
        tenant_count: 2,
        total_record_count: 100,
        maximum_height: 1,
        file_bytes: 4_352,
        root_offset: 256,
        root_bytes: 4_096,
        root_crc32: 77,
        nodes_digest: *blake3::hash(b"nodes").as_bytes(),
    };
    let bytes = encode_partition_directory_file_header(16 * 1024, identity(), summary).unwrap();
    assert_eq!(
        inspect_partition_directory_file_header(&bytes, 16 * 1024, identity()).unwrap(),
        summary
    );
    assert!(
        encode_partition_directory_file_header(
            16 * 1024,
            identity(),
            PartitionDirectoryFileSummary {
                tenant_count: 11,
                ..summary
            }
        )
        .is_err()
    );
}

#[test]
fn node_and_empty_file_have_frozen_cross_architecture_bytes() {
    let node = encode_partition_directory_leaf(
        &[
            record("tenant-a", 2, 0),
            record("tenant-a", 10, 1),
            record("tenant-b", 0, 2),
        ],
        91_000,
        16 * 1024,
    )
    .unwrap();
    let file = build_empty_partition_directory_file(16 * 1024, identity()).unwrap();
    assert_eq!(
        blake3::hash(&node.bytes).to_hex().as_str(),
        "6c94191826a46957318cc788bc741d34b54e20542951af3b8befec4f910d2c68"
    );
    assert_eq!(
        blake3::hash(&file).to_hex().as_str(),
        "4b9d93696a77aa4fad587b789c9795b0e5f009e9e8fb687fd568f6b8dfa1b142"
    );
}

fn visit_tree(
    bytes: &[u8],
    offset: u64,
    length: u32,
    expected_crc: u32,
    leaves: &mut Vec<(u64, u64)>,
) -> (u64, u64, u64) {
    let start = offset as usize;
    let end = start + length as usize;
    let encoded = &bytes[start..end];
    assert_eq!(cognivium_common::checksum::hash(encoded), expected_crc);
    let node = decode_partition_directory_node(encoded, 16 * 1024).unwrap();
    match node.kind {
        PartitionDirectoryNodeKind::Leaf => {
            leaves.push((offset, node.next_leaf_offset));
            let records = node
                .entries
                .iter()
                .map(|entry| match entry {
                    PartitionDirectoryNodeEntry::Leaf(record) => record.range.record_count,
                    PartitionDirectoryNodeEntry::Internal(_) => {
                        panic!("leaf contains an internal child")
                    }
                })
                .sum();
            (node.entries.len() as u64, records, 1)
        }
        PartitionDirectoryNodeKind::Internal => {
            let mut entries = 0;
            let mut records = 0;
            let mut nodes = 1;
            for entry in node.entries {
                let PartitionDirectoryNodeEntry::Internal(child) = entry else {
                    panic!("internal node contains a leaf");
                };
                assert!(child.child_offset < offset);
                let (child_entries, child_records, child_nodes) = visit_tree(
                    bytes,
                    child.child_offset,
                    child.child_bytes,
                    child.child_crc32,
                    leaves,
                );
                assert_eq!(child_entries, child.entry_count);
                assert_eq!(child_records, child.record_count);
                entries += child_entries;
                records += child_records;
                nodes += child_nodes;
            }
            (entries, records, nodes)
        }
    }
}

#[test]
fn planned_stream_writer_builds_multilevel_tree_and_exact_coverage() {
    let (records, identity) = contiguous_records(40, 250);
    let shape = PartitionDirectoryBuildShape::from_records(&records).unwrap();
    assert_eq!(shape.entry_count, 10_000);
    assert_eq!(shape.tenant_count, 40);
    let plan = plan_partition_directory_build(shape, 16 * 1024).unwrap();
    let mut writer = PartitionDirectoryStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity,
        plan,
    )
    .unwrap();
    for record in records.clone() {
        writer.push(record).unwrap();
    }
    let output = writer.finish().unwrap();
    let bytes = output.output.into_inner();
    let summary = output.summary;
    assert_eq!(summary.entry_count, 10_000);
    assert_eq!(summary.tenant_count, 40);
    assert_eq!(summary.total_record_count, shape.total_record_count);
    assert!(summary.leaf_count > 1);
    assert!(summary.maximum_height > 1);
    assert!(summary.node_count <= plan.node_count_upper_bound);
    assert!(summary.file_bytes <= plan.final_bytes_upper_bound);
    assert_eq!(summary.file_bytes, bytes.len() as u64);
    assert_eq!(
        summary.nodes_digest,
        *blake3::hash(&bytes[PARTITION_DIRECTORY_FILE_HEADER_BYTES..]).as_bytes()
    );
    assert_eq!(
        inspect_partition_directory_file_header(
            &bytes[..PARTITION_DIRECTORY_FILE_HEADER_BYTES],
            16 * 1024,
            identity,
        )
        .unwrap(),
        summary
    );
    let mut leaves = Vec::new();
    let (entries, record_count, nodes) = visit_tree(
        &bytes,
        summary.root_offset,
        summary.root_bytes,
        summary.root_crc32,
        &mut leaves,
    );
    assert_eq!(entries, summary.entry_count);
    assert_eq!(record_count, summary.total_record_count);
    assert_eq!(nodes, summary.node_count);
    assert_eq!(leaves.len() as u64, summary.leaf_count);
    for pair in leaves.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }
    assert_eq!(leaves.last().unwrap().1, 0);

    let (buffered, buffered_summary) =
        build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    assert_eq!(buffered, bytes);
    assert_eq!(buffered_summary, summary);
}

#[test]
fn empty_writer_is_canonical_and_requires_empty_bound_data_files() {
    let mut empty_identity = identity();
    empty_identity.fp32_data_file_bytes = u64::from(empty_identity.fp32_data_header_bytes);
    empty_identity.quant_data_file_bytes = u64::from(empty_identity.quant_data_header_bytes);
    let (bytes, summary) =
        build_partition_directory_file(Vec::new(), 16 * 1024, empty_identity).unwrap();
    assert_eq!(summary.entry_count, 0);
    assert_eq!(
        bytes,
        build_empty_partition_directory_file(16 * 1024, empty_identity).unwrap()
    );

    let plan =
        plan_partition_directory_build(PartitionDirectoryBuildShape::default(), 16 * 1024).unwrap();
    let writer = PartitionDirectoryStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        plan,
    )
    .unwrap();
    assert_eq!(
        writer.finish().unwrap_err().code,
        "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
    );
}

#[test]
fn writer_rejects_gaps_order_drift_shape_drift_and_uncovered_tail() {
    let (records, identity) = contiguous_records(1, 3);
    let shape = PartitionDirectoryBuildShape::from_records(&records).unwrap();

    let mut gap = records.clone();
    gap[1].range.fp32_offset += 1;
    assert!(
        build_partition_directory_file(gap, 16 * 1024, identity)
            .unwrap_err()
            .message
            .contains("gap")
    );

    let mut unordered = records.clone();
    unordered.swap(0, 1);
    assert!(build_partition_directory_file(unordered, 16 * 1024, identity).is_err());

    let mut plan = plan_partition_directory_build(shape, 16 * 1024).unwrap();
    plan.final_bytes_upper_bound -= 1;
    assert_eq!(
        PartitionDirectoryStreamWriter::new(
            std::io::Cursor::new(Vec::new()),
            16 * 1024,
            identity,
            plan,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
    );

    let mut tail_identity = identity;
    tail_identity.fp32_data_file_bytes += 1;
    assert!(
        build_partition_directory_file(records, 16 * 1024, tail_identity)
            .unwrap_err()
            .message
            .contains("cover")
    );
}

#[test]
fn build_plan_is_canonical_bounded_and_monotonic() {
    let small = PartitionDirectoryBuildShape {
        entry_count: 1,
        tenant_count: 1,
        total_record_count: 1,
        maximum_tenant_bytes: 8,
    };
    let large = PartitionDirectoryBuildShape {
        entry_count: 1_000_000,
        tenant_count: 100_000,
        total_record_count: 10_000_000,
        maximum_tenant_bytes: 64,
    };
    let small_plan = plan_partition_directory_build(small, 16 * 1024).unwrap();
    let large_plan = plan_partition_directory_build(large, 16 * 1024).unwrap();
    assert!(large_plan.node_count_upper_bound > small_plan.node_count_upper_bound);
    assert!(large_plan.final_bytes_upper_bound > small_plan.final_bytes_upper_bound);
    assert!(large_plan.memory.peak_bytes >= small_plan.memory.peak_bytes);
    assert!(
        plan_partition_directory_build(
            PartitionDirectoryBuildShape {
                tenant_count: 2,
                ..small
            },
            16 * 1024,
        )
        .is_err()
    );
}
