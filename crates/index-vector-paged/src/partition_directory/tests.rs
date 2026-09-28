use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::ArtifactByteSource;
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

#[derive(Debug)]
struct TestSource {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<(u64, usize)>>,
}

impl TestSource {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
            reads: Mutex::new(Vec::new()),
        }
    }

    fn reads(&self) -> Vec<(u64, usize)> {
        self.reads.lock().unwrap().clone()
    }

    fn flip(&self, offset: u64) {
        self.bytes.lock().unwrap()[offset as usize] ^= 1;
    }
}

impl ArtifactByteSource for TestSource {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds usize"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflows"))?;
        let bytes = self.bytes.lock().unwrap();
        let source = bytes
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?;
        output.copy_from_slice(source);
        self.reads.lock().unwrap().push((offset, output.len()));
        Ok(())
    }
}

fn test_budget(candidates: usize, io_bytes: u64) -> ResourceBudget {
    ResourceBudget::new(
        candidates,
        io_bytes,
        Deadline::after(Duration::from_secs(10)),
    )
}

#[test]
fn batch_reader_matches_oracle_shares_nodes_and_reads_offsets_in_order() {
    let (records, identity) = contiguous_records(40, 250);
    let oracle = records
        .iter()
        .map(|record| (record.key.clone(), record.range))
        .collect::<std::collections::BTreeMap<_, _>>();
    let (bytes, summary) = build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    let immutable = bytes.clone();
    let self_describing = PartitionDirectoryIndex::open_self_describing(
        Arc::new(TestSource::new(immutable.clone())),
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    assert_eq!(self_describing.summary(), summary);
    assert!(
        PartitionDirectoryIndex::open_self_describing(
            Arc::new(TestSource::new(immutable[..immutable.len() - 1].to_vec())),
            PartitionDirectoryMetrics::default(),
        )
        .is_err()
    );
    let source = Arc::new(TestSource::new(bytes));
    let metrics = PartitionDirectoryMetrics::default();
    let index = PartitionDirectoryIndex::open(source.clone(), 16 * 1024, identity, metrics.clone())
        .unwrap();
    assert_eq!(
        source.reads(),
        vec![(0, PARTITION_DIRECTORY_FILE_HEADER_BYTES)]
    );

    let mut keys = Vec::new();
    for tenant in (0..40).step_by(3) {
        for partition in (0..250).step_by(17) {
            keys.push(key(&format!("tenant-{tenant:08}"), partition));
        }
        keys.push(key(&format!("tenant-{tenant:08}"), 249));
    }
    keys.push(key("tenant-99999999", 1));
    keys.sort();
    keys.dedup();
    let expected = keys
        .iter()
        .map(|key| oracle.get(key).copied())
        .collect::<Vec<_>>();
    let mut budget = test_budget(keys.len(), u64::MAX);
    assert_eq!(index.locate(&keys, &mut budget).unwrap(), expected);

    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.batches, 1);
    assert_eq!(snapshot.candidates, keys.len() as u64);
    assert_eq!(snapshot.hits, keys.len() as u64 - 1);
    assert_eq!(snapshot.misses, 1);
    assert_eq!(snapshot.read_calls, snapshot.nodes_verified);
    assert_eq!(snapshot.root_read_calls, 1);
    assert!(snapshot.shared_node_candidates > 0);
    assert!(snapshot.maximum_level_tasks > 1);
    assert!(snapshot.read_calls < keys.len() as u64 / 2);

    let reads = source.reads();
    let mut previous = None;
    for &(offset, length) in &reads[1..] {
        let start = offset as usize;
        let node =
            decode_partition_directory_node(&immutable[start..start + length], 16 * 1024).unwrap();
        if let Some((previous_level, previous_offset)) = previous {
            assert!(node.level <= previous_level);
            if node.level == previous_level {
                assert!(offset > previous_offset);
            }
        }
        previous = Some((node.level, offset));
    }
}

#[test]
fn batch_reader_preflights_budget_and_returns_no_partial_result_on_damage() {
    let (records, identity) = contiguous_records(2, 250);
    let (bytes, summary) = build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    let source = Arc::new(TestSource::new(bytes));
    let metrics = PartitionDirectoryMetrics::default();
    let index = PartitionDirectoryIndex::open(source.clone(), 16 * 1024, identity, metrics.clone())
        .unwrap();
    let keys = vec![key("tenant-00000000", 1), key("tenant-00000001", 249)];
    let reads_after_open = source.reads().len();

    let mut insufficient = test_budget(keys.len() - 1, u64::MAX);
    assert_eq!(
        index.locate(&keys, &mut insufficient).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(source.reads().len(), reads_after_open);

    let mut io_short = test_budget(keys.len(), u64::from(summary.root_bytes) - 1);
    assert_eq!(
        index.locate(&keys, &mut io_short).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(source.reads().len(), reads_after_open);

    source.flip(summary.root_offset);
    let mut damaged = test_budget(keys.len(), u64::MAX);
    assert_eq!(
        index.locate(&keys, &mut damaged).unwrap_err().code,
        "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
    );
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.budget_rejections, 2);
    assert_eq!(snapshot.checksum_failures, 1);
    assert_eq!(snapshot.batches, 0);
}

#[test]
fn reader_rejects_invalid_queries_before_node_io() {
    let (records, identity) = contiguous_records(1, 3);
    let (bytes, _) = build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    let source = Arc::new(TestSource::new(bytes));
    let index = PartitionDirectoryIndex::open(
        source.clone(),
        16 * 1024,
        identity,
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    let reads = source.reads().len();
    let duplicate = vec![key("tenant-00000000", 1), key("tenant-00000000", 1)];
    assert!(
        index
            .locate(&duplicate, &mut test_budget(2, u64::MAX))
            .is_err()
    );
    let invalid = vec![key("tenant-00000000", identity.partition_count)];
    assert!(
        index
            .locate(&invalid, &mut test_budget(1, u64::MAX))
            .is_err()
    );
    assert_eq!(source.reads().len(), reads);
}

#[test]
fn structural_scrub_proves_tree_counts_leaf_order_and_data_coverage() {
    let (records, identity) = contiguous_records(40, 250);
    let expected_keys = records
        .iter()
        .map(|record| record.key.clone())
        .collect::<Vec<_>>();
    let (bytes, summary) = build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    let source = Arc::new(TestSource::new(bytes));
    let metrics = PartitionDirectoryMetrics::default();
    let index =
        PartitionDirectoryIndex::open(source, 16 * 1024, identity, metrics.clone()).unwrap();
    let mut visited = Vec::new();
    let mut budget = test_budget(0, summary.file_bytes);
    let report = index
        .scrub_structural(&mut budget, |record, _| {
            visited.push(record.key.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(visited, expected_keys);
    assert_eq!(report.node_count, summary.node_count);
    assert_eq!(report.leaf_count, summary.leaf_count);
    assert_eq!(report.entry_count, summary.entry_count);
    assert_eq!(report.tenant_count, summary.tenant_count);
    assert_eq!(report.total_record_count, summary.total_record_count);
    assert_eq!(report.checked_bytes, summary.file_bytes);
    assert_eq!(
        report.fp32_covered_bytes,
        identity.fp32_data_file_bytes - u64::from(identity.fp32_data_header_bytes)
    );
    assert_eq!(
        report.quant_covered_bytes,
        identity.quant_data_file_bytes - u64::from(identity.quant_data_header_bytes)
    );
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.scrub_nodes_verified, summary.node_count);
    assert_eq!(snapshot.scrub_read_calls, summary.node_count * 2);
    assert_eq!(
        snapshot.scrub_read_bytes,
        summary.file_bytes - PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64
    );
    assert!(index.structural_scrub_memory().unwrap().peak_bytes > 16 * 1024);
}

#[test]
fn structural_scrub_budget_digest_and_coverage_fail_closed() {
    let (records, identity) = contiguous_records(2, 250);
    let (mut bytes, summary) =
        build_partition_directory_file(records, 16 * 1024, identity).unwrap();
    let source = Arc::new(TestSource::new(bytes.clone()));
    let index = PartitionDirectoryIndex::open(
        source,
        16 * 1024,
        identity,
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    let mut insufficient = test_budget(
        0,
        summary.file_bytes - PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64 - 1,
    );
    assert_eq!(
        index
            .scrub_structural(&mut insufficient, |_, _| Ok(()))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );

    let mut wrong_summary = summary;
    wrong_summary.nodes_digest[0] ^= 1;
    bytes[..PARTITION_DIRECTORY_FILE_HEADER_BYTES].copy_from_slice(
        &encode_partition_directory_file_header(16 * 1024, identity, wrong_summary).unwrap(),
    );
    let metrics = PartitionDirectoryMetrics::default();
    let wrong_digest = PartitionDirectoryIndex::open(
        Arc::new(TestSource::new(bytes)),
        16 * 1024,
        identity,
        metrics.clone(),
    )
    .unwrap();
    assert_eq!(
        wrong_digest
            .scrub_structural(&mut test_budget(0, u64::MAX), |_, _| Ok(()))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_DIRECTORY_CORRUPT"
    );
    assert_eq!(metrics.snapshot().digest_failures, 1);

    let (mut records, identity) = contiguous_records(1, 3);
    records[1].range.fp32_offset += 1;
    let leaf = encode_partition_directory_leaf(&records, 0, 16 * 1024).unwrap();
    let bad_summary = PartitionDirectoryFileSummary {
        entry_count: 3,
        node_count: 1,
        leaf_count: 1,
        tenant_count: 1,
        total_record_count: records.iter().map(|record| record.range.record_count).sum(),
        maximum_height: 1,
        file_bytes: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64 + leaf.bytes.len() as u64,
        root_offset: PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64,
        root_bytes: leaf.bytes.len() as u32,
        root_crc32: leaf.crc32,
        nodes_digest: *blake3::hash(&leaf.bytes).as_bytes(),
    };
    let mut artifact =
        encode_partition_directory_file_header(16 * 1024, identity, bad_summary).unwrap();
    artifact.extend_from_slice(&leaf.bytes);
    let bad_coverage = PartitionDirectoryIndex::open(
        Arc::new(TestSource::new(artifact)),
        16 * 1024,
        identity,
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    assert!(
        bad_coverage
            .scrub_structural(&mut test_budget(0, u64::MAX), |_, _| Ok(()))
            .unwrap_err()
            .message
            .contains("coverage")
    );
}

#[test]
fn empty_structural_scrub_reads_no_nodes_and_is_canonical() {
    let mut identity = identity();
    identity.fp32_data_file_bytes = u64::from(identity.fp32_data_header_bytes);
    identity.quant_data_file_bytes = u64::from(identity.quant_data_header_bytes);
    let bytes = build_empty_partition_directory_file(16 * 1024, identity).unwrap();
    let source = Arc::new(TestSource::new(bytes));
    let index = PartitionDirectoryIndex::open(
        source.clone(),
        16 * 1024,
        identity,
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    let report = index
        .scrub_structural(&mut test_budget(0, 0), |_, _| Ok(()))
        .unwrap();
    assert_eq!(report.entry_count, 0);
    assert_eq!(
        report.checked_bytes,
        PARTITION_DIRECTORY_FILE_HEADER_BYTES as u64
    );
    assert_eq!(
        source.reads(),
        vec![(0, PARTITION_DIRECTORY_FILE_HEADER_BYTES)]
    );
}
