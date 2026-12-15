use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::{ResourceId, TenantId};

use super::*;

mod task_memory;

fn key(tenant: &str, id: &str) -> PointRouteKey {
    PointRouteKey::new(
        TenantId::parse(tenant).unwrap(),
        ResourceId::parse(id).unwrap(),
    )
}

fn record(tenant: &str, id: &str, ordinal: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: key(tenant, id),
        locator: PointLocator {
            partition_ordinal: ordinal % 3,
            fp32_page_offset: 4_096 + u64::from(ordinal / 4) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: ordinal % 4,
            page_header_crc32: ordinal.wrapping_mul(17),
        },
    }
}

#[test]
fn leaf_round_trip_prefix_restarts_and_exact_route() {
    let records = (0..40)
        .map(|index| record("tenant-a", &format!("resource-{index:04}"), index))
        .collect::<Vec<_>>();
    let encoded = encode_point_route_leaf(&records, 77_777, 64 * 1024).unwrap();
    let decoded = decode_point_route_node(&encoded.bytes, 64 * 1024).unwrap();
    assert_eq!(decoded.kind, PointRouteNodeKind::Leaf);
    assert_eq!(decoded.next_leaf_offset, 77_777);
    assert_eq!(decoded.first_key, records[0].key);
    assert_eq!(decoded.last_key, records[39].key);
    for record in &records {
        assert_eq!(
            decoded.route(&record.key),
            Some(&PointRouteNodeEntry::Leaf(record.clone()))
        );
    }
    assert!(decoded.route(&key("tenant-a", "missing")).is_none());
}

#[test]
fn internal_round_trip_and_range_route() {
    let children = vec![
        PointRouteChild {
            first_key: key("a", "00"),
            last_key: key("a", "49"),
            child_offset: 256,
            child_bytes: 4_096,
            child_level: 0,
            entry_count: 50,
            child_crc32: 7,
        },
        PointRouteChild {
            first_key: key("a", "50"),
            last_key: key("b", "49"),
            child_offset: 4_352,
            child_bytes: 4_096,
            child_level: 0,
            entry_count: 50,
            child_crc32: 9,
        },
    ];
    let encoded = encode_point_route_internal(1, &children, 16 * 1024).unwrap();
    let decoded = decode_point_route_node(&encoded.bytes, 16 * 1024).unwrap();
    assert_eq!(decoded.kind, PointRouteNodeKind::Internal);
    assert_eq!(
        decoded.route(&key("a", "25")),
        Some(&PointRouteNodeEntry::Internal(children[0].clone()))
    );
    assert_eq!(
        decoded.route(&key("b", "00")),
        Some(&PointRouteNodeEntry::Internal(children[1].clone()))
    );
    assert!(decoded.route(&key("z", "00")).is_none());
}

#[test]
fn order_limits_and_locator_bounds_fail_closed() {
    let duplicate = vec![record("a", "1", 1), record("a", "1", 2)];
    assert_eq!(
        encode_point_route_leaf(&duplicate, 0, 16 * 1024)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(
        encode_point_route_leaf(&[record("a", "1", 1)], 0, 200)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_LIMIT"
    );
    assert!(record("a", "1", 1).locator.validate(96, 100_000).is_ok());
    let mut invalid = record("a", "1", 1).locator;
    invalid.fp32_page_offset = 1;
    assert_eq!(
        invalid.validate(96, 100_000).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn every_single_bit_damage_is_detected_by_one_integrity_layer() {
    let records = (0..20)
        .map(|index| record("tenant", &format!("id-{index:03}"), index))
        .collect::<Vec<_>>();
    let encoded = encode_point_route_leaf(&records, 0, 64 * 1024).unwrap();
    for offset in 0..encoded.bytes.len() {
        let mut damaged = encoded.bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_point_route_node(&damaged, 64 * 1024).is_err(),
            "byte {offset} was not protected"
        );
    }
}

#[test]
fn golden_node_bytes_are_stable() {
    let encoded =
        encode_point_route_leaf(&[record("tenant", "resource", 7)], 0, 16 * 1024).unwrap();
    assert_eq!(
        blake3::hash(&encoded.bytes).to_hex().as_str(),
        "2fb2a30dd70fd62583bf70d729fde39311a23ca4361eaa4e6e301678dc5dd263"
    );
}

fn identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 100_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

#[test]
fn empty_file_header_is_canonical_identity_bound_and_fully_protected() {
    let bytes = build_empty_point_route_file(16 * 1024, identity()).unwrap();
    assert_eq!(bytes.len(), POINT_ROUTE_FILE_HEADER_BYTES);
    let summary = inspect_point_route_file_header(&bytes, 16 * 1024, identity()).unwrap();
    assert_eq!(summary.entry_count, 0);
    assert_eq!(summary.nodes_digest, *blake3::hash(&[]).as_bytes());
    assert_eq!(
        bytes,
        build_empty_point_route_file(16 * 1024, identity()).unwrap()
    );

    let mut wrong = identity();
    wrong.fp32_data_file_bytes += 1;
    assert!(inspect_point_route_file_header(&bytes, 16 * 1024, wrong).is_err());
    for offset in 0..bytes.len() {
        let mut damaged = bytes.clone();
        damaged[offset] ^= 1;
        assert!(
            inspect_point_route_file_header(&damaged, 16 * 1024, identity()).is_err(),
            "header byte {offset} was not protected"
        );
    }
}

#[test]
fn nonempty_header_requires_a_last_root_and_consistent_counts() {
    let summary = PointRouteFileSummary {
        entry_count: 10,
        node_count: 1,
        leaf_count: 1,
        maximum_height: 1,
        file_bytes: 4_352,
        root_offset: 256,
        root_bytes: 4_096,
        root_crc32: 77,
        nodes_digest: *blake3::hash(b"nodes").as_bytes(),
    };
    let bytes = encode_point_route_file_header(16 * 1024, identity(), summary).unwrap();
    assert_eq!(
        inspect_point_route_file_header(&bytes, 16 * 1024, identity()).unwrap(),
        summary
    );
    assert!(
        encode_point_route_file_header(
            16 * 1024,
            identity(),
            PointRouteFileSummary {
                file_bytes: 4_353,
                ..summary
            }
        )
        .is_err()
    );
}

fn visit_tree(
    bytes: &[u8],
    offset: u64,
    length: u32,
    expected_crc: u32,
    leaves: &mut Vec<(u64, u64)>,
) -> (u64, u64) {
    let start = offset as usize;
    let end = start + length as usize;
    let encoded = &bytes[start..end];
    assert_eq!(cognivium_common::checksum::hash(encoded), expected_crc);
    let node = decode_point_route_node(encoded, 16 * 1024).unwrap();
    match node.kind {
        PointRouteNodeKind::Leaf => {
            leaves.push((offset, node.next_leaf_offset));
            (node.entries.len() as u64, 1)
        }
        PointRouteNodeKind::Internal => {
            let mut records = 0;
            let mut nodes = 1;
            for entry in node.entries {
                let PointRouteNodeEntry::Internal(child) = entry else {
                    panic!("internal node contains leaf entry");
                };
                assert!(child.child_offset < offset);
                let (child_records, child_nodes) = visit_tree(
                    bytes,
                    child.child_offset,
                    child.child_bytes,
                    child.child_crc32,
                    leaves,
                );
                assert_eq!(child_records, u64::from(child.entry_count));
                records += child_records;
                nodes += child_nodes;
            }
            (records, nodes)
        }
    }
}

#[test]
fn bounded_stream_writer_builds_multilevel_tree_leaf_chain_and_readback_digest() {
    let records = (0..10_000)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (bytes, summary) = build_point_route_file(records.clone(), 16 * 1024, identity()).unwrap();
    assert_eq!(summary.entry_count, records.len() as u64);
    assert!(summary.leaf_count > 1);
    assert!(summary.maximum_height > 1);
    assert_eq!(
        summary.root_offset + u64::from(summary.root_bytes),
        bytes.len() as u64
    );
    assert_eq!(
        summary.nodes_digest,
        *blake3::hash(&bytes[POINT_ROUTE_FILE_HEADER_BYTES..]).as_bytes()
    );
    assert_eq!(
        inspect_point_route_file_header(
            &bytes[..POINT_ROUTE_FILE_HEADER_BYTES],
            16 * 1024,
            identity(),
        )
        .unwrap(),
        summary
    );
    let mut leaves = Vec::new();
    let (record_count, node_count) = visit_tree(
        &bytes,
        summary.root_offset,
        summary.root_bytes,
        summary.root_crc32,
        &mut leaves,
    );
    assert_eq!(record_count, summary.entry_count);
    assert_eq!(node_count, summary.node_count);
    assert_eq!(leaves.len() as u64, summary.leaf_count);
    for pair in leaves.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }
    assert_eq!(leaves.last().unwrap().1, 0);

    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut writer = PointRouteStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        plan,
    )
    .unwrap();
    for record in records {
        writer.push(record).unwrap();
    }
    let streamed = writer.finish().unwrap();
    assert_eq!(streamed.summary, summary);
    assert_eq!(streamed.output.into_inner(), bytes);
}

#[test]
fn stream_writer_empty_and_order_fail_closed() {
    let empty_plan = plan_point_route_build(PointRouteBuildShape::default(), 16 * 1024).unwrap();
    let empty = PointRouteStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        empty_plan,
    )
    .unwrap()
    .finish()
    .unwrap();
    assert_eq!(
        empty.output.into_inner(),
        build_empty_point_route_file(16 * 1024, identity()).unwrap()
    );

    let planned = vec![record("a", "1", 1), record("a", "2", 2)];
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&planned).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut writer = PointRouteStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        plan,
    )
    .unwrap();
    writer.push(record("a", "2", 2)).unwrap();
    assert_eq!(
        writer.push(record("a", "1", 1)).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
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
fn batch_reader_matches_oracle_shares_nodes_and_reads_each_level_in_offset_order() {
    let records = (0..3_000)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let oracle = records
        .iter()
        .map(|record| (record.key.clone(), record.locator))
        .collect::<std::collections::BTreeMap<_, _>>();
    let (bytes, summary) = build_point_route_file(records, 16 * 1024, identity()).unwrap();
    let immutable_bytes = bytes.clone();
    let self_describing = PointRouteIndex::open_self_describing(
        Arc::new(TestSource::new(immutable_bytes.clone())),
        PointRouteMetrics::default(),
    )
    .unwrap();
    assert_eq!(self_describing.summary(), summary);
    assert!(
        PointRouteIndex::open_self_describing(
            Arc::new(TestSource::new(
                immutable_bytes[..immutable_bytes.len() - 1].to_vec(),
            )),
            PointRouteMetrics::default(),
        )
        .is_err()
    );
    let source = Arc::new(TestSource::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index =
        PointRouteIndex::open(source.clone(), 16 * 1024, identity(), metrics.clone()).unwrap();
    assert_eq!(source.reads(), vec![(0, POINT_ROUTE_FILE_HEADER_BYTES)]);

    let mut keys = Vec::new();
    for index in (0..3_000).step_by(11) {
        keys.push(key("tenant", &format!("resource-{index:08}")));
        keys.push(key("tenant", &format!("resource-{index:08}-not-present")));
    }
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
    assert_eq!(snapshot.hits, oracle.len().div_ceil(11) as u64);
    assert_eq!(snapshot.read_calls, snapshot.nodes_verified);
    assert_eq!(snapshot.root_read_calls, 1);
    assert!(snapshot.shared_node_candidates > 0);
    assert!(snapshot.maximum_level_tasks > 1);
    assert!(snapshot.read_calls < keys.len() as u64 / 4);

    let reads = source.reads();
    assert_eq!(reads.len(), snapshot.read_calls as usize + 1);
    let mut previous = None;
    for &(offset, length) in &reads[1..] {
        let start = offset as usize;
        let node =
            decode_point_route_node(&immutable_bytes[start..start + length], 16 * 1024).unwrap();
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
fn batch_reader_rejects_candidates_and_deadline_before_node_io() {
    let records = (0..300)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let (bytes, _) = build_point_route_file(records, 16 * 1024, identity()).unwrap();
    let source = Arc::new(TestSource::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index =
        PointRouteIndex::open(source.clone(), 16 * 1024, identity(), metrics.clone()).unwrap();
    let mut keys = vec![key("tenant", "resource-00000001"), key("tenant", "missing")];
    keys.sort();
    let reads_after_open = source.reads().len();

    let mut insufficient = test_budget(keys.len() - 1, u64::MAX);
    assert_eq!(
        index.locate(&keys, &mut insufficient).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(insufficient.remaining_candidates(), keys.len() - 1);
    assert_eq!(source.reads().len(), reads_after_open);

    let mut expired = ResourceBudget::new(keys.len(), u64::MAX, Deadline::after(Duration::ZERO));
    assert_eq!(
        index.locate(&keys, &mut expired).unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(source.reads().len(), reads_after_open);
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.budget_rejections, 1);
    assert_eq!(snapshot.deadline_rejections, 1);
}

#[test]
fn batch_reader_is_all_or_error_for_io_shortfall_and_corruption() {
    let records = (0..3_000)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let keys = (0..3_000)
        .step_by(17)
        .map(|index| key("tenant", &format!("resource-{index:08}")))
        .collect::<Vec<_>>();
    let (bytes, summary) = build_point_route_file(records, 16 * 1024, identity()).unwrap();

    let measured_source = Arc::new(TestSource::new(bytes.clone()));
    let measured_metrics = PointRouteMetrics::default();
    let measured = PointRouteIndex::open(
        measured_source,
        16 * 1024,
        identity(),
        measured_metrics.clone(),
    )
    .unwrap();
    measured
        .locate(&keys, &mut test_budget(keys.len(), u64::MAX))
        .unwrap();
    let required_io = measured_metrics.snapshot().read_bytes;
    assert!(required_io > 1);

    let short_source = Arc::new(TestSource::new(bytes.clone()));
    let short_metrics = PointRouteMetrics::default();
    let short =
        PointRouteIndex::open(short_source, 16 * 1024, identity(), short_metrics.clone()).unwrap();
    assert_eq!(
        short
            .locate(&keys, &mut test_budget(keys.len(), required_io - 1))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(short_metrics.snapshot().batches, 0);
    assert_eq!(short_metrics.snapshot().budget_rejections, 1);

    let corrupt_source = Arc::new(TestSource::new(bytes));
    let corrupt_metrics = PointRouteMetrics::default();
    let corrupt = PointRouteIndex::open(
        corrupt_source.clone(),
        16 * 1024,
        identity(),
        corrupt_metrics.clone(),
    )
    .unwrap();
    corrupt_source.flip(summary.root_offset);
    assert_eq!(
        corrupt
            .locate(&keys, &mut test_budget(keys.len(), u64::MAX))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(corrupt_metrics.snapshot().checksum_failures, 1);
    assert_eq!(corrupt_metrics.snapshot().batches, 0);
}

#[test]
fn empty_and_invalid_batches_do_not_read_nodes_and_memory_is_explicit() {
    let source = Arc::new(TestSource::new(
        build_empty_point_route_file(16 * 1024, identity()).unwrap(),
    ));
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open(source.clone(), 16 * 1024, identity(), metrics).unwrap();
    let reads_after_open = source.reads().len();
    let keys = vec![key("a", "1"), key("b", "2")];
    assert_eq!(
        index
            .locate(&keys, &mut test_budget(keys.len(), 0))
            .unwrap(),
        vec![None, None]
    );
    assert_eq!(source.reads().len(), reads_after_open);
    assert!(
        index.batch_memory(100).unwrap().peak_bytes > index.batch_memory(10).unwrap().peak_bytes
    );

    let unsorted = vec![key("b", "2"), key("a", "1")];
    let mut untouched = test_budget(unsorted.len(), 0);
    assert_eq!(
        index.locate(&unsorted, &mut untouched).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(untouched.remaining_candidates(), unsorted.len());
    assert_eq!(source.reads().len(), reads_after_open);
}

#[test]
fn reader_rejects_a_validly_checksummed_child_that_disagrees_with_parent_fence() {
    let leaf_record = record("tenant", "resource-00000001", 1);
    let leaf = encode_point_route_leaf(std::slice::from_ref(&leaf_record), 0, 16 * 1024).unwrap();
    let root = encode_point_route_internal(
        1,
        &[PointRouteChild {
            first_key: key("tenant", "resource-00000000"),
            last_key: leaf_record.key.clone(),
            child_offset: POINT_ROUTE_FILE_HEADER_BYTES as u64,
            child_bytes: leaf.bytes.len() as u32,
            child_level: 0,
            entry_count: 1,
            child_crc32: leaf.crc32,
        }],
        16 * 1024,
    )
    .unwrap();
    let root_offset = POINT_ROUTE_FILE_HEADER_BYTES as u64 + leaf.bytes.len() as u64;
    let mut nodes = leaf.bytes;
    nodes.extend_from_slice(&root.bytes);
    let summary = PointRouteFileSummary {
        entry_count: 1,
        node_count: 2,
        leaf_count: 1,
        maximum_height: 2,
        file_bytes: POINT_ROUTE_FILE_HEADER_BYTES as u64 + nodes.len() as u64,
        root_offset,
        root_bytes: root.bytes.len() as u32,
        root_crc32: root.crc32,
        nodes_digest: *blake3::hash(&nodes).as_bytes(),
    };
    let mut bytes = encode_point_route_file_header(16 * 1024, identity(), summary)
        .unwrap()
        .to_vec();
    bytes.extend_from_slice(&nodes);
    let source = Arc::new(TestSource::new(bytes));
    let index =
        PointRouteIndex::open(source, 16 * 1024, identity(), PointRouteMetrics::default()).unwrap();
    assert_eq!(
        index
            .locate(
                std::slice::from_ref(&leaf_record.key),
                &mut test_budget(1, u64::MAX),
            )
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn concurrent_batches_have_independent_budgets_and_results() {
    let records = (0..1_000)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    let keys = (0..1_000)
        .step_by(29)
        .map(|index| key("tenant", &format!("resource-{index:08}")))
        .collect::<Vec<_>>();
    let expected = keys
        .iter()
        .enumerate()
        .map(|(position, _)| {
            Some(record("tenant", "unused", u32::try_from(position * 29).unwrap()).locator)
        })
        .collect::<Vec<_>>();
    let (bytes, _) = build_point_route_file(records, 16 * 1024, identity()).unwrap();
    let metrics = PointRouteMetrics::default();
    let index = Arc::new(
        PointRouteIndex::open(
            Arc::new(TestSource::new(bytes)),
            16 * 1024,
            identity(),
            metrics.clone(),
        )
        .unwrap(),
    );
    std::thread::scope(|scope| {
        let handles = (0..4)
            .map(|_| {
                let index = Arc::clone(&index);
                let keys = keys.clone();
                scope.spawn(move || {
                    index
                        .locate(&keys, &mut test_budget(keys.len(), u64::MAX))
                        .unwrap()
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            assert_eq!(handle.join().unwrap(), expected);
        }
    });
    assert_eq!(metrics.snapshot().batches, 4);
}

#[test]
fn build_plan_has_stable_bounds_and_actual_output_stays_below_them() {
    let shape = PointRouteBuildShape {
        record_count: 10_000,
        maximum_tenant_bytes: 6,
        maximum_resource_id_bytes: 17,
    };
    let plan = plan_point_route_build(shape, 16 * 1024).unwrap();
    assert_eq!(plan.leaf_capacity_lower_bound, 256);
    assert_eq!(plan.internal_capacity_lower_bound, 171);
    assert_eq!(plan.leaf_count_upper_bound, 40);
    assert_eq!(plan.node_count_upper_bound, 41);
    assert_eq!(plan.maximum_height, 2);
    assert_eq!(plan.final_bytes_upper_bound, 672_000);
    assert_eq!(plan.final_readback_bytes_upper_bound, 671_744);
    assert_eq!(plan.memory.peak_bytes, 189_398);

    let records = (0..10_000)
        .map(|index| record("tenant", &format!("resource-{index:08}"), index))
        .collect::<Vec<_>>();
    assert_eq!(PointRouteBuildShape::from_records(&records).unwrap(), shape);
    let (_, summary) = build_point_route_file(records, 16 * 1024, identity()).unwrap();
    assert!(summary.leaf_count <= plan.leaf_count_upper_bound);
    assert!(summary.node_count <= plan.node_count_upper_bound);
    assert!(summary.maximum_height <= plan.maximum_height);
    assert!(summary.file_bytes <= plan.final_bytes_upper_bound);
}

#[test]
fn build_plan_and_writer_reject_underreported_or_nonreducing_shapes() {
    let empty = plan_point_route_build(PointRouteBuildShape::default(), 16 * 1024).unwrap();
    assert_eq!(
        empty.final_bytes_upper_bound,
        POINT_ROUTE_FILE_HEADER_BYTES as u64
    );
    assert_eq!(empty.node_count_upper_bound, 0);

    let impossible = PointRouteBuildShape {
        record_count: u32::MAX as u64,
        maximum_tenant_bytes: 1_150,
        maximum_resource_id_bytes: 1_150,
    };
    assert_eq!(
        plan_point_route_build(impossible, 16 * 1024)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_LIMIT"
    );

    let planned_records = vec![record("a", "1", 1), record("a", "2", 2)];
    let plan = plan_point_route_build(
        PointRouteBuildShape::from_records(&planned_records).unwrap(),
        16 * 1024,
    )
    .unwrap();
    let mut underfilled = PointRouteStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        plan,
    )
    .unwrap();
    underfilled.push(planned_records[0].clone()).unwrap();
    assert_eq!(
        underfilled.finish().unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );

    let mut exceeded = PointRouteStreamWriter::new(
        std::io::Cursor::new(Vec::new()),
        16 * 1024,
        identity(),
        plan,
    )
    .unwrap();
    exceeded.push(planned_records[0].clone()).unwrap();
    exceeded.push(planned_records[1].clone()).unwrap();
    assert_eq!(
        exceeded.push(record("a", "3", 3)).unwrap_err().code,
        "PAGED_VECTOR_POINT_ROUTE_LIMIT"
    );

    let mut forged = plan;
    forged.final_bytes_upper_bound += 1;
    assert_eq!(
        PointRouteStreamWriter::new(
            std::io::Cursor::new(Vec::new()),
            16 * 1024,
            identity(),
            forged,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}
