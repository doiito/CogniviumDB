use super::*;
use crate::point_route::{
    PointRouteRecord, build_point_route_file, encode_point_route_file_header,
};
use cognivium_common::Deadline;
use cognivium_types::{ResourceId, TenantId};
use std::io;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

const MAXIMUM_NODE_BYTES: usize = 16 * 1024;

#[derive(Debug)]
struct Source {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<(u64, usize)>>,
    fail: AtomicBool,
}

impl Source {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
            reads: Mutex::new(Vec::new()),
            fail: AtomicBool::new(false),
        }
    }
}

impl ArtifactByteSource for Source {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads
            .lock()
            .unwrap()
            .push((offset, output.as_ptr() as usize));
        if self.fail.load(Ordering::Relaxed) {
            output.fill(0xff);
            return Err(io::Error::other("route-source-probe"));
        }
        let bytes = self.bytes.lock().unwrap();
        let start = offset as usize;
        output.copy_from_slice(
            bytes
                .get(start..start + output.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
        );
        Ok(())
    }
}

fn fixture() -> (
    Vec<u8>,
    PointRouteFileSummary,
    Vec<PointRouteKey>,
    PointRouteFileIdentity,
) {
    let identity = PointRouteFileIdentity {
        fp32_data_file_bytes: 100_000_000,
        partition_model_digest: [7; 32],
        locality_layout_digest: [9; 32],
    };
    let records = (0..1_500_u32)
        .map(|ordinal| PointRouteRecord {
            key: PointRouteKey::new(
                TenantId::parse("tenant").unwrap(),
                ResourceId::parse(format!("resource-{ordinal:08}")).unwrap(),
            ),
            locator: PointLocator {
                partition_ordinal: 0,
                fp32_page_offset: 4_096 + u64::from(ordinal) * 64,
                fp32_page_bytes: 64,
                record_ordinal: 0,
                page_header_crc32: ordinal,
            },
        })
        .collect::<Vec<_>>();
    let keys = records.iter().map(|record| record.key.clone()).collect();
    let (bytes, summary) = build_point_route_file(records, MAXIMUM_NODE_BYTES, identity).unwrap();
    assert!(summary.leaf_count > 1);
    (bytes, summary, keys, identity)
}

fn root(summary: PointRouteFileSummary) -> NodeLocator {
    NodeLocator {
        offset: summary.root_offset,
        bytes: summary.root_bytes,
        level: summary.maximum_height - 1,
        crc32: summary.root_crc32,
    }
}

fn budget(io_bytes: u64) -> ResourceBudget {
    ResourceBudget::new(1_500, io_bytes, Deadline::after(Duration::from_secs(10)))
}

#[test]
fn route_reuse_unsupported_source_stays_direct() {
    let (bytes, _, keys, _) = fixture();
    let source = Arc::new(Source::new(bytes));
    let plan = ReusePlan::new(
        source.as_ref(),
        MAXIMUM_NODE_BYTES,
        PointRouteReuse::RootAndHot,
    );
    assert_eq!(plan.resident_bytes(), 0);
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open_self_describing(source, metrics.clone())
        .unwrap()
        .with_reuse(plan)
        .unwrap();
    for _ in 0..2 {
        index.locate(&keys[..1], &mut budget(u64::MAX)).unwrap();
    }
    assert_eq!(metrics.snapshot().root_read_calls, 2);
    assert_eq!(metrics.snapshot().replayed_nodes, 0);
}

#[test]
fn route_reuse_failed_fence_does_not_publish_and_crc_is_rechecked() {
    #[derive(Debug)]
    struct CaptureSource(Source, AtomicBool);
    impl ArtifactByteSource for CaptureSource {
        fn len(&self) -> u64 {
            self.0.len()
        }
        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            self.0.read_exact_at(offset, output)
        }
        fn range_reuse(&self) -> Option<&dyn cognivium_index_api::ArtifactRangeReuse> {
            Some(self)
        }
    }
    impl cognivium_index_api::ArtifactRangeReuse for CaptureSource {
        fn entry_capacity(&self, size: usize) -> Option<usize> {
            Some(size)
        }
        fn capture(&self, offset: u64, output: &mut [u8], entry: &mut [u8]) -> io::Result<usize> {
            self.read_exact_at(offset, output)?;
            entry[..output.len()].copy_from_slice(output);
            Ok(output.len())
        }
        fn replay(&self, _: u64, output: &mut [u8], entry: &[u8], _: Deadline) -> io::Result<()> {
            output.copy_from_slice(entry);
            if self.1.load(Ordering::Relaxed) {
                output[0] ^= 1;
            }
            Ok(())
        }
    }
    let (bytes, summary, keys, _) = fixture();
    let source = Arc::new(CaptureSource(Source::new(bytes), AtomicBool::new(false)));
    let metrics = PointRouteMetrics::default();
    let plan = ReusePlan::new(source.as_ref(), MAXIMUM_NODE_BYTES, PointRouteReuse::Root);
    let mut index = PointRouteIndex::open_self_describing(source.clone(), metrics.clone())
        .unwrap()
        .with_reuse(plan)
        .unwrap();
    index.summary.entry_count += 1;
    assert!(index.locate(&keys[..1], &mut budget(u64::MAX)).is_err());
    index.summary.entry_count = summary.entry_count;
    index.locate(&keys[..1], &mut budget(u64::MAX)).unwrap();
    assert_eq!(metrics.snapshot().root_read_calls, 2);
    index.summary.entry_count += 1;
    assert!(index.locate(&keys[..1], &mut budget(u64::MAX)).is_err());
    index.summary.entry_count = summary.entry_count;
    source.1.store(true, Ordering::Relaxed);
    assert!(index.locate(&keys[..1], &mut budget(u64::MAX)).is_err());
    assert_eq!(metrics.snapshot().root_read_calls, 2);
    assert_eq!(metrics.snapshot().checksum_failures, 1);
}

#[test]
fn node_scratch_reuses_allocation_without_skipping_source_or_verification() {
    let (bytes, summary, _, identity) = fixture();
    let source = Arc::new(Source::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open(
        source.clone(),
        MAXIMUM_NODE_BYTES,
        identity,
        metrics.clone(),
    )
    .unwrap();
    let mut scratch = Vec::with_capacity(MAXIMUM_NODE_BYTES);
    let pointer = scratch.as_ptr() as usize;
    let capacity = scratch.capacity();
    let mut budget = budget(u64::MAX);
    let node = index
        .load_node(root(summary), &mut budget, true, &mut scratch)
        .unwrap();
    let mut expected_bytes = u64::from(summary.root_bytes);
    let mut expected_offsets = vec![summary.root_offset];
    for entry in node.entries {
        let PointRouteNodeEntry::Internal(child) = entry else {
            panic!("fixture child")
        };
        let locator = NodeLocator {
            offset: child.child_offset,
            bytes: child.child_bytes,
            level: child.child_level,
            crc32: child.child_crc32,
        };
        let decoded = index
            .load_node(locator, &mut budget, false, &mut scratch)
            .unwrap();
        assert_eq!(decoded.first_key, child.first_key);
        assert_eq!(decoded.last_key, child.last_key);
        assert_eq!(scratch.as_ptr() as usize, pointer);
        assert_eq!(scratch.capacity(), capacity);
        expected_bytes += u64::from(child.child_bytes);
        expected_offsets.push(child.child_offset);
    }
    let reads = source.reads.lock().unwrap();
    assert_eq!(
        reads[1..].iter().map(|read| read.0).collect::<Vec<_>>(),
        expected_offsets
    );
    assert!(reads[1..].iter().all(|read| read.1 == pointer));
    let observed = metrics.snapshot();
    assert_eq!(observed.read_calls, expected_offsets.len() as u64);
    assert_eq!(observed.nodes_verified, observed.read_calls);
    assert_eq!(observed.root_read_calls, 1);
    assert_eq!(observed.read_bytes, expected_bytes);
    assert_eq!(budget.remaining_io_bytes(), u64::MAX - expected_bytes);
}

#[test]
fn rejected_node_reads_leave_scratch_and_source_untouched() {
    let (bytes, summary, _, identity) = fixture();
    let source = Arc::new(Source::new(bytes));
    let index = PointRouteIndex::open(
        source.clone(),
        MAXIMUM_NODE_BYTES,
        identity,
        PointRouteMetrics::default(),
    )
    .unwrap();
    let mut scratch = vec![0xa5; 31];
    let pointer = scratch.as_ptr();
    let reads = source.reads.lock().unwrap().len();
    for mut budget in [
        budget(u64::from(summary.root_bytes) - 1),
        ResourceBudget::new(1_500, u64::MAX, Deadline::after(Duration::ZERO)),
    ] {
        let expected = if budget.remaining_io_bytes() == u64::MAX {
            "DEADLINE_EXCEEDED"
        } else {
            "BUDGET_EXCEEDED"
        };
        assert_eq!(
            index
                .load_node(root(summary), &mut budget, true, &mut scratch)
                .unwrap_err()
                .code,
            expected
        );
        assert_eq!(scratch, vec![0xa5; 31]);
        assert_eq!(scratch.as_ptr(), pointer);
        assert_eq!(source.reads.lock().unwrap().len(), reads);
    }
    let mut invalid = root(summary);
    invalid.offset = 1;
    let mut available = budget(u64::MAX);
    assert_eq!(
        index
            .load_node(invalid, &mut available, true, &mut scratch)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(available.remaining_io_bytes(), u64::MAX);
    assert_eq!(scratch, vec![0xa5; 31]);
    assert_eq!(source.reads.lock().unwrap().len(), reads);
}

#[test]
fn reused_scratch_preserves_source_and_checksum_failure_semantics() {
    let (bytes, summary, _, identity) = fixture();
    let source = Arc::new(Source::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index = PointRouteIndex::open(
        source.clone(),
        MAXIMUM_NODE_BYTES,
        identity,
        metrics.clone(),
    )
    .unwrap();
    let mut scratch = Vec::with_capacity(MAXIMUM_NODE_BYTES);
    source.fail.store(true, Ordering::Relaxed);
    let mut funded = budget(u64::from(summary.root_bytes));
    let error = index
        .load_node(root(summary), &mut funded, true, &mut scratch)
        .unwrap_err();
    assert_eq!(error.code, "ARTIFACT_RANGE_IO");
    assert!(error.message.contains("route-source-probe"));
    assert_eq!(funded.remaining_io_bytes(), 0);
    assert_eq!(metrics.snapshot().read_failures, 1);
    assert_eq!(metrics.snapshot().read_calls, 0);
    source.fail.store(false, Ordering::Relaxed);
    source.bytes.lock().unwrap()[summary.root_offset as usize] ^= 1;
    assert_eq!(
        index
            .load_node(root(summary), &mut budget(u64::MAX), true, &mut scratch)
            .unwrap_err()
            .message,
        "point-route child checksum is invalid"
    );
    assert_eq!(metrics.snapshot().checksum_failures, 1);
    assert_eq!(metrics.snapshot().nodes_verified, 0);
    source.bytes.lock().unwrap()[summary.root_offset as usize] ^= 1;
    index
        .load_node(root(summary), &mut budget(u64::MAX), true, &mut scratch)
        .unwrap();
    assert_eq!(metrics.snapshot().nodes_verified, 1);
    assert_eq!(metrics.snapshot().read_calls, 2);
}

#[test]
fn underreported_header_counts_fail_before_unaccounted_allocations_or_reads() {
    let (bytes, summary, keys, identity) = fixture();
    for node_count in [summary.node_count, 1] {
        let mut bytes = bytes.clone();
        let reduced = PointRouteFileSummary {
            leaf_count: 1,
            node_count,
            ..summary
        };
        bytes[..POINT_ROUTE_FILE_HEADER_BYTES].copy_from_slice(
            &encode_point_route_file_header(MAXIMUM_NODE_BYTES, identity, reduced).unwrap(),
        );
        let source = Arc::new(Source::new(bytes));
        let metrics = PointRouteMetrics::default();
        let index = PointRouteIndex::open(
            source.clone(),
            MAXIMUM_NODE_BYTES,
            identity,
            metrics.clone(),
        )
        .unwrap();
        let selected = if node_count == 1 {
            &keys[..1]
        } else {
            keys.as_slice()
        };
        let error = index.locate(selected, &mut budget(u64::MAX)).unwrap_err();
        assert_eq!(error.code, "PAGED_VECTOR_POINT_ROUTE_CORRUPT");
        assert_eq!(
            error.message,
            if node_count == 1 {
                "point-route visited node count exceeds its header"
            } else {
                "point-route frontier exceeds its declared leaf count"
            }
        );
        assert_eq!(metrics.snapshot().nodes_verified, 1);
        assert_eq!(source.reads.lock().unwrap().len(), 2);
    }
}
