use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::{ResourceId, TenantId};

use super::*;

#[derive(Debug)]
struct ScrubSource {
    bytes: Vec<u8>,
    reads: AtomicU64,
}

impl ScrubSource {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            reads: AtomicU64::new(0),
        }
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }
}

impl ArtifactByteSource for ScrubSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds usize"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflows"))?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?,
        );
        self.reads.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn identity() -> PointRouteFileIdentity {
    PointRouteFileIdentity {
        fp32_data_file_bytes: 100_000_000,
        partition_model_digest: *blake3::hash(b"partition-model").as_bytes(),
        locality_layout_digest: *blake3::hash(b"locality-layout").as_bytes(),
    }
}

fn record(index: u32) -> PointRouteRecord {
    PointRouteRecord {
        key: PointRouteKey::new(
            TenantId::parse("tenant").unwrap(),
            ResourceId::parse(format!("resource-{index:08}")).unwrap(),
        ),
        locator: PointLocator {
            partition_ordinal: index % 7,
            fp32_page_offset: 4_096 + u64::from(index / 4) * 32_768,
            fp32_page_bytes: 32_768,
            record_ordinal: index % 4,
            page_header_crc32: index.wrapping_mul(31),
        },
    }
}

fn budget(io_bytes: u64) -> ResourceBudget {
    ResourceBudget::new(0, io_bytes, Deadline::after(Duration::from_secs(10)))
}

#[test]
fn structural_scrub_reduces_multilevel_tree_and_visits_every_record_in_order() {
    let records = (0..3_000).map(record).collect::<Vec<_>>();
    let (bytes, summary) = build_point_route_file(records.clone(), 16 * 1024, identity()).unwrap();
    let source = Arc::new(ScrubSource::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index =
        PointRouteIndex::open(source.clone(), 16 * 1024, identity(), metrics.clone()).unwrap();
    let mut visited = Vec::new();
    let report = index
        .scrub_structural(
            &mut budget(summary.file_bytes - POINT_ROUTE_FILE_HEADER_BYTES as u64),
            |record, _budget| {
                visited.push(record.clone());
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(visited, records);
    assert_eq!(report.node_count, summary.node_count);
    assert_eq!(report.leaf_count, summary.leaf_count);
    assert_eq!(report.entry_count, summary.entry_count);
    assert_eq!(report.checked_bytes, summary.file_bytes);
    assert_eq!(report.maximum_height, summary.maximum_height);
    assert!(index.structural_scrub_memory().unwrap().peak_bytes > 16 * 1024);

    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.scrub_nodes_verified, summary.node_count);
    assert_eq!(snapshot.scrub_read_calls, summary.node_count * 2);
    assert_eq!(
        snapshot.scrub_read_bytes,
        summary.file_bytes - POINT_ROUTE_FILE_HEADER_BYTES as u64
    );
    assert_eq!(source.reads(), 1 + summary.node_count * 2);
}

#[test]
fn structural_scrub_budget_and_deadline_fail_before_the_unfunded_read() {
    let records = (0..3_000).map(record).collect::<Vec<_>>();
    let (bytes, summary) = build_point_route_file(records, 16 * 1024, identity()).unwrap();
    let source = Arc::new(ScrubSource::new(bytes));
    let metrics = PointRouteMetrics::default();
    let index =
        PointRouteIndex::open(source.clone(), 16 * 1024, identity(), metrics.clone()).unwrap();
    assert_eq!(
        index
            .scrub_structural(
                &mut budget(summary.file_bytes - POINT_ROUTE_FILE_HEADER_BYTES as u64 - 1),
                |_record, _budget| Ok(()),
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(metrics.snapshot().budget_rejections, 1);

    let calls = source.reads();
    let mut expired = ResourceBudget::new(0, u64::MAX, Deadline::after(Duration::ZERO));
    assert_eq!(
        index
            .scrub_structural(&mut expired, |_record, _budget| Ok(()))
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(source.reads(), calls);
    assert_eq!(metrics.snapshot().deadline_rejections, 1);
}

#[test]
fn structural_scrub_rejects_orphan_nodes_and_wrong_region_digest() {
    let records = (0..3_000).map(record).collect::<Vec<_>>();
    let (mut orphaned, mut summary) =
        build_point_route_file(records.clone(), 16 * 1024, identity()).unwrap();
    let root = orphaned[summary.root_offset as usize..summary.file_bytes as usize].to_vec();
    summary.root_offset = summary.file_bytes;
    summary.file_bytes += root.len() as u64;
    summary.node_count += 1;
    orphaned.extend_from_slice(&root);
    summary.nodes_digest = *blake3::hash(&orphaned[POINT_ROUTE_FILE_HEADER_BYTES..]).as_bytes();
    orphaned[..POINT_ROUTE_FILE_HEADER_BYTES]
        .copy_from_slice(&encode_point_route_file_header(16 * 1024, identity(), summary).unwrap());
    let orphaned = PointRouteIndex::open(
        Arc::new(ScrubSource::new(orphaned)),
        16 * 1024,
        identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    assert_eq!(
        orphaned
            .scrub_structural(&mut budget(u64::MAX), |_record, _budget| Ok(()))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );

    let (mut wrong_digest, mut summary) =
        build_point_route_file(records, 16 * 1024, identity()).unwrap();
    summary.nodes_digest = [7; 32];
    wrong_digest[..POINT_ROUTE_FILE_HEADER_BYTES]
        .copy_from_slice(&encode_point_route_file_header(16 * 1024, identity(), summary).unwrap());
    let metrics = PointRouteMetrics::default();
    let wrong_digest = PointRouteIndex::open(
        Arc::new(ScrubSource::new(wrong_digest)),
        16 * 1024,
        identity(),
        metrics.clone(),
    )
    .unwrap();
    assert_eq!(
        wrong_digest
            .scrub_structural(&mut budget(u64::MAX), |_record, _budget| Ok(()))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
    assert_eq!(metrics.snapshot().digest_failures, 1);
}

#[test]
fn structural_scrub_rejects_a_valid_tree_with_a_broken_leaf_chain() {
    let first = encode_point_route_leaf(&[record(1)], 0, 16 * 1024).unwrap();
    let second_offset = POINT_ROUTE_FILE_HEADER_BYTES as u64 + first.bytes.len() as u64;
    let second = encode_point_route_leaf(&[record(2)], 0, 16 * 1024).unwrap();
    let root_offset = second_offset + second.bytes.len() as u64;
    let root = encode_point_route_internal(
        1,
        &[
            PointRouteChild {
                first_key: first.first_key.clone(),
                last_key: first.last_key.clone(),
                child_offset: POINT_ROUTE_FILE_HEADER_BYTES as u64,
                child_bytes: first.bytes.len() as u32,
                child_level: 0,
                entry_count: 1,
                child_crc32: first.crc32,
            },
            PointRouteChild {
                first_key: second.first_key.clone(),
                last_key: second.last_key.clone(),
                child_offset: second_offset,
                child_bytes: second.bytes.len() as u32,
                child_level: 0,
                entry_count: 1,
                child_crc32: second.crc32,
            },
        ],
        16 * 1024,
    )
    .unwrap();
    let mut nodes = first.bytes;
    nodes.extend_from_slice(&second.bytes);
    nodes.extend_from_slice(&root.bytes);
    let summary = PointRouteFileSummary {
        entry_count: 2,
        node_count: 3,
        leaf_count: 2,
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
    let index = PointRouteIndex::open(
        Arc::new(ScrubSource::new(bytes)),
        16 * 1024,
        identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    assert_eq!(
        index
            .scrub_structural(&mut budget(u64::MAX), |_record, _budget| Ok(()))
            .unwrap_err()
            .code,
        "PAGED_VECTOR_POINT_ROUTE_CORRUPT"
    );
}

#[test]
fn empty_structural_scrub_is_canonical_and_performs_no_node_read() {
    let source = Arc::new(ScrubSource::new(
        build_empty_point_route_file(16 * 1024, identity()).unwrap(),
    ));
    let index = PointRouteIndex::open(
        source.clone(),
        16 * 1024,
        identity(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    let report = index
        .scrub_structural(&mut budget(0), |_record, _budget| Ok(()))
        .unwrap();
    assert_eq!(report.entry_count, 0);
    assert_eq!(report.node_count, 0);
    assert_eq!(report.checked_bytes, POINT_ROUTE_FILE_HEADER_BYTES as u64);
    assert_eq!(source.reads(), 1);
}
