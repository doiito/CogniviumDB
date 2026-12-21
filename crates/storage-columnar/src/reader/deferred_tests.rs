use std::io::{Error, ErrorKind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::Digest;
use cognivium_types::{CommitSeq, ResourceId};

use super::*;
use crate::model::{PayloadCompression, RowOperation};

mod adjacent;
mod layout;
mod page_memory;
mod probe;
mod sparse;

#[derive(Debug)]
struct CountingSource {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<(u64, usize)>>,
    calls: AtomicU64,
    read_bytes: AtomicU64,
}

impl CountingSource {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Mutex::new(bytes),
            reads: Mutex::new(Vec::new()),
            calls: AtomicU64::new(0),
            read_bytes: AtomicU64::new(0),
        }
    }

    fn flip(&self, offset: usize) {
        self.bytes.lock().unwrap()[offset] ^= 0x5a;
    }

    fn reads(&self) -> Vec<(u64, usize)> {
        self.reads.lock().unwrap().clone()
    }
}

impl ByteSource for CountingSource {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.reads.lock().unwrap().push((offset, buffer.len()));
        let start = usize::try_from(offset)
            .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
        let end = start
            .checked_add(buffer.len())
            .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
        let bytes = self.bytes.lock().unwrap();
        buffer.copy_from_slice(
            bytes
                .get(start..end)
                .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "short source"))?,
        );
        self.read_bytes
            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
        Ok(())
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage {
            read_calls: self.calls.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            read_errors: 0,
            ..ByteSourceUsage::default()
        }
    }
}

fn limits(compression: PayloadCompression) -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 4,
        max_cached_row_group_bytes: 1,
        payload_page_bytes: 4 * 1024,
        max_read_extent_bytes: 64 * 1024,
        payload_compression: compression,
        ..ColumnarLimits::default()
    }
}

fn rows(count: usize, payload_bytes: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|index| PhysicalRow {
            resource_id: ResourceId::parse(format!("deferred-{index:04}")).unwrap(),
            commit_seq: CommitSeq(index as u64 + 1),
            type_url: if index % 2 == 0 { "type.a" } else { "type.b" }.into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'a' + (index % 23) as u8; payload_bytes],
        })
        .collect()
}

fn expected(bytes: &[u8], rows: usize) -> ExpectedSegmentIntegrity {
    ExpectedSegmentIntegrity {
        digest: Digest::blake3(bytes),
        crc32: cognivium_common::checksum::hash(bytes),
        row_count: rows,
    }
}

fn open_deferred(
    source: Arc<CountingSource>,
    length: usize,
    limits: ColumnarLimits,
    expected: ExpectedSegmentIntegrity,
) -> Result<SegmentReader> {
    let cache = RowGroupCachePool::from_limits(&limits)?;
    open_deferred_with_cache(source, length, limits, expected, cache)
}

fn open_deferred_with_cache(
    source: Arc<CountingSource>,
    length: usize,
    limits: ColumnarLimits,
    expected: ExpectedSegmentIntegrity,
    cache: RowGroupCachePool,
) -> Result<SegmentReader> {
    SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source,
        0..length as u64,
        limits,
        cache,
        Arc::new(ColumnCodecRegistry::with_builtins()),
        expected,
    )
}

fn rewrite_first_metadata_prefix(bytes: &mut [u8], declared: u32) {
    let group = 64usize;
    bytes[group + 60..group + 64].copy_from_slice(&declared.to_le_bytes());
    let mut crc = cognivium_common::checksum::Hasher::new();
    crc.update(&bytes[group..group + 56]);
    crc.update(&bytes[group + 60..group + 64]);
    bytes[group + 56..group + 60].copy_from_slice(&crc.finalize().to_le_bytes());
}

#[test]
fn deferred_open_skips_payload_and_preserves_point_batch_and_verify() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let configured = limits(compression);
        let values = rows(64, 8 * 1024);
        let bytes = SegmentReader::build_sorted(values.clone(), configured.clone())
            .unwrap()
            .0;
        let full_source = Arc::new(CountingSource::new(bytes.clone()));
        let full = SegmentReader::open_source_region_with_cache(
            full_source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            RowGroupCachePool::from_limits(&configured).unwrap(),
        )
        .unwrap();
        let full_open_bytes = full_source.usage().read_bytes;

        let deferred_source = Arc::new(CountingSource::new(bytes.clone()));
        let deferred = open_deferred(
            deferred_source.clone(),
            bytes.len(),
            configured,
            expected(&bytes, values.len()),
        )
        .unwrap();
        let deferred_open_bytes = deferred_source.usage().read_bytes;
        assert_eq!(
            deferred.integrity_state(),
            SegmentIntegrityState::DeferredPayload
        );
        if compression == PayloadCompression::Raw {
            assert!(
                deferred_open_bytes * 4 < full_open_bytes,
                "deferred={deferred_open_bytes} full={full_open_bytes} compression={compression:?}"
            );
        } else {
            assert!(deferred_open_bytes < full_open_bytes);
        }
        let usage = deferred.integrity_usage();
        assert_eq!(usage.deferred_opens, 1);
        assert_eq!(usage.full_opens, 0);
        assert!(usage.deferred_open_payload_pages > 0);
        assert!(
            usage.deferred_open_payload_bytes > 500_000 || compression != PayloadCompression::Raw
        );
        let opening_reads = deferred_source.reads();
        assert_eq!(
            usage.deferred_open_coalesced_groups,
            full.groups.len() as u64
        );
        assert_eq!(usage.deferred_open_legacy_groups, 0);
        assert!(usage.deferred_open_metadata_bytes > 0);
        for (index, group) in full.groups.iter().enumerate() {
            let start = group.offset as u64;
            let end = start + group.length as u64;
            let offsets = opening_reads
                .iter()
                .filter(|(offset, _)| start <= *offset && *offset < end)
                .map(|(offset, _)| *offset)
                .collect::<Vec<_>>();
            let expected = if index == 0 {
                vec![start, start + 64, end - 56]
            } else {
                vec![start + 64, end - 56]
            };
            assert_eq!(offsets, expected, "unexpected deferred reads");
            assert!(
                offsets.windows(2).all(|pair| pair[0] <= pair[1]),
                "deferred group reads must move monotonically for HDD: {offsets:?}"
            );
        }

        let ids = [
            ResourceId::parse("deferred-0002").unwrap(),
            ResourceId::parse("deferred-0031").unwrap(),
            ResourceId::parse("deferred-0063").unwrap(),
        ];
        let references = ids.iter().collect::<Vec<_>>();
        assert_eq!(
            deferred
                .visible_lazy_batch(&references, CommitSeq(64), None)
                .unwrap()
                .into_iter()
                .map(|row| row.unwrap().materialize().unwrap())
                .collect::<Vec<_>>(),
            ids.iter()
                .map(|id| full.visible(id, CommitSeq(64)).unwrap().unwrap())
                .collect::<Vec<_>>()
        );
        deferred.verify().unwrap();
        let usage = deferred.integrity_usage();
        assert_eq!(usage.full_verifications, 1);
        assert_eq!(usage.full_verification_failures, 0);
        assert_eq!(
            deferred.integrity_state(),
            SegmentIntegrityState::DeferredPayload
        );
    }
}

#[test]
fn deferred_payload_corruption_is_caught_on_hit_and_full_verify() {
    let configured = limits(PayloadCompression::Raw);
    let values = rows(8, 8 * 1024);
    let (bytes, layout_reader) = SegmentReader::build_sorted(values, configured.clone()).unwrap();
    let page = match &layout_reader.groups.last().unwrap().storage {
        GroupStorage::V3(layout) => layout.payload_pages.last().unwrap().clone(),
        GroupStorage::V2 => panic!("writer must emit v3"),
    };
    let source = Arc::new(CountingSource::new(bytes.clone()));
    source.flip(page.physical_range.start);
    let reader = open_deferred(source, bytes.len(), configured, expected(&bytes, 8)).unwrap();
    assert!(
        reader
            .visible(&ResourceId::parse("deferred-0000").unwrap(), CommitSeq(8))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        reader
            .visible(&ResourceId::parse("deferred-0007").unwrap(), CommitSeq(8))
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );
    assert_eq!(reader.verify().unwrap_err().code, "COLUMNAR_CORRUPT");
    let usage = reader.integrity_usage();
    assert_eq!(usage.full_verifications, 1);
    assert_eq!(usage.full_verification_failures, 1);
}

#[test]
fn deferred_open_rejects_bad_manifest_proof_and_metadata_corruption() {
    let configured = limits(PayloadCompression::Raw);
    let (bytes, layout_reader) =
        SegmentReader::build_sorted(rows(8, 1024), configured.clone()).unwrap();
    let mut wrong = expected(&bytes, 8);
    wrong.row_count = 7;
    assert_eq!(
        open_deferred(
            Arc::new(CountingSource::new(bytes.clone())),
            bytes.len(),
            configured.clone(),
            wrong,
        )
        .unwrap_err()
        .code,
        "COLUMNAR_CORRUPT"
    );
    let mut wrong = expected(&bytes, 8);
    wrong.digest.value = "ABC".into();
    assert_eq!(
        open_deferred(
            Arc::new(CountingSource::new(bytes.clone())),
            bytes.len(),
            configured.clone(),
            wrong,
        )
        .unwrap_err()
        .code,
        "COLUMNAR_CORRUPT"
    );

    let authority = match &layout_reader.groups[0].storage {
        GroupStorage::V3(layout) => layout.columns[0].range.start,
        GroupStorage::V2 => panic!("writer must emit v3"),
    };
    let source = Arc::new(CountingSource::new(bytes.clone()));
    source.flip(authority);
    assert_eq!(
        open_deferred(source, bytes.len(), configured.clone(), expected(&bytes, 8),)
            .unwrap_err()
            .code,
        "COLUMNAR_CORRUPT"
    );

    let v2 = crate::codec::encode_v2_fixture(rows(2, 8), &configured).unwrap();
    let legacy = open_deferred(
        Arc::new(CountingSource::new(v2.clone())),
        v2.len(),
        configured,
        expected(&v2, 2),
    )
    .unwrap();
    assert_eq!(
        legacy.integrity_state(),
        SegmentIntegrityState::FullyVerified
    );
    let legacy_usage = legacy.integrity_usage();
    assert_eq!(legacy_usage.source_schema_summary_available_groups, 1);
    assert_eq!(legacy_usage.source_schema_summary_unavailable_groups, 0);
    assert!(legacy_usage.source_schema_summary_retained_bytes > 0);
}

#[test]
fn mixed_schema_summary_counts_survive_open_modes_and_shared_verification() {
    let mut configured = limits(PayloadCompression::Raw);
    configured.row_group_rows = crate::source_schema_summary::MAX_SOURCE_SCHEMA_SUMMARY_TYPES + 1;
    let mut values = rows(configured.row_group_rows + 1, 16);
    for (index, row) in values.iter_mut().enumerate() {
        row.type_url = format!("type.mixed-counter-{index}");
    }
    let current = SegmentReader::build_sorted(values.clone(), configured.clone())
        .unwrap()
        .0;
    let minor0 = crate::format_v3::downgrade_to_minor0_fixture(current.clone()).unwrap();
    let v2 = crate::codec::encode_v2_fixture(values.clone(), &configured).unwrap();
    for bytes in [v2, minor0, current] {
        let fully = SegmentReader::open(bytes.clone(), configured.clone()).unwrap();
        assert_eq!(fully.all_rows().unwrap(), values);
        assert_eq!(fully.groups.len(), 2);
        let retained = fully
            .groups
            .iter()
            .map(|g| u64::try_from(g.source_schema_summary.retained_bytes()).unwrap())
            .sum::<u64>();
        let deferred = open_deferred(
            Arc::new(CountingSource::new(bytes.clone())),
            bytes.len(),
            configured.clone(),
            expected(&bytes, values.len()),
        )
        .unwrap();
        for reader in [&fully, &deferred] {
            let usage = reader.integrity_usage();
            assert_eq!(usage.source_schema_summary_available_groups, 1);
            assert_eq!(usage.source_schema_summary_unavailable_groups, 1);
            assert_eq!(usage.source_schema_summary_retained_bytes, retained);
            let is_full =
                u64::from(reader.integrity_state() == SegmentIntegrityState::FullyVerified);
            assert_eq!(usage.full_opens, is_full);
            assert_eq!(usage.deferred_opens, 1 - is_full);
            assert_eq!(usage.full_verifications, 0);
            reader.clone().verify().unwrap();
            let verified = reader.integrity_usage();
            assert_eq!(verified.full_verifications, 1);
            assert_eq!(verified.full_verification_failures, 0);
            assert_eq!(verified.source_schema_summary_available_groups, 1);
            assert_eq!(verified.source_schema_summary_unavailable_groups, 1);
            assert_eq!(verified.source_schema_summary_retained_bytes, retained);
        }
    }
}

#[test]
fn minor0_deferred_open_remains_compatible_and_is_accounted_separately() {
    let configured = limits(PayloadCompression::Raw);
    let values = rows(8, 4 * 1024);
    let current = SegmentReader::build_sorted(values.clone(), configured.clone())
        .unwrap()
        .0;
    let legacy = crate::format_v3::downgrade_to_minor0_fixture(current).unwrap();
    let fully_opened = SegmentReader::open(legacy.clone(), configured.clone()).unwrap();
    assert_eq!(fully_opened.all_rows().unwrap(), values);

    let source = Arc::new(CountingSource::new(legacy.clone()));
    let deferred = open_deferred(
        Arc::clone(&source),
        legacy.len(),
        configured,
        expected(&legacy, 8),
    )
    .unwrap();
    let usage = deferred.integrity_usage();
    assert_eq!(usage.deferred_open_coalesced_groups, 0);
    assert_eq!(usage.deferred_open_legacy_groups, 2);
    assert!(usage.deferred_open_metadata_bytes > 0);
    assert_eq!(usage.source_schema_summary_available_groups, 2);
    assert_eq!(usage.source_schema_summary_unavailable_groups, 0);
    assert!(usage.source_schema_summary_retained_bytes > 0);
    assert_eq!(
        usage.source_schema_summary_retained_bytes,
        fully_opened
            .integrity_usage()
            .source_schema_summary_retained_bytes
    );
    for (index, group) in fully_opened.groups.iter().enumerate() {
        let start = group.offset as u64;
        let end = start + group.length as u64;
        let offsets = source
            .reads()
            .into_iter()
            .filter(|(offset, _)| start <= *offset && *offset < end)
            .map(|(offset, _)| offset)
            .collect::<Vec<_>>();
        assert_eq!(
            offsets.len(),
            if index == 0 { 6 } else { 5 },
            "unexpected legacy reads: {offsets:?}"
        );
        assert!(offsets.windows(2).all(|pair| pair[0] <= pair[1]));
    }
}

#[test]
fn minor1_metadata_prefix_length_is_crc_bound_and_shape_verified() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = SegmentReader::build_sorted(rows(4, 8 * 1024), configured.clone())
        .unwrap()
        .0;
    let declared = u32::from_le_bytes(bytes[124..128].try_into().unwrap());
    assert!(declared > 1);
    for forged in [0, declared - 1, declared + 1] {
        let mut changed = bytes.clone();
        rewrite_first_metadata_prefix(&mut changed, forged);
        assert_eq!(
            open_deferred(
                Arc::new(CountingSource::new(changed.clone())),
                changed.len(),
                configured.clone(),
                expected(&bytes, 4),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
        assert_eq!(
            SegmentReader::open(changed, configured.clone())
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );
    }

    let mut unsupported = bytes.clone();
    unsupported[74..76].copy_from_slice(&3u16.to_le_bytes());
    assert_eq!(
        open_deferred(
            Arc::new(CountingSource::new(unsupported.clone())),
            unsupported.len(),
            configured,
            expected(&bytes, 4),
        )
        .unwrap_err()
        .code,
        "INCOMPATIBLE_FORMAT"
    );
}

fn measured_deferred_peak(bytes: &[u8], limits: &ColumnarLimits, rows: usize) -> usize {
    let parent = cognivium_common::SharedMemoryBudget::new(8 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(limits, parent.clone()).unwrap();
    let reader = open_deferred_with_cache(
        Arc::new(CountingSource::new(bytes.to_vec())),
        bytes.len(),
        limits.clone(),
        expected(bytes, rows),
        cache,
    )
    .unwrap();
    let peak = parent.usage().peak;
    drop(reader);
    assert_eq!(parent.usage().used, 0);
    peak
}

#[test]
fn minor1_prefix_memory_rejection_precedes_tail_io_and_retry_releases() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = SegmentReader::build_sorted(rows(4, 8 * 1024), configured.clone())
        .unwrap()
        .0;
    let declared = u32::from_le_bytes(bytes[124..128].try_into().unwrap()) as usize;
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let parent = cognivium_common::SharedMemoryBudget::new(declared - 1);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let error = open_deferred_with_cache(
        Arc::clone(&source),
        bytes.len(),
        configured.clone(),
        expected(&bytes, 4),
        cache.clone(),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    assert!(!source.reads().iter().any(|(offset, _)| *offset == 64 + 64));
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    assert_eq!(parent.usage().used, 0);

    let retry_source = Arc::new(CountingSource::new(bytes.clone()));
    // Measure the complete fixture's required peak first, including the newly
    // admitted decode scratch. The original prefix rejection cap above stays.
    let complete_open_peak = measured_deferred_peak(&bytes, &configured, 4);
    let retry_parent = cognivium_common::SharedMemoryBudget::new(complete_open_peak);
    let retry_cache =
        RowGroupCachePool::from_limits_with_memory(&configured, retry_parent.clone()).unwrap();
    let reader = open_deferred_with_cache(
        Arc::clone(&retry_source),
        bytes.len(),
        configured,
        expected(&bytes, 4),
        retry_cache.clone(),
    )
    .unwrap();
    assert_eq!(reader.integrity_usage().deferred_open_coalesced_groups, 1);
    drop(reader);
    assert_eq!(retry_cache.usage().unwrap().source_buffer_memory.used, 0);
    assert_eq!(retry_parent.usage().used, 0);
}
