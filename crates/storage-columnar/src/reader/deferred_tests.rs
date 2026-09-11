use std::io::{Error, ErrorKind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::Digest;
use cognivium_types::{CommitSeq, ResourceId};

use super::*;
use crate::model::{PayloadCompression, RowOperation};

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
    SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source,
        0..length as u64,
        limits,
        cache,
        Arc::new(ColumnCodecRegistry::with_builtins()),
        expected,
    )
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
        for group in full.groups.iter() {
            let start = group.offset as u64;
            let end = start + group.length as u64;
            let offsets = opening_reads
                .iter()
                .filter(|(offset, _)| start <= *offset && *offset < end)
                .map(|(offset, _)| *offset)
                .collect::<Vec<_>>();
            assert!(offsets.len() >= 5);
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
}
