use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize};

#[derive(Debug)]
pub(super) struct CountingSource {
    bytes: Vec<u8>,
    pub(super) calls: AtomicUsize,
    pub(super) fail: AtomicBool,
    pub(super) panic_reads: AtomicBool,
}
impl ByteSource for CountingSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        assert!(
            !self.panic_reads.load(Ordering::Relaxed),
            "controlled source panic"
        );
        if self.fail.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("controlled source failure"));
        }
        let start = usize::try_from(offset).map_err(std::io::Error::other)?;
        let end = start
            .checked_add(buffer.len())
            .ok_or_else(|| std::io::Error::other("source range overflow"))?;
        buffer.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| std::io::Error::other("source range absent"))?,
        );
        Ok(())
    }
}
pub(super) fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 4,
        max_cached_row_group_bytes: 1,
        ..ColumnarLimits::default()
    }
}
pub(super) fn rows(count: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|i| PhysicalRow {
            resource_id: ResourceId::parse(format!("budget-{i:04}")).unwrap(),
            commit_seq: CommitSeq(i as u64 + 1),
            type_url: "budget.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'x'; 1024],
        })
        .collect()
}
pub(super) fn reader(rows: Vec<PhysicalRow>, legacy: bool) -> (SegmentReader, Arc<CountingSource>) {
    reader_mode(rows, legacy, true)
}
pub(super) fn reader_mode(
    rows: Vec<PhysicalRow>,
    legacy: bool,
    deferred: bool,
) -> (SegmentReader, Arc<CountingSource>) {
    let count = rows.len();
    let bytes = if legacy {
        crate::codec::encode_v2_fixture(rows, &limits()).unwrap()
    } else {
        encode(rows, &limits()).unwrap()
    };
    let length = bytes.len();
    let expected = ExpectedSegmentIntegrity {
        digest: Digest::blake3(&bytes),
        crc32: cognivium_common::checksum::hash(&bytes),
        row_count: count,
    };
    let source = Arc::new(CountingSource {
        bytes,
        calls: AtomicUsize::new(0),
        fail: AtomicBool::new(false),
        panic_reads: AtomicBool::new(false),
    });
    let cache = RowGroupCachePool::from_limits(&limits()).unwrap();
    let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
    let reader = if deferred {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..length as u64,
            limits(),
            cache,
            codecs,
            expected,
        )
    } else {
        SegmentReader::open_source_region_with_cache_and_codecs(
            source.clone(),
            0..length as u64,
            limits(),
            cache,
            codecs,
        )
    }
    .unwrap();
    (reader, source)
}
pub(super) fn lower(index: usize) -> ResourceId {
    ResourceId::parse(format!("budget-{index:04}")).unwrap()
}
