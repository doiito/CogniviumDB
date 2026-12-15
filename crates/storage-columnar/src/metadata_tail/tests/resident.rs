//! Resident metadata preserves the same physical queries, proofs and owners.
use super::*;
use cognivium_common::{Result, StableError};
use cognivium_types::CommitSeq;
use std::io;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;

#[derive(Debug, Clone, Copy)]
enum Capability {
    None,
    Exact,
    Short,
    Long,
}

#[derive(Debug)]
struct ResidentSource {
    bytes: Arc<[u8]>,
    data: Range<u64>,
    metadata: Range<u64>,
    capability: Capability,
    reads: Mutex<Vec<(u64, usize)>>,
    fail_data: AtomicBool,
}

impl ResidentSource {
    fn new(bytes: Vec<u8>, prefix: usize, capability: Capability) -> Arc<Self> {
        let metadata = (prefix + u64_at(&bytes[prefix..], 48)) as u64..(bytes.len() - 128) as u64;
        Arc::new(Self {
            bytes: bytes.into(),
            data: (prefix + 64) as u64..metadata.start,
            metadata,
            capability,
            reads: Mutex::new(Vec::new()),
            fail_data: AtomicBool::new(false),
        })
    }
}

impl ByteSource for ResidentSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads.lock().unwrap().push((offset, output.len()));
        let end = offset
            .checked_add(output.len() as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if offset < self.metadata.end
            && end > self.metadata.start
            && !matches!(self.capability, Capability::None)
        {
            return Err(io::Error::other(
                "resident metadata must not require source reads",
            ));
        }
        if self.fail_data.load(Ordering::Relaxed) && offset < self.data.end && end > self.data.start
        {
            return Err(io::Error::other(StableError::new(
                "IO_ADMISSION_TIMEOUT",
                "injected original source failure",
            )));
        }
        let start = usize::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        let end = usize::try_from(end).map_err(|_| io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        );
        Ok(())
    }

    fn resident_slice(&self, offset: u64, length: usize) -> Option<&[u8]> {
        if offset != self.metadata.start || length as u64 != self.metadata.end - offset {
            return None;
        }
        let start = offset as usize;
        let end = self.metadata.end as usize;
        match self.capability {
            Capability::None => None,
            Capability::Exact => Some(&self.bytes[start..end]),
            Capability::Short => Some(&self.bytes[start..end - 1]),
            Capability::Long => Some(&self.bytes[start..end + 1]),
        }
    }
}

fn expected(stats: &MetadataTailEncodeStats) -> ExpectedMetadataTailIntegrity {
    ExpectedMetadataTailIntegrity {
        segment: ExpectedSegmentIntegrity {
            digest: stats.segment.digest.clone(),
            crc32: stats.segment.crc32,
            row_count: stats.segment.rows,
        },
        metadata: stats.metadata.clone(),
    }
}

fn bound(
    source: Arc<ResidentSource>,
    prefix: usize,
    configured: ColumnarLimits,
    typed: bool,
    proof: ExpectedMetadataTailIntegrity,
    cache: RowGroupCachePool,
) -> Result<SegmentReader> {
    let length = source.len();
    SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_bound(
        source,
        prefix as u64..length,
        configured,
        cache,
        codecs(typed),
        proof,
    )
}

#[test]
fn resident_tail_open_preserves_v3_mvcc_typed_and_physical_queries() {
    for count in [0, 1, 7, 384] {
        for typed in [false, true] {
            let mut configured = limits();
            configured.point_filter = PointFilterPolicy::blocked_bloom12();
            let mut values = Vec::new();
            for mut row in rows(count, 8192) {
                row.commit_seq = CommitSeq(1);
                values.push(row.clone());
                row.commit_seq = CommitSeq(3);
                if values.len() % 3 == 0 {
                    row.operation = RowOperation::Delete;
                    row.payload.clear();
                }
                values.push(row);
            }
            let (bytes, stats, old) = encode(values.clone(), configured.clone(), typed, 17);
            let original =
                SegmentReader::open_with_codec_registry(old, configured.clone(), codecs(typed))
                    .unwrap();
            let source = ResidentSource::new(bytes, 17, Capability::Exact);
            let cache = RowGroupCachePool::from_limits(&configured).unwrap();
            let reader = bound(
                source.clone(),
                17,
                configured,
                typed,
                expected(&stats),
                cache,
            )
            .unwrap();
            assert_eq!(source.reads.lock().unwrap().len(), 2);
            assert_eq!(reader.file_digest(), &stats.segment.digest);
            assert_eq!(reader.file_crc32(), stats.segment.crc32);
            assert_eq!(reader.all_rows().unwrap(), values);
            for snapshot in [0, 1, 2, 3, 99] {
                assert_eq!(
                    reader.visible_rows(CommitSeq(snapshot)).unwrap(),
                    original.visible_rows(CommitSeq(snapshot)).unwrap()
                );
                let mut ids: Vec<_> = values.iter().map(|row| row.resource_id.clone()).collect();
                ids.push(cognivium_types::ResourceId::parse("tail-999999").unwrap());
                ids.sort();
                ids.dedup();
                let refs: Vec<_> = ids.iter().collect();
                let actual: Vec<_> = reader
                    .visible_lazy_batch(&refs, CommitSeq(snapshot), None)
                    .unwrap()
                    .into_iter()
                    .map(|row| row.map(|row| row.materialize().unwrap()))
                    .collect();
                let control: Vec<_> = ids
                    .iter()
                    .map(|id| original.visible(id, CommitSeq(snapshot)).unwrap())
                    .collect();
                assert_eq!(actual, control);
                for (id, wanted) in ids.iter().zip(control.iter()) {
                    assert_eq!(&reader.visible(id, CommitSeq(snapshot)).unwrap(), wanted);
                }
            }
            if typed {
                let registry = codecs(true);
                let selection = TypedColumnSelection::from_schema(
                    registry.typed_projections().schema(17, 1).unwrap(),
                    1,
                )
                .unwrap();
                assert_eq!(
                    reader
                        .read_typed_physical_column(&selection)
                        .unwrap()
                        .groups,
                    original
                        .read_typed_physical_column(&selection)
                        .unwrap()
                        .groups
                );
            }
            reader.verify().unwrap();
            assert!(
                source
                    .reads
                    .lock()
                    .unwrap()
                    .iter()
                    .all(
                        |(offset, length)| *offset + *length as u64 <= source.metadata.start
                            || *offset >= source.metadata.end
                    )
            );
        }
    }
}

#[test]
fn resident_tail_open_removes_only_real_window_charge_and_last_clone_refunds_parent() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 17);
    let mut measurements = Vec::new();
    for capability in [Capability::None, Capability::Exact] {
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let cache =
            RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
        let source = ResidentSource::new(bytes.clone(), 17, capability);
        let weak = Arc::downgrade(&source);
        let reader = bound(
            source.clone(),
            17,
            configured.clone(),
            false,
            expected(&stats),
            cache.clone(),
        )
        .unwrap();
        let reads = source.reads.lock().unwrap().clone();
        let metadata_reads: Vec<_> = reads
            .iter()
            .filter(|(at, _)| *at >= source.metadata.start && *at < source.metadata.end)
            .collect();
        let metadata_bytes = metadata_reads
            .iter()
            .map(|(_, length)| *length)
            .sum::<usize>();
        if matches!(capability, Capability::None) {
            assert_eq!(
                metadata_bytes as u64,
                source.metadata.end - source.metadata.start
            );
        } else {
            assert_eq!(metadata_bytes, 0);
        }
        let usage = cache.usage().unwrap();
        assert_eq!(usage.source_buffer_memory.used, 0);
        measurements.push((parent.usage().used, usage.source_buffer_memory.peak));
        let retained = parent.usage().used;
        let clone = reader.clone();
        drop(source);
        drop(reader);
        assert!(weak.upgrade().is_some());
        assert_eq!(parent.usage().used, retained);
        drop(clone);
        drop(cache);
        assert!(weak.upgrade().is_none());
        assert_eq!(parent.usage().used, 0);
    }
    assert_eq!(measurements[0].0, measurements[1].0);
    assert_eq!(measurements[0].1 - measurements[1].1, 4096);
}

#[test]
fn resident_tail_invalid_capability_and_wrong_trusted_root_refuse_without_leaks() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(7, 8192), configured.clone(), false, 17);
    for capability in [Capability::Short, Capability::Long, Capability::Exact] {
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let cache =
            RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
        let source = ResidentSource::new(bytes.clone(), 17, capability);
        let mut proof = expected(&stats);
        if matches!(capability, Capability::Exact) {
            proof.metadata.root = Digest::blake3(b"another trusted metadata root");
        }
        let error = bound(
            source.clone(),
            17,
            configured.clone(),
            false,
            proof,
            cache.clone(),
        )
        .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CORRUPT");
        assert_eq!(parent.usage().used, 0);
        assert_eq!(source.reads.lock().unwrap().len(), 2);
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    }
}

#[test]
fn resident_tail_fresh_verify_preserves_original_source_error_and_can_retry() {
    let configured = limits();
    let values = rows(7, 8192);
    let (bytes, stats, _) = encode(values.clone(), configured.clone(), false, 17);
    let source = ResidentSource::new(bytes, 17, Capability::Exact);
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let reader = bound(
        source.clone(),
        17,
        configured,
        false,
        expected(&stats),
        cache.clone(),
    )
    .unwrap();
    assert_eq!(reader.all_rows().unwrap(), values);
    let before = parent.usage().used;
    source.fail_data.store(true, Ordering::Relaxed);
    assert_eq!(reader.verify().unwrap_err().code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(parent.usage().used, before);
    source.fail_data.store(false, Ordering::Relaxed);
    reader.verify().unwrap();
    drop(reader);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn resident_tail_full_verify_rejects_rehashed_metadata_copy_corruption() {
    let configured = limits();
    let (mut bytes, _, _) = encode(rows(7, 8192), configured.clone(), false, 17);
    let metadata = 17 + u64_at(&bytes[17..], 48);
    let footer = bytes.len() - 128;
    bytes[metadata + 32 + 64] ^= 1;
    let mut root = blake3::Hasher::new();
    root.update(b"CogniviumDB columnar metadata tail v4\0");
    root.update(&bytes[17..17 + 64]);
    root.update(&bytes[metadata..footer]);
    let content = *blake3::hash(&bytes[17..footer]).as_bytes();
    bytes[footer + 32..footer + 64].copy_from_slice(&content);
    bytes[footer + 64..footer + 96].copy_from_slice(root.finalize().as_bytes());
    let mut crc = cognivium_common::checksum::Hasher::new();
    crc.update(&bytes[footer..footer + 120]);
    crc.update(&bytes[footer + 124..]);
    bytes[footer + 120..footer + 124].copy_from_slice(&crc.finalize().to_le_bytes());
    let source = ResidentSource::new(bytes, 17, Capability::Exact);
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let length = source.len();
    let error = SegmentReader::open_source_region_with_cache_and_codecs(
        source,
        17..length,
        configured,
        cache,
        codecs(false),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_CORRUPT");
    assert!(error.message.contains("copy differs"));
}
