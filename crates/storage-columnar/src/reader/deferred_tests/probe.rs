use super::*;
use cognivium_common::SharedMemoryBudget;

fn open_selected(
    source: Arc<dyn ByteSource>,
    region: std::ops::Range<u64>,
    configured: ColumnarLimits,
    cache: RowGroupCachePool,
    proof: Option<ExpectedSegmentIntegrity>,
) -> Result<SegmentReader> {
    let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
    if let Some(proof) = proof {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source, region, configured, cache, codecs, proof,
        )
    } else {
        SegmentReader::open_source_region_with_cache_and_codecs(
            source, region, configured, cache, codecs,
        )
    }
}

#[test]
fn v2_manifest_bound_open_reuses_single_format_probe_and_full_read_set() {
    for count in [0, 1, 7] {
        for prefix in [0, 17] {
            let configured = limits(PayloadCompression::Raw);
            let values = rows(count, 32);
            let bytes = crate::codec::encode_v2_fixture(values.clone(), &configured).unwrap();
            let proof = expected(&bytes, count);
            let mut backing = vec![0x5a; prefix];
            backing.extend_from_slice(&bytes);
            backing.extend_from_slice(&[0xa5; 19]);
            let region = prefix as u64..(prefix + bytes.len()) as u64;
            let ordinary_source = Arc::new(CountingSource::new(backing.clone()));
            let bound_source = Arc::new(CountingSource::new(backing));
            let ordinary = open_selected(
                ordinary_source.clone(),
                region.clone(),
                configured.clone(),
                RowGroupCachePool::from_limits(&configured).unwrap(),
                None,
            )
            .unwrap();
            let bound = open_selected(
                bound_source.clone(),
                region,
                configured.clone(),
                RowGroupCachePool::from_limits(&configured).unwrap(),
                Some(proof),
            )
            .unwrap();
            assert_eq!(
                bound_source
                    .reads()
                    .iter()
                    .filter(|read| **read == (prefix as u64, 8))
                    .count(),
                1,
                "one format probe for count={count}, prefix={prefix}"
            );
            assert_eq!(bound_source.reads(), ordinary_source.reads());
            assert_eq!(
                bound.integrity_state(),
                SegmentIntegrityState::FullyVerified
            );
            assert_eq!(ordinary.all_rows().unwrap(), values);
            assert_eq!(bound.all_rows().unwrap(), values);
            bound.verify().unwrap();
        }
    }
}

#[test]
fn v2_manifest_bound_keeps_every_proof_field_and_full_corruption_check() {
    let configured = limits(PayloadCompression::Raw);
    let values = rows(7, 32);
    let bytes = crate::codec::encode_v2_fixture(values, &configured).unwrap();
    let baseline_source = Arc::new(CountingSource::new(bytes.clone()));
    let baseline = open_selected(
        baseline_source.clone(),
        0..bytes.len() as u64,
        configured.clone(),
        RowGroupCachePool::from_limits(&configured).unwrap(),
        None,
    )
    .unwrap();
    let complete_reads = baseline_source.reads();
    for field in 0..3 {
        let mut proof = expected(&bytes, 7);
        match field {
            0 => proof.digest = Digest::blake3(b"different artifact"),
            1 => proof.crc32 ^= 1,
            _ => proof.row_count += 1,
        }
        let source = Arc::new(CountingSource::new(bytes.clone()));
        let error = open_selected(
            source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            RowGroupCachePool::from_limits(&configured).unwrap(),
            Some(proof),
        )
        .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CORRUPT");
        assert_eq!(source.reads(), complete_reads);
    }
    for offset in [
        56,
        baseline.groups[0].offset + baseline.groups[0].length - 5,
    ] {
        let source = Arc::new(CountingSource::new(bytes.clone()));
        source.flip(offset);
        let error = open_selected(
            source,
            0..bytes.len() as u64,
            configured.clone(),
            RowGroupCachePool::from_limits(&configured).unwrap(),
            Some(expected(&bytes, 7)),
        )
        .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CORRUPT");
    }
}

#[test]
fn v2_manifest_bound_source_buffer_refusal_precedes_io_and_refunds_parent() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = crate::codec::encode_v2_fixture(rows(1, 32), &configured).unwrap();
    for (available, reads) in [(7, 0), (8, 1), (64, 2)] {
        let parent = SharedMemoryBudget::new(available);
        let cache =
            RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
        let source = Arc::new(CountingSource::new(bytes.clone()));
        let error = open_selected(
            source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            cache.clone(),
            Some(expected(&bytes, 1)),
        )
        .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert!(error.retryable);
        assert_eq!(source.reads().len(), reads);
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn v2_manifest_bound_verify_reads_modified_header_and_body_again() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = crate::codec::encode_v2_fixture(rows(1, 32), &configured).unwrap();
    let layout = SegmentReader::open(bytes.clone(), configured.clone()).unwrap();
    for offset in [56, layout.groups[0].offset + layout.groups[0].length - 5] {
        let source = Arc::new(CountingSource::new(bytes.clone()));
        let reader = open_selected(
            source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            RowGroupCachePool::from_limits(&configured).unwrap(),
            Some(expected(&bytes, 1)),
        )
        .unwrap();
        let reads_before = source.reads().len();
        source.flip(offset);
        assert_eq!(reader.verify().unwrap_err().code, "COLUMNAR_CORRUPT");
        assert!(source.reads().len() > reads_before);
        assert_eq!(reader.integrity_usage().full_verifications, 1);
        assert_eq!(reader.integrity_usage().full_verification_failures, 1);
    }
}

#[derive(Debug)]
struct HeaderFailure {
    inner: CountingSource,
    header_attempts: AtomicU64,
}

impl ByteSource for HeaderFailure {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        if offset == 0 && buffer.len() == 64 {
            self.header_attempts.fetch_add(1, Ordering::Relaxed);
            return Err(Error::other("original full header read failed"));
        }
        self.inner.read_exact_at(offset, buffer)
    }
}

#[test]
fn v2_manifest_bound_preserves_full_header_provider_error() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = crate::codec::encode_v2_fixture(rows(1, 32), &configured).unwrap();
    let mut errors = Vec::new();
    for proof in [None, Some(expected(&bytes, 1))] {
        let source = Arc::new(HeaderFailure {
            inner: CountingSource::new(bytes.clone()),
            header_attempts: AtomicU64::new(0),
        });
        let error = open_selected(
            source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            RowGroupCachePool::from_limits(&configured).unwrap(),
            proof,
        )
        .unwrap_err();
        assert_eq!(source.header_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(source.inner.reads(), vec![(0, 8)]);
        errors.push((error.code, error.message, error.retryable));
    }
    assert_eq!(errors[0], errors[1]);
}

#[test]
fn v2_manifest_bound_clones_keep_original_directory_owner_until_last_drop() {
    let configured = limits(PayloadCompression::Raw);
    let bytes = crate::codec::encode_v2_fixture(rows(7, 32), &configured).unwrap();
    let parent = SharedMemoryBudget::new(8 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let source = Arc::new(CountingSource::new(bytes.clone()));
    let reader = open_selected(
        source.clone(),
        0..bytes.len() as u64,
        configured,
        cache.clone(),
        Some(expected(&bytes, 7)),
    )
    .unwrap();
    let charged = parent.usage().used;
    assert!(charged > 0);
    assert_eq!(Arc::strong_count(&source), 2);
    let clone = reader.clone();
    assert_eq!(parent.usage().used, charged);
    assert_eq!(Arc::strong_count(&source), 3);
    drop(reader);
    assert_eq!(parent.usage().used, charged);
    assert_eq!(Arc::strong_count(&source), 2);
    drop(clone);
    assert_eq!(Arc::strong_count(&source), 1);
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    assert_eq!(parent.usage().used, 0);
}
