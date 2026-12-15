use super::*;
use crate::*;
use cognivium_common::{SharedMemoryBudget, StableError};
use std::sync::Arc;
use std::sync::atomic::Ordering;

mod support;
use support::*;

#[test]
fn scope_memory_uses_original_source_domain_and_parent_lineage() {
    let parent = SharedMemoryBudget::new(128);
    let pool = ReadMemoryPool::new(&parent);
    let handle = SourceReadMemory { pool: &pool };
    let held = handle.reserve_owned(96).unwrap();
    assert_eq!(held.bytes(), 96);
    assert_eq!(pool.usage().source.used, 96);
    assert_eq!(parent.usage().used, 96);
    let error = handle.reserve_owned(64).unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert!(error.retryable);
    assert_eq!(pool.usage().source_rejections, 1);
    assert!(pool.reserve_directory(64).is_err());
    assert_eq!(parent.usage().used, 96);
    drop(held);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn scope_unsupported_resident_source_has_no_new_allocation() {
    let parent = SharedMemoryBudget::new(1);
    let memory = ReadMemoryPool::new(&parent);
    let source = MemoryByteSource::from_vec(vec![1, 2, 3, 4]);
    with_read_scope(&source, &memory, |view| {
        let bytes = crate::source::read_source_bytes_governed(view, 1, 2, &memory)?;
        assert_eq!(&*bytes, &[2, 3]);
        Ok(())
    })
    .unwrap();
    assert_eq!(parent.usage().peak, 0);
    assert_eq!(memory.usage().source.used, 0);
}

#[test]
fn scope_wrong_length_and_factory_error_refuse_without_fallback_or_leaks() {
    let parent = SharedMemoryBudget::new(4096);
    let memory = ReadMemoryPool::new(&parent);
    for mode in [2, 3] {
        let source = Source::new(vec![0; 16], mode);
        let error = with_read_scope::<()>(source.as_ref(), &memory, |_| {
            panic!("must not parse or fall back")
        })
        .unwrap_err();
        assert_eq!(
            error.code,
            if mode == 2 {
                "COLUMNAR_CORRUPT"
            } else {
                "IO_ADMISSION_TIMEOUT"
            }
        );
        assert_eq!(source.original_reads.load(Ordering::Relaxed), 0);
        assert_eq!(source.view_reads.load(Ordering::Relaxed), 0);
        assert_eq!(
            source.created.load(Ordering::Relaxed),
            usize::from(mode == 2)
        );
        assert_eq!(
            source.dropped.load(Ordering::Relaxed),
            usize::from(mode == 2)
        );
        assert_eq!(parent.usage().used, 0);
    }
}

#[test]
fn scope_callback_error_and_unwind_release_admission_once() {
    let parent = SharedMemoryBudget::new(4096);
    let memory = ReadMemoryPool::new(&parent);
    let source = Source::new(vec![7; 16], 1);
    let expected = StableError::new("IO_OPERATION_LIMIT", "original operation refusal");
    let error = with_read_scope::<()>(source.as_ref(), &memory, |view| {
        view.read_exact_at(0, &mut [0; 7]).unwrap();
        Err(expected.clone())
    })
    .unwrap_err();
    assert_eq!(error, expected);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 1);
    assert_eq!(parent.usage().used, 0);
    let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = with_read_scope::<()>(source.as_ref(), &memory, |_| panic!("cancel parser scope"));
    }));
    assert!(caught.is_err());
    assert_eq!(source.created.load(Ordering::Relaxed), 2);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 2);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(source.original_reads.load(Ordering::Relaxed), 0);
}

#[test]
fn scope_full_bound_and_fresh_verify_drop_view_and_retain_original_query_source() {
    for v3 in [false, true] {
        for bound in [false, true] {
            let (bytes, limits, proof) = encoded(v3);
            let source = Source::new(bytes, 1);
            let length = source.len();
            let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let cache =
                RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
            let codecs = Arc::new(ColumnCodecRegistry::with_builtins());
            let reader = if bound {
                SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                    source.clone(),
                    0..length,
                    limits,
                    cache.clone(),
                    codecs,
                    proof,
                )
                .unwrap()
            } else {
                SegmentReader::open_source_region_with_cache_and_codecs(
                    source.clone(),
                    0..length,
                    limits,
                    cache.clone(),
                    codecs,
                )
                .unwrap()
            };
            assert_eq!(
                reader.integrity_state(),
                if v3 && bound {
                    SegmentIntegrityState::DeferredPayload
                } else {
                    SegmentIntegrityState::FullyVerified
                }
            );
            assert_eq!(source.created.load(Ordering::Relaxed), 1);
            assert_eq!(source.dropped.load(Ordering::Relaxed), 1);
            assert!(source.view_reads.load(Ordering::Relaxed) > 0);
            assert_eq!(source.original_reads.load(Ordering::Relaxed), 0);
            assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
            let view_reads = source.view_reads.load(Ordering::Relaxed);
            assert_eq!(reader.all_rows().unwrap(), values());
            assert!(source.original_reads.load(Ordering::Relaxed) > 0);
            assert_eq!(source.view_reads.load(Ordering::Relaxed), view_reads);
            let retained = parent.usage().used;
            let originals = source.original_reads.load(Ordering::Relaxed);
            reader.verify().unwrap();
            assert_eq!(source.created.load(Ordering::Relaxed), 2);
            assert_eq!(source.dropped.load(Ordering::Relaxed), 2);
            assert_eq!(source.original_reads.load(Ordering::Relaxed), originals);
            assert_eq!(parent.usage().used, retained);
            assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
            drop(reader);
            drop(cache);
            assert_eq!(parent.usage().used, 0);
        }
    }
}

#[test]
fn scope_fresh_verify_refuses_changed_data_and_keeps_original_failure_counters() {
    let (bytes, limits, proof) = encoded(true);
    let source = Source::new(bytes, 1);
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
    let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source.clone(),
        0..source.len(),
        limits,
        cache.clone(),
        Arc::new(ColumnCodecRegistry::with_builtins()),
        proof,
    )
    .unwrap();
    let retained = parent.usage().used;
    source.bytes.lock().unwrap()[64] ^= 1;
    assert!(reader.verify().is_err());
    assert_eq!(reader.integrity_usage().full_verifications, 1);
    assert_eq!(reader.integrity_usage().full_verification_failures, 1);
    assert_eq!(source.created.load(Ordering::Relaxed), 2);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 2);
    assert_eq!(parent.usage().used, retained);
    source.bytes.lock().unwrap()[64] ^= 1;
    reader.verify().unwrap();
    assert_eq!(reader.integrity_usage().full_verifications, 2);
    assert_eq!(reader.integrity_usage().full_verification_failures, 1);
    assert_eq!(source.created.load(Ordering::Relaxed), 3);
    assert_eq!(source.dropped.load(Ordering::Relaxed), 3);
    drop(reader);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[cfg(feature = "metadata-tail")]
#[test]
fn scope_native_tail_explicit_open_releases_view_before_queries() {
    let limits = ColumnarLimits {
        row_group_rows: 2,
        max_cached_row_group_bytes: 1,
        ..ColumnarLimits::default()
    };
    let mut writer = MetadataTailEncoder::with_sink(
        std::io::Cursor::new(Vec::new()),
        Box::<Spool>::default(),
        limits.clone(),
    )
    .unwrap();
    for row in values() {
        writer.push(row).unwrap();
    }
    let (bytes, stats) = writer.finish_into().unwrap();
    let bytes = bytes.into_inner();
    for bound in [false, true] {
        let source = Source::new(bytes.clone(), 1);
        let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
        let proof = ExpectedMetadataTailIntegrity {
            segment: ExpectedSegmentIntegrity {
                digest: stats.segment.digest.clone(),
                crc32: stats.segment.crc32,
                row_count: stats.segment.rows,
            },
            metadata: stats.metadata.clone(),
        };
        let reader =
            SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_with_options(
                source.clone(),
                0..source.len(),
                limits.clone(),
                cache.clone(),
                Arc::new(ColumnCodecRegistry::with_builtins()),
                bound.then_some(proof),
                MetadataTailReadOptions::source_aligned_64k(),
            )
            .unwrap();
        assert_eq!(source.created.load(Ordering::Relaxed), 1);
        assert_eq!(source.dropped.load(Ordering::Relaxed), 1);
        assert_eq!(source.original_reads.load(Ordering::Relaxed), 0);
        assert_eq!(reader.all_rows().unwrap(), values());
        assert!(source.original_reads.load(Ordering::Relaxed) > 0);
        reader.verify().unwrap();
        assert_eq!(source.created.load(Ordering::Relaxed), 2);
        assert_eq!(source.dropped.load(Ordering::Relaxed), 2);
        drop(reader);
        drop(cache);
        assert_eq!(parent.usage().used, 0);
    }
}
