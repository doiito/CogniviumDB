//! Explicit source alignment preserves the original proof and owner contracts.
use super::*;
use cognivium_common::Result;
use cognivium_types::{CommitSeq, ResourceId};
use std::ops::Range;

mod source;
use source::Source;

const ALIGN: u64 = 64 * 1024;

fn proof(stats: &MetadataTailEncodeStats) -> ExpectedMetadataTailIntegrity {
    ExpectedMetadataTailIntegrity {
        segment: ExpectedSegmentIntegrity {
            digest: stats.segment.digest.clone(),
            crc32: stats.segment.crc32,
            row_count: stats.segment.rows,
        },
        metadata: stats.metadata.clone(),
    }
}

fn open(
    source: Arc<Source>,
    prefix: usize,
    configured: &ColumnarLimits,
    cache: RowGroupCachePool,
    typed: bool,
    expected: Option<ExpectedMetadataTailIntegrity>,
    options: MetadataTailReadOptions,
) -> Result<SegmentReader> {
    let length = source.len();
    SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_with_options(
        source,
        prefix as u64..length,
        configured.clone(),
        cache,
        codecs(typed),
        expected,
        options,
    )
}

fn assert_scan(reads: &[(u64, usize)], range: Range<u64>, aligned: bool) {
    assert!(!reads.is_empty());
    let mut at = range.start;
    for (offset, length) in reads {
        assert_eq!(*offset, at);
        assert!(*length > 0);
        at += *length as u64;
        assert!(at <= range.end);
        if aligned {
            assert!(*length <= ALIGN as usize);
            if at != range.end {
                assert_eq!(at % ALIGN, 0);
            }
        } else {
            assert_eq!(*length as u64, (range.end - offset).min(4096));
        }
    }
    assert_eq!(at, range.end);
}

#[test]
fn aligned_tail_preserves_default_full_bound_mvcc_typed_and_range_queries() {
    for count in [0, 7, 33] {
        for typed in [false, true] {
            for membership in [false, true] {
                for compression in [
                    PayloadCompression::Raw,
                    PayloadCompression::AdaptiveZstdLevel1,
                ] {
                    let mut configured = limits();
                    configured.payload_compression = compression;
                    if membership {
                        configured.point_filter = PointFilterPolicy::blocked_bloom12();
                    }
                    let mut values = Vec::new();
                    for (i, mut row) in rows(count, 8192).into_iter().enumerate() {
                        row.commit_seq = CommitSeq(1);
                        values.push(row.clone());
                        row.commit_seq = CommitSeq(3);
                        if i % 3 == 0 {
                            row.operation = RowOperation::Delete;
                            row.payload.clear();
                        }
                        values.push(row);
                    }
                    let (bytes, stats, old) = encode(values.clone(), configured.clone(), typed, 17);
                    let original = SegmentReader::open_with_codec_registry(
                        old,
                        configured.clone(),
                        codecs(typed),
                    )
                    .unwrap();
                    let mut compact_reads = None;
                    for mode in 0..4 {
                        let source = Source::new(bytes.clone(), 17, false);
                        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
                        let reader = if mode == 0 {
                            SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_bound(
                                source.clone(), 17..source.len(), configured.clone(), cache, codecs(typed), proof(&stats),
                            ).unwrap()
                        } else {
                            open(
                                source.clone(),
                                17,
                                &configured,
                                cache,
                                typed,
                                (mode != 3).then(|| proof(&stats)),
                                if mode == 1 {
                                    MetadataTailReadOptions::default()
                                } else {
                                    MetadataTailReadOptions::source_aligned_64k()
                                },
                            )
                            .unwrap()
                        };
                        if mode == 0 {
                            compact_reads = Some(source.metadata_reads());
                        }
                        if mode == 1 {
                            assert_eq!(source.metadata_reads(), *compact_reads.as_ref().unwrap());
                        }
                        assert_eq!(
                            reader.integrity_state(),
                            if mode == 3 {
                                SegmentIntegrityState::FullyVerified
                            } else {
                                SegmentIntegrityState::DeferredPayload
                            }
                        );
                        assert_eq!(reader.file_digest(), &stats.segment.digest);
                        assert_eq!(reader.file_crc32(), stats.segment.crc32);
                        assert_eq!(reader.all_rows().unwrap(), values);
                        let mut ids: Vec<_> =
                            values.iter().map(|r| r.resource_id.clone()).collect();
                        ids.push(ResourceId::parse("tail-999999").unwrap());
                        ids.sort();
                        ids.dedup();
                        let refs: Vec<_> = ids.iter().collect();
                        for seq in [0, 1, 2, 3, 9] {
                            let seq = CommitSeq(seq);
                            assert_eq!(
                                reader.visible_rows(seq).unwrap(),
                                original.visible_rows(seq).unwrap()
                            );
                            let batch: Vec<_> = reader
                                .visible_lazy_batch(&refs, seq, None)
                                .unwrap()
                                .into_iter()
                                .map(|r| r.map(|r| r.materialize().unwrap()))
                                .collect();
                            let expected: Vec<_> = ids
                                .iter()
                                .map(|id| original.visible(id, seq).unwrap())
                                .collect();
                            assert_eq!(batch, expected);
                            for (id, value) in ids.iter().zip(expected) {
                                assert_eq!(reader.visible(id, seq).unwrap(), value);
                            }
                        }
                        for lower in ["tail-000000", "tail-000003", "tail-999999"] {
                            let lower = ResourceId::parse(lower).unwrap();
                            let mut cursor = reader.cursor_from(&lower);
                            let mut actual = Vec::new();
                            while let Some(row) = cursor.next_row().unwrap() {
                                actual.push(row);
                            }
                            assert_eq!(
                                actual,
                                values
                                    .iter()
                                    .filter(|r| r.resource_id >= lower)
                                    .cloned()
                                    .collect::<Vec<_>>()
                            );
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
                    }
                }
            }
        }
    }
}

#[test]
fn aligned_tail_covers_metadata_once_at_each_source_boundary_without_data_reads() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 0);
    let relative = u64_at(&bytes, 48) as u64;
    assert!(stats.metadata.metadata_bytes > ALIGN);
    for phase in [0, 1, ALIGN - 1] {
        let prefix = ((ALIGN + phase - relative % ALIGN) % ALIGN) as usize;
        let padded = [vec![0xa5; prefix], bytes.clone()].concat();
        for aligned in [false, true] {
            let source = Source::new(padded.clone(), prefix, false);
            assert_eq!(source.metadata.start % ALIGN, phase);
            let cache = RowGroupCachePool::from_limits(&configured).unwrap();
            let reader = open(
                source.clone(),
                prefix,
                &configured,
                cache,
                false,
                Some(proof(&stats)),
                if aligned {
                    MetadataTailReadOptions::source_aligned_64k()
                } else {
                    MetadataTailReadOptions::default()
                },
            )
            .unwrap();
            let reads = source.metadata_reads();
            assert_scan(&reads, source.metadata.clone(), aligned);
            assert_eq!(source.reads.lock().unwrap().len(), reads.len() + 2);
            assert_eq!(reader.file_digest(), &stats.segment.digest);
            assert_eq!(reader.all_rows().unwrap(), rows(384, 8192));
        }
    }
}

#[test]
fn aligned_tail_full_validation_uses_the_same_plan_for_both_metadata_scans() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 17);
    for aligned in [false, true] {
        let source = Source::new(bytes.clone(), 17, false);
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        let reader = open(
            source.clone(),
            17,
            &configured,
            cache,
            false,
            None,
            if aligned {
                MetadataTailReadOptions::source_aligned_64k()
            } else {
                MetadataTailReadOptions::default()
            },
        )
        .unwrap();
        let reads = source.metadata_reads();
        let second = reads
            .iter()
            .skip(1)
            .position(|(at, _)| *at == source.metadata.start)
            .unwrap()
            + 1;
        assert_eq!(&reads[..second], &reads[second..]);
        assert_scan(&reads[..second], source.metadata.clone(), aligned);
        assert_eq!(
            reader.integrity_state(),
            SegmentIntegrityState::FullyVerified
        );
        assert_eq!(reader.file_digest(), &stats.segment.digest);
        assert_eq!(reader.file_crc32(), stats.segment.crc32);
    }
}

#[test]
fn aligned_tail_admission_has_no_compact_fallback_and_exact_parent_is_enforced() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 0);
    let parent = SharedMemoryBudget::new(32768);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let source = Source::new(bytes.clone(), 0, false);
    let error = open(
        source.clone(),
        0,
        &configured,
        cache.clone(),
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert_eq!(source.reads.lock().unwrap().len(), 2);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(cache.usage().unwrap().source_buffer_memory_rejections, 1);
    let measured = SharedMemoryBudget::new(16 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, measured.clone()).unwrap();
    let reader = open(
        Source::new(bytes.clone(), 0, false),
        0,
        &configured,
        cache.clone(),
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap();
    let peak = measured.usage().peak;
    drop(reader);
    drop(cache);
    assert_eq!(measured.usage().used, 0);
    let parent = SharedMemoryBudget::new(peak);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let competitor = parent.reserve(1).unwrap();
    assert_eq!(
        open(
            Source::new(bytes.clone(), 0, false),
            0,
            &configured,
            cache.clone(),
            false,
            Some(proof(&stats)),
            MetadataTailReadOptions::source_aligned_64k()
        )
        .unwrap_err()
        .code,
        "COLUMNAR_READ_MEMORY"
    );
    assert_eq!(parent.usage().used, 1);
    drop(competitor);
    let reader = open(
        Source::new(bytes, 0, false),
        0,
        &configured,
        cache.clone(),
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap();
    let retained = parent.usage().used;
    let clone = reader.clone();
    drop(reader);
    assert_eq!(parent.usage().used, retained);
    assert!(retained > 0);
    drop(clone);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn aligned_tail_source_failure_in_either_scan_keeps_category_and_refunds_parent() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 0);
    let probe = Source::new(bytes.clone(), 0, false);
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let reader = open(
        probe.clone(),
        0,
        &configured,
        cache,
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap();
    let windows = probe.metadata_reads().len();
    drop(reader);
    assert!(windows > 1);
    for full in [false, true] {
        for fail in [1, 2, if full { windows + 1 } else { windows }] {
            let source = Source::new(bytes.clone(), 0, false);
            source.fail_metadata_call.store(fail, Ordering::Relaxed);
            let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let cache =
                RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
            let expected = (!full).then(|| proof(&stats));
            let error = open(
                source.clone(),
                0,
                &configured,
                cache.clone(),
                false,
                expected.clone(),
                MetadataTailReadOptions::source_aligned_64k(),
            )
            .unwrap_err();
            assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
            assert_eq!(source.metadata_calls.load(Ordering::Relaxed), fail);
            assert_eq!(parent.usage().used, 0);
            source.fail_metadata_call.store(0, Ordering::Relaxed);
            let reader = open(
                source,
                0,
                &configured,
                cache.clone(),
                false,
                expected,
                MetadataTailReadOptions::source_aligned_64k(),
            )
            .unwrap();
            assert_eq!(reader.all_rows().unwrap(), rows(384, 8192));
            drop(reader);
            drop(cache);
            assert_eq!(parent.usage().used, 0);
        }
    }
}

#[test]
fn aligned_tail_resident_borrow_has_no_fictitious_window_charge_or_extra_owner() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 17);
    let mut measurements = Vec::new();
    for resident in [false, true] {
        for aligned in [false, true] {
            let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
            let cache =
                RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
            let source = Source::new(bytes.clone(), 17, resident);
            let weak = Arc::downgrade(&source);
            let reader = open(
                source.clone(),
                17,
                &configured,
                cache.clone(),
                false,
                Some(proof(&stats)),
                if aligned {
                    MetadataTailReadOptions::source_aligned_64k()
                } else {
                    MetadataTailReadOptions::default()
                },
            )
            .unwrap();
            if resident {
                assert!(source.metadata_reads().is_empty());
            }
            let usage = cache.usage().unwrap();
            assert_eq!(usage.source_buffer_memory.used, 0);
            measurements.push((parent.usage().used, usage.source_buffer_memory.peak));
            let clone = reader.clone();
            drop(reader);
            drop(source);
            assert!(weak.upgrade().is_some());
            assert_eq!(parent.usage().used, measurements.last().unwrap().0);
            drop(clone);
            drop(cache);
            assert!(weak.upgrade().is_none());
            assert_eq!(parent.usage().used, 0);
        }
    }
    assert!(measurements.iter().all(|m| m.0 == measurements[0].0));
    assert_eq!(measurements[2], measurements[3]);
    assert_eq!(measurements[0].1 - measurements[2].1, 4096);
    assert_eq!(measurements[1].1 - measurements[3].1, ALIGN as usize);
}

#[test]
fn aligned_tail_refuses_wrong_root_changed_data_and_rehashed_copy_corruption() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(7, 8192), configured.clone(), false, 0);
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let mut wrong = proof(&stats);
    wrong.metadata.root = Digest::blake3(b"wrong root");
    assert_eq!(
        open(
            Source::new(bytes.clone(), 0, false),
            0,
            &configured,
            cache,
            false,
            Some(wrong),
            MetadataTailReadOptions::source_aligned_64k()
        )
        .unwrap_err()
        .code,
        "COLUMNAR_CORRUPT"
    );
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let pristine = open(
        Source::new(bytes.clone(), 0, false),
        0,
        &configured,
        cache,
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap();
    let crate::model::GroupStorage::V3(layout) = &pristine.groups.first().unwrap().storage else {
        panic!("V3 group codec");
    };
    let payload = layout.payload_pages.first().unwrap().physical_range.start;
    drop(pristine);
    let mut changed = bytes.clone();
    changed[payload] ^= 1;
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let reader = open(
        Source::new(changed, 0, false),
        0,
        &configured,
        cache,
        false,
        Some(proof(&stats)),
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap();
    assert!(reader.all_rows().is_err());
    assert!(reader.verify().is_err());
    let mut changed = bytes;
    let at = u64_at(&changed, 48);
    let footer = changed.len() - 128;
    changed[at + 32 + 64] ^= 1;
    let mut root = blake3::Hasher::new();
    root.update(b"CogniviumDB columnar metadata tail v4\0");
    root.update(&changed[..64]);
    root.update(&changed[at..footer]);
    let content = *blake3::hash(&changed[..footer]).as_bytes();
    changed[footer + 32..footer + 64].copy_from_slice(&content);
    changed[footer + 64..footer + 96].copy_from_slice(root.finalize().as_bytes());
    let crc = cognivium_common::checksum::hash(
        &[&changed[footer..footer + 120], &changed[footer + 124..]].concat(),
    );
    changed[footer + 120..footer + 124].copy_from_slice(&crc.to_le_bytes());
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let error = open(
        Source::new(changed, 0, false),
        0,
        &configured,
        cache,
        false,
        None,
        MetadataTailReadOptions::source_aligned_64k(),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_CORRUPT");
    assert!(error.message.contains("copy differs"));
}

#[test]
fn aligned_tail_read_planning_handles_empty_reverse_and_u64_end_without_overflow() {
    for options in [
        MetadataTailReadOptions::default(),
        MetadataTailReadOptions::source_aligned_64k(),
    ] {
        for (start, end) in [(0, 0), (1, 0), (u64::MAX, u64::MAX)] {
            assert_eq!(
                options.read_bytes(start, end).unwrap_err().code,
                "COLUMNAR_CORRUPT"
            );
        }
        assert_eq!(options.read_bytes(u64::MAX - 1, u64::MAX).unwrap(), 1);
    }
    let options = MetadataTailReadOptions::source_aligned_64k();
    assert_eq!(options.read_bytes(ALIGN - 1, ALIGN + 1).unwrap(), 1);
    assert_eq!(
        options.read_bytes(ALIGN, 2 * ALIGN + 1).unwrap(),
        ALIGN as usize
    );
    assert_eq!(options.read_bytes(u64::MAX - ALIGN, u64::MAX).unwrap(), 1);
    assert_eq!(
        options.read_bytes(u64::MAX - ALIGN + 1, u64::MAX).unwrap(),
        ALIGN as usize - 1
    );
}
