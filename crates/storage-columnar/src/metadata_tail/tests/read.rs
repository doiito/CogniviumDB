use super::*;
use cognivium_common::{Result, StableError};
use cognivium_types::{CommitSeq, ResourceId};
use std::io;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
struct Source {
    bytes: Mutex<Vec<u8>>,
    reads: Mutex<Vec<(u64, usize)>>,
    fail_call: AtomicUsize,
}

impl Source {
    fn new(bytes: Vec<u8>) -> Arc<Self> {
        Arc::new(Self {
            bytes: Mutex::new(bytes),
            reads: Mutex::new(Vec::new()),
            fail_call: AtomicUsize::new(0),
        })
    }
}

impl ByteSource for Source {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let call = {
            let mut reads = self.reads.lock().unwrap();
            reads.push((offset, output.len()));
            reads.len()
        };
        if self.fail_call.load(Ordering::Relaxed) == call {
            return Err(io::Error::other(StableError::new(
                "IO_ADMISSION_TIMEOUT",
                "injected source failure",
            )));
        }
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).map_err(|_| io::ErrorKind::InvalidInput)?;
        let end = start
            .checked_add(output.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(bytes.get(start..end).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }
}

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

fn bound(
    source: Arc<Source>,
    prefix: usize,
    configured: ColumnarLimits,
    typed: bool,
    expected: ExpectedMetadataTailIntegrity,
    cache: RowGroupCachePool,
) -> Result<SegmentReader> {
    let length = source.len();
    SegmentReader::open_source_region_with_cache_and_codecs_metadata_tail_bound(
        source,
        prefix as u64..length,
        configured,
        cache,
        codecs(typed),
        expected,
    )
}

fn fix_footer_crc(bytes: &mut [u8]) {
    let begin = bytes.len() - 128;
    let footer = &mut bytes[begin..];
    let mut crc = cognivium_common::checksum::Hasher::new();
    crc.update(&footer[..120]);
    crc.update(&footer[124..]);
    footer[120..124].copy_from_slice(&crc.finalize().to_le_bytes());
}

#[test]
fn native_tail_reader_preserves_full_and_bound_queries_typed_columns_and_mvcc() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for count in [0, 1, 7, 33] {
            for membership in [false, true] {
                for typed in [false, true] {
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
                    let full = SegmentReader::open_with_codec_registry(
                        bytes[17..].to_vec(),
                        configured.clone(),
                        codecs(typed),
                    )
                    .unwrap();
                    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
                    let deferred = bound(
                        Source::new(bytes),
                        17,
                        configured.clone(),
                        typed,
                        proof(&stats),
                        cache,
                    )
                    .unwrap();
                    for reader in [&full, &deferred] {
                        assert_eq!(reader.format_major(), 4);
                        assert_eq!(reader.all_rows().unwrap(), values);
                        assert_eq!(reader.file_digest(), &stats.segment.digest);
                        assert_eq!(reader.file_crc32(), stats.segment.crc32);
                        for snapshot in [0, 1, 2, 3, 9] {
                            let snapshot = CommitSeq(snapshot);
                            assert_eq!(
                                reader.visible_rows(snapshot).unwrap(),
                                original.visible_rows(snapshot).unwrap()
                            );
                            let mut ids: Vec<_> =
                                values.iter().map(|r| r.resource_id.clone()).collect();
                            ids.push(ResourceId::parse("tail-999999").unwrap());
                            ids.sort();
                            ids.dedup();
                            let refs: Vec<_> = ids.iter().collect();
                            let actual: Vec<_> = reader
                                .visible_lazy_batch(&refs, snapshot, None)
                                .unwrap()
                                .into_iter()
                                .map(|row| row.map(|row| row.materialize().unwrap()))
                                .collect();
                            let expected: Vec<_> = ids
                                .iter()
                                .map(|id| original.visible(id, snapshot).unwrap())
                                .collect();
                            assert_eq!(actual, expected);
                        }
                        for lower in ["tail-000000", "tail-000003", "tail-999999"] {
                            let lower = ResourceId::parse(lower).unwrap();
                            let mut cursor = reader.cursor_from(&lower);
                            let mut actual = Vec::new();
                            while let Some(row) = cursor.next_row().unwrap() {
                                actual.push(row);
                            }
                            let expected: Vec<_> = values
                                .iter()
                                .filter(|row| row.resource_id >= lower)
                                .cloned()
                                .collect();
                            assert_eq!(actual, expected);
                        }
                        if typed {
                            let registry = codecs(true);
                            let selection = TypedColumnSelection::from_schema(
                                registry.typed_projections().schema(17, 1).unwrap(),
                                1,
                            )
                            .unwrap();
                            let actual = reader.read_typed_physical_column(&selection).unwrap();
                            let expected = original.read_typed_physical_column(&selection).unwrap();
                            assert_eq!(actual.groups, expected.groups);
                            assert_eq!(
                                actual.receipt.groups_considered,
                                expected.receipt.groups_considered
                            );
                            assert_eq!(
                                actual.receipt.groups_projected,
                                expected.receipt.groups_projected
                            );
                            assert_eq!(
                                actual.receipt.groups_requiring_fallback,
                                expected.receipt.groups_requiring_fallback
                            );
                            assert_eq!(
                                actual.receipt.decoded_values,
                                expected.receipt.decoded_values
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
fn native_tail_reader_scans_only_contiguous_metadata_before_routing_and_releases_window() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(384, 8192), configured.clone(), false, 17);
    let metadata_at = 17 + u64_at(&bytes[17..], 48);
    let footer_at = bytes.len() - 128;
    assert!(footer_at - metadata_at > 4096);
    let source = Source::new(bytes);
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let reader = bound(
        source.clone(),
        17,
        configured,
        false,
        proof(&stats),
        cache.clone(),
    )
    .unwrap();
    let reads = source.reads.lock().unwrap().clone();
    assert_eq!(reads.len(), 2 + (footer_at - metadata_at).div_ceil(4096));
    for (offset, length) in reads {
        assert!(
            (offset == 17 && length == 64)
                || (offset as usize == footer_at && length == 128)
                || (offset as usize >= metadata_at
                    && offset as usize + length <= footer_at
                    && length <= 4096)
        );
    }
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    assert!(reader.integrity_usage().deferred_open_payload_bytes > 0);
    assert_eq!(
        reader.integrity_state(),
        SegmentIntegrityState::DeferredPayload
    );
    assert_eq!(reader.all_rows().unwrap(), rows(384, 8192));
    drop(reader);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn native_tail_reader_refuses_wrong_trusted_proofs_without_retaining_owners() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(7, 8192), configured.clone(), false, 0);
    for change in 0..5 {
        let mut expected = proof(&stats);
        match change {
            0 => expected.metadata.root = Digest::blake3(b"wrong root"),
            1 => expected.metadata.metadata_bytes += 1,
            2 => expected.segment.row_count += 1,
            3 => expected.segment.digest.algorithm = "sha256".into(),
            _ => expected.metadata.root.value = "A".repeat(64),
        }
        let parent = SharedMemoryBudget::new(1024 * 1024);
        let cache =
            RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
        assert!(
            bound(
                Source::new(bytes.clone()),
                0,
                configured.clone(),
                false,
                expected,
                cache.clone()
            )
            .is_err()
        );
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert_eq!(parent.usage().used, 0);
    }
    // The existing three-field API cannot silently claim deferred V4 integrity.
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let full = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        Source::new(bytes.clone()),
        0..bytes.len() as u64,
        configured.clone(),
        cache,
        codecs(false),
        proof(&stats).segment,
    )
    .unwrap();
    assert_eq!(full.integrity_state(), SegmentIntegrityState::FullyVerified);
    for change in 0..3 {
        let mut expected = proof(&stats).segment;
        match change {
            0 => expected.digest = Digest::blake3(b"wrong artifact"),
            1 => expected.crc32 ^= 1,
            _ => expected.row_count += 1,
        }
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        assert!(
            SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                Source::new(bytes.clone()),
                0..bytes.len() as u64,
                configured.clone(),
                cache,
                codecs(false),
                expected,
            )
            .is_err()
        );
    }
}

#[test]
fn native_tail_reader_footer_content_digest_cannot_choose_another_artifact_cache() {
    let mut configured = limits();
    configured.max_cached_row_group_bytes = 2 * 1024 * 1024;
    let values = rows(7, 8192);
    let (mut bytes, stats, _) = encode(values.clone(), configured.clone(), false, 0);
    let mut other = values.clone();
    for row in &mut other {
        row.payload.fill(0x5a);
    }
    let (other_bytes, other_stats, _) = encode(other.clone(), configured.clone(), false, 0);
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let warm = SegmentReader::open_source_region_with_cache(
        Source::new(other_bytes.clone()),
        0..other_bytes.len() as u64,
        configured.clone(),
        cache.clone(),
    )
    .unwrap();
    assert_eq!(warm.all_rows().unwrap(), other);
    assert!(cache.usage().unwrap().groups > 0);
    let at = bytes.len() - 128;
    bytes[at + 32..at + 64].copy_from_slice(
        &crate::metadata_tail::wire::canonical_digest_bytes(&other_stats.segment.digest).unwrap(),
    );
    fix_footer_crc(&mut bytes);
    let reader = bound(
        Source::new(bytes),
        0,
        configured,
        false,
        proof(&stats),
        cache,
    )
    .unwrap();
    assert_eq!(reader.all_rows().unwrap(), values);
    assert!(reader.verify().is_err());
}

#[test]
fn native_tail_reader_lazy_and_fresh_verify_refuse_changed_data() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(7, 8192), configured.clone(), false, 0);
    let source = Source::new(bytes.clone());
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let reader = bound(
        source.clone(),
        0,
        configured.clone(),
        false,
        proof(&stats),
        cache,
    )
    .unwrap();
    let crate::model::GroupStorage::V3(layout) = &reader.groups.first().unwrap().storage else {
        panic!("V3 group codec");
    };
    let payload = layout.payload_pages.first().unwrap().physical_range.start;
    source.bytes.lock().unwrap()[payload] ^= 1;
    assert!(
        reader
            .visible(&rows(1, 8192)[0].resource_id, CommitSeq(99))
            .is_err()
    );
    assert!(reader.verify().is_err());
    assert!(SegmentReader::open(source.bytes.lock().unwrap().clone(), configured.clone()).is_err());
    let mut authority = bytes;
    authority[64] ^= 1;
    let source = Source::new(authority);
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let reader = bound(source, 0, configured, false, proof(&stats), cache).unwrap();
    assert!(reader.verify().is_err());
}

#[test]
fn native_tail_reader_full_verify_compares_copies_even_when_self_digests_are_recomputed() {
    let configured = limits();
    let (mut bytes, _, _) = encode(rows(7, 8192), configured.clone(), false, 0);
    let metadata = u64_at(&bytes, 48);
    let footer = bytes.len() - 128;
    bytes[metadata + 32 + 64] ^= 1;
    let mut root = blake3::Hasher::new();
    root.update(b"CogniviumDB columnar metadata tail v4\0");
    root.update(&bytes[..64]);
    root.update(&bytes[metadata..footer]);
    let content = *blake3::hash(&bytes[..footer]).as_bytes();
    bytes[footer + 32..footer + 64].copy_from_slice(&content);
    bytes[footer + 64..footer + 96].copy_from_slice(root.finalize().as_bytes());
    fix_footer_crc(&mut bytes);
    let error = SegmentReader::open(bytes, configured).unwrap_err();
    assert_eq!(error.code, "COLUMNAR_CORRUPT");
    assert!(error.message.contains("copy differs"));
}

#[test]
fn native_tail_reader_exact_parent_short_one_and_last_clone_release_are_governed() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(33, 8192), configured.clone(), false, 0);
    let measured = SharedMemoryBudget::new(16 * 1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, measured.clone()).unwrap();
    let reader = bound(
        Source::new(bytes.clone()),
        0,
        configured.clone(),
        false,
        proof(&stats),
        cache.clone(),
    )
    .unwrap();
    let peak = measured.usage().peak;
    let retained = measured.usage().used;
    let clone = reader.clone();
    drop(reader);
    assert_eq!(measured.usage().used, retained);
    assert!(retained > 0);
    drop(clone);
    drop(cache);
    assert_eq!(measured.usage().used, 0);
    let parent = SharedMemoryBudget::new(peak);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let competitor = parent.reserve(1).unwrap();
    let error = bound(
        Source::new(bytes.clone()),
        0,
        configured.clone(),
        false,
        proof(&stats),
        cache.clone(),
    )
    .unwrap_err();
    assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
    assert_eq!(parent.usage().used, 1);
    drop(competitor);
    let reader = bound(
        Source::new(bytes),
        0,
        configured,
        false,
        proof(&stats),
        cache.clone(),
    )
    .unwrap();
    drop(reader);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn native_tail_reader_source_failure_preserves_category_and_refunds_original_parent() {
    let configured = limits();
    let (bytes, stats, _) = encode(rows(7, 8192), configured.clone(), false, 0);
    let source = Source::new(bytes);
    source.fail_call.store(3, Ordering::Relaxed);
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let cache = RowGroupCachePool::from_limits_with_memory(&configured, parent.clone()).unwrap();
    let error = bound(
        source.clone(),
        0,
        configured.clone(),
        false,
        proof(&stats),
        cache.clone(),
    )
    .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(parent.usage().used, 0);
    source.fail_call.store(0, Ordering::Relaxed);
    let reader = bound(source, 0, configured, false, proof(&stats), cache.clone()).unwrap();
    drop(reader);
    drop(cache);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn native_tail_reader_governed_cursor_uses_original_query_account_and_refunds_it() {
    use cognivium_common::{Deadline, ResourceBudget, SharedResourceBudget};
    let configured = limits();
    let values = rows(7, 8192);
    let (bytes, stats, old) = encode(values.clone(), configured.clone(), false, 0);
    let native_source = Source::new(bytes);
    let native = bound(
        native_source.clone(),
        0,
        configured.clone(),
        false,
        proof(&stats),
        RowGroupCachePool::from_limits(&configured).unwrap(),
    )
    .unwrap();
    let old_proof = ExpectedSegmentIntegrity {
        digest: Digest::blake3(&old),
        crc32: cognivium_common::checksum::hash(&old),
        row_count: values.len(),
    };
    let legacy_source = Source::new(old);
    let legacy = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        legacy_source.clone(),
        0..legacy_source.len(),
        configured.clone(),
        RowGroupCachePool::from_limits(&configured).unwrap(),
        codecs(false),
        old_proof,
    )
    .unwrap();
    assert_eq!(legacy.format_major(), 3);
    assert_eq!(native.format_major(), 4);
    // The existing public cursor contract pays one source/seek unit plus rows.
    let candidate_quote = 1 + values.len();
    let payload_quote: u64 = values.iter().map(|row| row.payload.len() as u64).sum();
    for (reader, source) in [(&legacy, &legacy_source), (&native, &native_source)] {
        // Preserve the original seven-unit refusal, then exercise the exact fee.
        for candidates in [values.len(), candidate_quote] {
            let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
            let work = SharedResourceBudget::new(
                ResourceBudget::new(candidates, payload_quote, Deadline::unbounded()),
                &memory,
            )
            .unwrap();
            let calls_before = source.reads.lock().unwrap().len();
            let mut cursor = reader
                .governed_lazy_cursor_from(
                    &values[0].resource_id,
                    None,
                    work.clone(),
                    memory.clone(),
                )
                .unwrap();
            assert_eq!(
                work.snapshot().unwrap().remaining_candidates,
                candidates - 1
            );
            assert_eq!(source.reads.lock().unwrap().len(), calls_before);
            let mut index = 0;
            let refusal = loop {
                let before_next = source.reads.lock().unwrap().len();
                match cursor.next_row() {
                    Ok(Some(row)) => {
                        let materialized = row.materialize().unwrap();
                        assert_eq!(&*materialized, &values[index]);
                        index += 1;
                    }
                    Ok(None) => break None,
                    Err(error) => {
                        assert_eq!(source.reads.lock().unwrap().len(), before_next);
                        break Some(error.code);
                    }
                }
            };
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
            if candidates == values.len() {
                assert_eq!(index, 6);
                assert_eq!(refusal.as_deref(), Some("BUDGET_EXCEEDED"));
                assert_eq!(cursor.next_row().unwrap_err().code, "CURSOR_FENCED");
                assert_eq!(
                    work.snapshot().unwrap().remaining_io_bytes,
                    values[6].payload.len() as u64
                );
            } else {
                assert_eq!(index, values.len());
                assert!(refusal.is_none());
                assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
            }
            drop(cursor);
            drop(work);
            assert_eq!(memory.usage().used, 0);
        }
    }
}
