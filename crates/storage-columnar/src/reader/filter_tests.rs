use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::{ByteSourceUsage, PayloadCompression, PointFilterPolicy};

#[derive(Debug)]
struct CustomFilter;
impl cognivium_membership::FilterAlgorithm for CustomFilter {
    fn id(&self) -> u16 {
        42
    }
    fn version(&self) -> u16 {
        1
    }
    fn encoded_len(&self, count: usize) -> Result<usize> {
        cognivium_membership::BlockedBloom12.encoded_len(count)
    }
    fn build(
        &self,
        keys: &mut dyn Iterator<Item = &[u8]>,
        count: usize,
        maximum: usize,
    ) -> Result<Vec<u8>> {
        let mut bytes = cognivium_membership::BlockedBloom12.build(keys, count, maximum)?;
        bytes[8..10].copy_from_slice(&42u16.to_le_bytes());
        Ok(bytes)
    }
    fn validate(&self, bytes: &[u8]) -> Result<()> {
        let mut builtin = bytes.to_vec();
        builtin[8..10].copy_from_slice(&1u16.to_le_bytes());
        cognivium_membership::BlockedBloom12.validate(&builtin)
    }
    fn contains(&self, bytes: &[u8], key: cognivium_membership::Fingerprint) -> Result<bool> {
        cognivium_membership::BlockedBloom12.contains(bytes, key)
    }
}

#[test]
fn custom_algorithm_roundtrips_and_unknown_writer_fails_before_output() {
    let mut config = limits();
    config.point_filter = PointFilterPolicy::Algorithm { id: 42, version: 1 };
    let mut sink = std::io::Cursor::new(Vec::new());
    assert!(crate::SortedSegmentEncoder::with_sink(&mut sink, config.clone()).is_err());
    assert!(sink.get_ref().is_empty());
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs.register_filter(Arc::new(CustomFilter)).unwrap();
    let codecs = Arc::new(codecs);
    let mut encoder = crate::SortedSegmentEncoder::with_sink_at_and_codecs(
        std::io::Cursor::new(Vec::new()),
        0,
        config.clone(),
        codecs.clone(),
    )
    .unwrap();
    for n in 0..16 {
        encoder.push(row(n * 2, 1)).unwrap();
    }
    let (sink, stats) = encoder.finish_into().unwrap();
    assert_eq!(stats.filter_encoded_bytes, 96);
    let bytes = sink.into_inner();
    let known =
        SegmentReader::open_with_codec_registry(bytes.clone(), config.clone(), codecs).unwrap();
    let unknown = SegmentReader::open(bytes, config).unwrap();
    let missing = ResourceId::parse("key-0001").unwrap();
    for reader in [&known, &unknown] {
        assert_eq!(
            reader
                .visible(&row(0, 1).resource_id, CommitSeq(1))
                .unwrap(),
            Some(row(0, 1))
        );
        assert!(reader.visible(&missing, CommitSeq(1)).unwrap().is_none());
    }
    assert_eq!(known.point_filter_usage().negatives, 1);
    assert_eq!(unknown.point_filter_usage().partitions, 0);
    assert_eq!(unknown.point_filter_usage().probes, 0);
}

#[derive(Debug)]
struct MutableSource {
    bytes: Mutex<Vec<u8>>,
    calls: AtomicU64,
    read_bytes: AtomicU64,
}
impl ByteSource for MutableSource {
    fn len(&self) -> u64 {
        self.bytes.lock().unwrap().len() as u64
    }
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let bytes = self.bytes.lock().unwrap();
        let start = usize::try_from(offset).map_err(std::io::Error::other)?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| std::io::Error::other("offset overflow"))?;
        let input = bytes
            .get(start..end)
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "truncated"))?;
        output.copy_from_slice(input);
        self.read_bytes
            .fetch_add(input.len() as u64, Ordering::Relaxed);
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

fn row(id: usize, seq: u64) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(format!("key-{id:04}")).unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: format!("type-{}", seq % 3),
        schema_version: (seq % 2 + 1) as u32,
        operation: if seq == 4 {
            RowOperation::Delete
        } else {
            RowOperation::Put
        },
        payload: if seq == 4 {
            Vec::new()
        } else {
            vec![seq as u8; 4097]
        },
    }
}

fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 16,
        max_cached_row_group_bytes: 1,
        point_filter: PointFilterPolicy::blocked_bloom12(),
        ..Default::default()
    }
}

fn open(
    rows: Vec<PhysicalRow>,
    config: ColumnarLimits,
) -> (Arc<MutableSource>, SegmentReader, RowGroupCachePool) {
    let (bytes, _) = SegmentReader::build(rows, config.clone()).unwrap();
    let source = Arc::new(MutableSource {
        bytes: Mutex::new(bytes),
        calls: AtomicU64::new(0),
        read_bytes: AtomicU64::new(0),
    });
    let cache = RowGroupCachePool::from_limits(&config).unwrap();
    let reader = SegmentReader::open_source_region_with_cache(
        source.clone(),
        0..source.len(),
        config,
        cache.clone(),
    )
    .unwrap();
    (source, reader, cache)
}

#[test]
fn reader_statistics_are_shared_by_clones_only() {
    let config = limits();
    let rows = (0..64).map(|n| row(n * 2, 1)).collect();
    let (source, reader, cache) = open(rows, config.clone());
    let other = SegmentReader::open_source_region_with_cache(
        source.clone(),
        0..source.len(),
        config,
        cache,
    )
    .unwrap();
    println!("reader_bytes={}", size_of::<SegmentReader>());
    let filters = reader.point_filter_usage();
    assert_eq!(filters.partitions, 4);
    assert_eq!(filters.encoded_bytes, 4 * 96);
    let initial = reader.integrity_usage();
    assert_eq!(initial.full_opens, 1);
    assert_eq!(
        initial.source_schema_summary_available_groups
            + initial.source_schema_summary_unavailable_groups,
        4
    );
    let codec = reader.payload_codec_usage();
    let copy = reader.clone();
    copy.verify().unwrap();
    assert_eq!(reader.integrity_usage().full_verifications, 1);
    assert_eq!(reader.payload_codec_usage(), copy.payload_codec_usage());
    assert_ne!(reader.payload_codec_usage(), codec);

    let key = ResourceId::parse("key-0001").unwrap();
    // Warm the shared cache before checking concurrent negative probes.
    assert!(reader.visible(&key, CommitSeq(1)).unwrap().is_none());
    std::thread::scope(|threads| {
        for _ in 0..4 {
            let worker = reader.clone();
            let key = &key;
            threads.spawn(move || {
                for _ in 0..8 {
                    assert!(worker.visible_lazy(key, CommitSeq(1)).unwrap().is_none());
                }
            });
        }
    });
    let usage = copy.point_filter_usage();
    assert_eq!(usage.probes, 33);
    assert_eq!(usage.negatives, 33);
    assert_eq!(usage.read_calls, 1);
    assert_eq!(usage, reader.point_filter_usage());

    source.bytes.lock().unwrap().truncate(64);
    assert!(copy.verify().is_err());
    assert_eq!(reader.integrity_usage().full_verifications, 2);
    assert_eq!(reader.integrity_usage().full_verification_failures, 1);
    assert_eq!(other.integrity_usage(), initial);
    assert_eq!(other.point_filter_usage(), filters);
    assert_eq!(other.payload_codec_usage(), codec);
}

#[test]
fn lazy_row_still_materializes_after_last_reader_is_dropped() {
    let expected = row(2, 1);
    let lazy = {
        let (_, reader, _) = open((0..16).map(|n| row(n * 2, 1)).collect(), limits());
        let copy = reader.clone();
        let lazy = copy
            .visible_lazy(&expected.resource_id, CommitSeq(1))
            .unwrap()
            .unwrap();
        assert_eq!(reader.lazy_usage(), copy.lazy_usage());
        assert_eq!(reader.lazy_usage().payload_materializations, 0);
        lazy
    };
    assert_eq!(lazy.materialize().unwrap(), expected);
}

#[test]
fn partition_is_loaded_once_and_negative_skips_authority_and_payload() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        let mut config = limits();
        config.payload_compression = compression;
        let (source, reader, cache) = open((0..16).map(|n| row(n * 2, 1)).collect(), config);
        assert_eq!(reader.point_filter_usage().partitions, 1);
        assert_eq!(cache.filter_usage().unwrap().used_bytes, 0); // Open retained no filters.
        let id = ResourceId::parse("key-0001").unwrap();
        let before = source.usage();
        assert!(reader.visible(&id, CommitSeq(1)).unwrap().is_none());
        assert_eq!(source.usage().read_calls - before.read_calls, 1);
        assert_eq!(source.usage().read_bytes - before.read_bytes, 96);
        assert_eq!(reader.lazy_usage().metadata_read_calls, 0);
        assert_eq!(reader.lazy_usage().payload_read_bytes, 0);
        assert_eq!(reader.point_filter_usage().negatives, 1);
        let first = source.usage();
        assert!(reader.visible_lazy(&id, CommitSeq(1)).unwrap().is_none());
        assert_eq!(source.usage(), first);
        assert_eq!(reader.point_filter_usage().probes, 2);
        assert!(cache.filter_usage().unwrap().hits > 0);
        cache.clear_filters().unwrap();
        assert_eq!(cache.filter_usage().unwrap().used_bytes, 0);
        assert!(reader.visible(&id, CommitSeq(1)).unwrap().is_none());
        assert_eq!(reader.point_filter_usage().read_calls, 2);
    }
}

#[test]
fn complete_decoded_cache_precedes_filter_and_budget_bypass_reads_authority() {
    for cache_bytes in [0, 1, 1024 * 1024] {
        let mut config = limits();
        config.max_filter_cache_bytes = cache_bytes;
        let (source, reader, cache) = open((0..16).map(|n| row(n * 2, 1)).collect(), config);
        let before = source.usage();
        assert!(
            reader
                .visible(&ResourceId::parse("key-0001").unwrap(), CommitSeq(1))
                .unwrap()
                .is_none()
        );
        assert!(source.usage().read_calls > before.read_calls);
        if cache_bytes <= 1 {
            assert_eq!(reader.point_filter_usage().read_calls, 0);
            assert_eq!(reader.point_filter_usage().bypasses, 1);
            assert_eq!(reader.lazy_usage().metadata_read_calls, 1);
            assert_eq!(cache.filter_usage().unwrap().peak_bytes, 0);
        }
    }
    let mut config = limits();
    config.max_cached_row_group_bytes = 1024 * 1024;
    let (source, reader, cache) = open((0..16).map(|n| row(n * 2, 1)).collect(), config);
    reader.all_rows().unwrap();
    let before = source.usage();
    assert!(
        reader
            .visible(&ResourceId::parse("key-0001").unwrap(), CommitSeq(1))
            .unwrap()
            .is_none()
    );
    assert_eq!(source.usage(), before);
    assert_eq!(reader.point_filter_usage().probes, 0);
    assert_eq!(cache.filter_usage().unwrap().used_bytes, 0);
}

#[test]
fn every_history_tombstone_and_format_matches_an_independent_oracle() {
    let rows = (0..8)
        .flat_map(|id| (1..=7).map(move |seq| row(id * 2, seq)))
        .collect::<Vec<_>>();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for budget in [0, 4096, 1024 * 1024] {
            let config = ColumnarLimits {
                row_group_rows: 3,
                payload_compression: compression,
                max_filter_cache_bytes: budget,
                ..limits()
            };
            let (bytes, reader) = SegmentReader::build(rows.clone(), config.clone()).unwrap();
            let mut disabled = config.clone();
            disabled.point_filter = PointFilterPolicy::Off;
            let off = SegmentReader::open(bytes, disabled.clone()).unwrap();
            let (_, old_v3) = SegmentReader::build(rows.clone(), disabled).unwrap();
            let legacy = SegmentReader::open(
                crate::codec::encode_v2_fixture(rows.clone(), &config).unwrap(),
                config,
            )
            .unwrap();
            for reader in [&reader, &off, &old_v3, &legacy] {
                for id in 0..17 {
                    let id = ResourceId::parse(format!("key-{id:04}")).unwrap();
                    for seq in 0..=8 {
                        let expected = rows
                            .iter()
                            .rfind(|row| row.resource_id == id && row.commit_seq.0 <= seq)
                            .cloned();
                        assert_eq!(reader.visible(&id, CommitSeq(seq)).unwrap(), expected);
                        assert_eq!(
                            reader
                                .visible_lazy(&id, CommitSeq(seq))
                                .unwrap()
                                .map(|row| row.materialize().unwrap()),
                            expected
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn changed_filter_never_becomes_an_absence_proof_even_with_new_crc() {
    for forged_crc in [false, true] {
        let (source, mut reader, _) = open((0..16).map(|n| row(n * 2, 1)).collect(), limits());
        let GroupStorage::V3(layout) = &reader.groups[0].storage else {
            unreachable!()
        };
        let range = layout.columns[9].range.clone();
        source.bytes.lock().unwrap()[range.start + cognivium_membership::HEADER_BYTES] ^= 1;
        if forged_crc {
            let crc =
                cognivium_common::checksum::hash(&source.bytes.lock().unwrap()[range.clone()]);
            let GroupStorage::V3(layout) = &mut reader.groups.unique_entries_mut()[0].storage
            else {
                unreachable!()
            };
            layout.columns[9].crc32 = crc;
        }
        assert_eq!(
            reader
                .visible(&ResourceId::parse("key-0001").unwrap(), CommitSeq(1))
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );
        assert_eq!(reader.point_filter_usage().errors, 1);
        assert_eq!(reader.point_filter_usage().negatives, 0);
        assert!(reader.verify().is_err());
    }
    let (source, reader, _) = open((0..16).map(|n| row(n * 2, 1)).collect(), limits());
    source.bytes.lock().unwrap().truncate(64);
    assert!(
        reader
            .visible(&ResourceId::parse("key-0001").unwrap(), CommitSeq(1))
            .is_err()
    );
}

#[test]
fn partition_size_and_optional_column_limits_omit_only_acceleration() {
    for (partition_bound, columns) in [(1, 64), (65536, 9)] {
        let config = ColumnarLimits {
            max_point_filter_bytes: partition_bound,
            max_columns_per_group: columns,
            ..limits()
        };
        let rows = (0..16).map(|n| row(n * 2, 1)).collect::<Vec<_>>();
        let mut encoder = crate::SortedSegmentEncoder::new(config.clone()).unwrap();
        for row in &rows {
            encoder.push(row.clone()).unwrap();
        }
        let (bytes, stats) = encoder.finish().unwrap();
        assert_eq!(stats.filter_encoded_bytes, 0);
        assert_eq!(stats.maximum_filter_scratch_bytes, 0);
        let reader = SegmentReader::open(bytes, config).unwrap();
        assert_eq!(reader.point_filter_usage().partitions, 0);
        assert_eq!(reader.all_rows().unwrap(), rows);
    }
}
