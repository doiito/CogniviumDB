#![forbid(unsafe_code)]

mod cache;
mod codec;
mod dictionary;
mod model;
mod reader;
mod source;
mod stream_encoder;

pub use cache::{RowGroupCachePool, RowGroupCacheUsage};
pub use model::{ColumnarLimits, PhysicalRow, RowOperation};
pub use reader::{SegmentCursor, SegmentReader};
pub use source::{
    ByteSource, ByteSourceUsage, MemoryByteSource, SourceBytes, read_source_bytes,
    validate_source_region,
};
pub use stream_encoder::{SegmentEncodeStats, SortedSegmentEncoder};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Cursor;
    use std::io::{Error, ErrorKind};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, seq: u64, type_url: &str, operation: RowOperation) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: type_url.into(),
            schema_version: if seq % 3 == 0 { 2 } else { 1 },
            operation,
            payload: if operation == RowOperation::Put {
                format!("{id}:{seq}").into_bytes()
            } else {
                Vec::new()
            },
        }
    }

    fn limits() -> ColumnarLimits {
        ColumnarLimits {
            row_group_rows: 3,
            max_rows: 1_000,
            max_row_groups: 1_000,
            max_cached_row_groups: 2,
            max_cached_row_group_bytes: 100_000,
            max_row_group_bytes: 100_000,
            max_resource_id_bytes: 100,
            max_type_url_bytes: 100,
            max_payload_bytes: 1_000,
            max_total_payload_bytes: 100_000,
            max_segment_bytes: 1_000_000,
        }
    }

    #[derive(Debug)]
    struct CountingSource {
        bytes: Arc<[u8]>,
        calls: AtomicU64,
        read_bytes: AtomicU64,
    }

    impl CountingSource {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Arc::from(bytes),
                calls: AtomicU64::new(0),
                read_bytes: AtomicU64::new(0),
            }
        }
    }

    impl ByteSource for CountingSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let start = usize::try_from(offset)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
            let end = start
                .checked_add(buffer.len())
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
            let bytes = self
                .bytes
                .get(start..end)
                .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "short source"))?;
            buffer.copy_from_slice(bytes);
            self.read_bytes
                .fetch_add(buffer.len() as u64, Ordering::Relaxed);
            Ok(())
        }

        fn backend_name(&self) -> &'static str {
            "counting-test"
        }

        fn usage(&self) -> ByteSourceUsage {
            ByteSourceUsage {
                read_calls: self.calls.load(Ordering::Relaxed),
                read_bytes: self.read_bytes.load(Ordering::Relaxed),
                read_errors: 0,
            }
        }
    }

    #[derive(Debug)]
    struct FailingSource {
        length: u64,
    }

    impl ByteSource for FailingSource {
        fn len(&self) -> u64 {
            self.length
        }

        fn read_exact_at(&self, _offset: u64, _buffer: &mut [u8]) -> std::io::Result<()> {
            Err(Error::new(ErrorKind::UnexpectedEof, "injected short read"))
        }
    }

    #[test]
    fn deterministic_multi_group_round_trip_and_visibility() {
        let rows = vec![
            row("b", 5, "type.b", RowOperation::Put),
            row("a", 3, "type.a", RowOperation::Delete),
            row("c", 6, "type.a", RowOperation::Put),
            row("a", 1, "type.a", RowOperation::Put),
            row("b", 2, "type.a", RowOperation::Put),
            row("a", 2, "type.a", RowOperation::Put),
        ];
        let (bytes, reader) = SegmentReader::build(rows.clone(), limits()).unwrap();
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            "67dc1420ab04446610aea72267fd2de05a53aaaaefe28bf8814c9f6980ba8fa8"
        );
        let (reordered, reopened) =
            SegmentReader::build(rows.into_iter().rev().collect(), limits()).unwrap();
        assert_eq!(bytes, reordered);
        assert_eq!(reader.row_count(), 6);
        assert_eq!(reader.min_commit(), CommitSeq(1));
        assert_eq!(reader.max_commit(), CommitSeq(6));
        assert_eq!(reader.all_rows().unwrap(), reopened.all_rows().unwrap());
        assert_eq!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(2))
                .unwrap()
                .unwrap()
                .payload,
            b"a:2"
        );
        assert_eq!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(3))
                .unwrap()
                .unwrap()
                .operation,
            RowOperation::Delete
        );
        assert_eq!(
            reader
                .visible_puts_of_type("type.a", CommitSeq(6))
                .unwrap()
                .into_iter()
                .map(|value| value.resource_id.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["c"]
        );
        reader.verify().unwrap();
    }

    #[test]
    fn empty_segment_is_canonical_and_invalid_rows_fail_before_output() {
        let (first, reader) = SegmentReader::build(Vec::new(), limits()).unwrap();
        let (second, _) = SegmentReader::build(Vec::new(), limits()).unwrap();
        assert_eq!(first, second);
        assert_eq!(reader.row_count(), 0);
        assert!(reader.all_rows().unwrap().is_empty());

        let mut invalid = row("a", 1, "type", RowOperation::Delete);
        invalid.payload = vec![1];
        assert_eq!(
            SegmentReader::build(vec![invalid], limits())
                .unwrap_err()
                .code,
            "INVALID_COLUMNAR_ROW"
        );
        assert_eq!(
            SegmentReader::build(
                vec![
                    row("a", 1, "type", RowOperation::Put),
                    row("a", 1, "type", RowOperation::Put),
                ],
                limits(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
    }

    #[test]
    fn sorted_builder_and_cursor_preserve_order_and_reject_unsorted_input() {
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("a", 2, "type", RowOperation::Put),
            row("b", 3, "type", RowOperation::Put),
            row("c", 4, "type", RowOperation::Delete),
        ];
        let (bytes, reader) = SegmentReader::build_sorted(rows.clone(), limits()).unwrap();
        assert_eq!(
            bytes,
            SegmentReader::build(rows.clone(), limits()).unwrap().0
        );
        let mut cursor = reader.cursor();
        let mut streamed = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            streamed.push(row);
        }
        assert_eq!(streamed, rows);
        assert_eq!(reader.resource_range(), Some(("a", "c")));

        assert_eq!(
            SegmentReader::build_sorted(
                vec![
                    row("b", 1, "type", RowOperation::Put),
                    row("a", 2, "type", RowOperation::Put),
                ],
                limits(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );

        let (_, empty) = SegmentReader::build_sorted(Vec::new(), limits()).unwrap();
        assert_eq!(empty.resource_range(), None);
    }

    #[test]
    fn streaming_encoder_is_canonical_bounded_and_terminal_after_failure() {
        let rows = vec![
            row("a", 1, "type.one", RowOperation::Put),
            row("a", 2, "type.two", RowOperation::Delete),
            row("b", 3, "type.one", RowOperation::Put),
            row("c", 4, "type.three", RowOperation::Put),
            row("d", 5, "type.one", RowOperation::Put),
        ];
        let expected = SegmentReader::build_sorted(rows.clone(), limits())
            .unwrap()
            .0;
        let mut encoder = SortedSegmentEncoder::new(limits()).unwrap();
        for value in rows {
            encoder.push(value).unwrap();
        }
        let (actual, stats) = encoder.finish().unwrap();
        assert_eq!(actual, expected);
        assert_eq!(stats.rows, 5);
        assert_eq!(stats.groups, 2);
        assert_eq!(stats.encoded_bytes, actual.len());
        assert_eq!(stats.digest, cognivium_common::Digest::blake3(&actual));
        assert_eq!(stats.crc32, crc32fast::hash(&actual));
        assert_eq!(stats.maximum_buffered_rows, 3);
        assert!(stats.maximum_buffered_estimated_bytes > 0);

        let mut failed = SortedSegmentEncoder::new(limits()).unwrap();
        failed.push(row("b", 1, "type", RowOperation::Put)).unwrap();
        assert_eq!(
            failed
                .push(row("a", 2, "type", RowOperation::Put))
                .unwrap_err()
                .code,
            "COLUMNAR_CORRUPT"
        );
        assert_eq!(
            failed
                .push(row("c", 3, "type", RowOperation::Put))
                .unwrap_err()
                .code,
            "COLUMNAR_ENCODER_STATE"
        );
        assert_eq!(failed.finish().unwrap_err().code, "COLUMNAR_ENCODER_STATE");
    }

    #[test]
    fn nonzero_sink_region_preserves_prefix_and_canonical_inner_offsets() {
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("b", 2, "type", RowOperation::Put),
            row("c", 3, "type", RowOperation::Delete),
            row("d", 4, "type", RowOperation::Put),
        ];
        let expected = SegmentReader::build_sorted(rows.clone(), limits())
            .unwrap()
            .0;
        let prefix = vec![0x5a; 72];
        let mut encoder =
            SortedSegmentEncoder::with_sink_at(Cursor::new(prefix.clone()), 72, limits()).unwrap();
        for value in rows {
            encoder.push(value).unwrap();
        }
        let (sink, stats) = encoder.finish_into().unwrap();
        let actual = sink.into_inner();
        assert_eq!(&actual[..72], prefix.as_slice());
        assert_eq!(&actual[72..], expected.as_slice());
        assert_eq!(stats.encoded_bytes, expected.len());
        assert_eq!(stats.digest, cognivium_common::Digest::blake3(&expected));
        assert_eq!(stats.crc32, crc32fast::hash(&expected));

        assert_eq!(
            SortedSegmentEncoder::with_sink_at(Cursor::new(vec![0; 71]), 72, limits())
                .unwrap_err()
                .code,
            "COLUMNAR_ENCODER_SINK"
        );
    }

    #[test]
    fn shared_reader_region_uses_one_source_and_rejects_out_of_bounds() {
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("b", 2, "type", RowOperation::Put),
            row("c", 3, "type", RowOperation::Delete),
        ];
        let encoded = SegmentReader::build_sorted(rows.clone(), limits())
            .unwrap()
            .0;
        let start = 17;
        let end = start + encoded.len();
        let mut outer = vec![0x55; start];
        outer.extend_from_slice(&encoded);
        outer.extend_from_slice(&[0xaa; 23]);
        let source: Arc<[u8]> = Arc::from(outer);
        let cache = RowGroupCachePool::from_limits(&limits()).unwrap();
        let reader = SegmentReader::open_shared_region_with_cache(
            source.clone(),
            start..end,
            limits(),
            cache.clone(),
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&source), 2);
        assert_eq!(reader.all_rows().unwrap(), rows);
        reader.verify().unwrap();
        drop(reader);
        assert_eq!(Arc::strong_count(&source), 1);
        assert_eq!(
            SegmentReader::open_shared_region_with_cache(
                source.clone(),
                end..source.len() + 1,
                limits(),
                cache,
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
    }

    #[test]
    fn source_parser_reads_each_group_once_and_point_reads_only_a_candidate() {
        let mut bounded = limits();
        bounded.row_group_rows = 2;
        bounded.max_cached_row_groups = 1;
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("b", 2, "type", RowOperation::Put),
            row("c", 3, "type", RowOperation::Put),
            row("d", 4, "type", RowOperation::Put),
        ];
        let encoded = SegmentReader::build_sorted(rows, bounded.clone())
            .unwrap()
            .0;
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let cache = RowGroupCachePool::from_limits(&bounded).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            bounded,
            cache,
        )
        .unwrap();
        let opened = source.usage();
        assert_eq!(opened.read_bytes, encoded.len() as u64);
        assert_eq!(reader.source_backend(), "counting-test");
        assert!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(4))
                .unwrap()
                .is_some()
        );
        let queried = source.usage();
        assert_eq!(queried.read_calls, opened.read_calls + 1);
        assert!(queried.read_bytes > opened.read_bytes);
        assert!(queried.read_bytes - opened.read_bytes < encoded.len() as u64);
    }

    #[test]
    fn source_errors_and_oversized_group_fail_before_group_allocation() {
        let cache = RowGroupCachePool::from_limits(&limits()).unwrap();
        assert_eq!(
            SegmentReader::open_source_region_with_cache(
                Arc::new(FailingSource { length: 1_000 }),
                0..1_000,
                limits(),
                cache,
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );

        let mut bounded = limits();
        bounded.row_group_rows = 1;
        let mut encoded = SegmentReader::build_sorted(
            vec![row("a", 1, "type", RowOperation::Put)],
            bounded.clone(),
        )
        .unwrap()
        .0;
        let directory_offset = u64::from_le_bytes(encoded[48..56].try_into().unwrap()) as usize;
        encoded[directory_offset + 24..directory_offset + 32]
            .copy_from_slice(&((bounded.max_row_group_bytes + 1) as u64).to_le_bytes());
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let cache = RowGroupCachePool::from_limits(&bounded).unwrap();
        assert_eq!(
            SegmentReader::open_source_region_with_cache(
                source.clone(),
                0..encoded.len() as u64,
                bounded,
                cache,
            )
            .unwrap_err()
            .code,
            "COLUMNAR_LIMIT"
        );
        assert!(source.usage().read_bytes < encoded.len() as u64);

        let mut narrow = limits();
        narrow.max_row_group_bytes = 112;
        assert_eq!(
            SegmentReader::build_sorted(vec![row("a", 1, "type", RowOperation::Put)], narrow,)
                .unwrap_err()
                .code,
            "COLUMNAR_LIMIT"
        );
    }

    #[test]
    fn corruption_truncation_features_and_limits_fail_closed() {
        let (bytes, _) = SegmentReader::build(
            vec![
                row("a", 1, "type", RowOperation::Put),
                row("b", 2, "type", RowOperation::Put),
            ],
            limits(),
        )
        .unwrap();
        for length in [0, 63, bytes.len() - 1] {
            assert!(SegmentReader::open(bytes[..length].to_vec(), limits()).is_err());
        }
        for offset in [0, 56, 64, bytes.len() - 60, bytes.len() - 1] {
            let mut corrupt = bytes.clone();
            corrupt[offset] ^= 0x40;
            assert!(SegmentReader::open(corrupt, limits()).is_err());
        }
        let mut feature = bytes.clone();
        feature[12] = 1;
        let crc = crc32fast::hash(&feature[..56]);
        feature[56..60].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(
            SegmentReader::open(feature, limits()).unwrap_err().code,
            "INCOMPATIBLE_FORMAT"
        );
        let mut narrow = limits();
        narrow.max_rows = 1;
        assert_eq!(
            SegmentReader::open(bytes, narrow).unwrap_err().code,
            "COLUMNAR_LIMIT"
        );
    }

    #[test]
    fn decoded_row_group_cache_is_global_content_keyed_and_scan_resistant() {
        let mut bounded = limits();
        bounded.row_group_rows = 1;
        bounded.max_cached_row_groups = 2;
        bounded.max_cached_row_group_bytes = 1_000;
        let cache = RowGroupCachePool::from_limits(&bounded).unwrap();
        let (first_bytes, _) = SegmentReader::build_sorted(
            vec![row("cache-a", 1, "cache.type", RowOperation::Put)],
            bounded.clone(),
        )
        .unwrap();
        let (second_bytes, _) = SegmentReader::build_sorted(
            vec![row("cache-b", 2, "cache.type", RowOperation::Put)],
            bounded.clone(),
        )
        .unwrap();
        let first =
            SegmentReader::open_with_cache(first_bytes.clone(), bounded.clone(), cache.clone())
                .unwrap();
        let duplicate =
            SegmentReader::open_with_cache(first_bytes, bounded.clone(), cache.clone()).unwrap();
        let second =
            SegmentReader::open_with_cache(second_bytes, bounded.clone(), cache.clone()).unwrap();

        assert!(
            first
                .visible(&ResourceId::parse("cache-a").unwrap(), CommitSeq(2))
                .unwrap()
                .is_some()
        );
        let after_first = cache.usage().unwrap();
        assert_eq!(after_first.groups, 1);
        assert_eq!(after_first.insertions, 1);
        assert!(
            duplicate
                .visible(&ResourceId::parse("cache-a").unwrap(), CommitSeq(2))
                .unwrap()
                .is_some()
        );
        let after_duplicate = cache.usage().unwrap();
        assert_eq!(after_duplicate.groups, 1);
        assert_eq!(after_duplicate.hits, 1);
        assert!(
            second
                .visible(&ResourceId::parse("cache-b").unwrap(), CommitSeq(2))
                .unwrap()
                .is_some()
        );
        let shared = cache.usage().unwrap();
        assert_eq!(shared.registered_segments, 2);
        assert_eq!(shared.registered_groups, 2);
        assert_eq!(shared.groups, 2);
        assert!(shared.estimated_bytes <= bounded.max_cached_row_group_bytes);

        let rows = (0..6)
            .map(|index| {
                row(
                    &format!("scan-{index}"),
                    index + 1,
                    "cache.type",
                    RowOperation::Put,
                )
            })
            .collect::<Vec<_>>();
        let (scan_bytes, _) = SegmentReader::build_sorted(rows.clone(), bounded.clone()).unwrap();
        let scan = SegmentReader::open_with_cache(scan_bytes, bounded, cache.clone()).unwrap();
        assert_eq!(scan.all_rows().unwrap(), rows);
        assert_eq!(cache.usage().unwrap().groups, 2);

        drop(scan);
        drop(first);
        assert_eq!(cache.usage().unwrap().registered_segments, 2);
        drop(duplicate);
        let after_duplicate_content = cache.usage().unwrap();
        assert_eq!(after_duplicate_content.registered_segments, 1);
        assert_eq!(after_duplicate_content.groups, 1);
        drop(second);
        let empty = cache.usage().unwrap();
        assert_eq!(empty.registered_segments, 0);
        assert_eq!(empty.registered_groups, 0);
        assert_eq!(empty.registered_estimated_bytes, 0);
        assert_eq!(empty.groups, 0);
        assert_eq!(empty.estimated_bytes, 0);
    }

    #[test]
    fn selective_point_reads_match_materialized_oracle_across_groups_without_caching() {
        let mut point_limits = limits();
        point_limits.row_group_rows = 2;
        point_limits.max_cached_row_groups = 1;
        let rows = vec![
            row("a", 1, "type.one", RowOperation::Put),
            row("a", 2, "type.two", RowOperation::Put),
            row("a", 3, "type.two", RowOperation::Put),
            row("a", 4, "type.two", RowOperation::Delete),
            row("b", 5, "type.one", RowOperation::Put),
            row("d", 6, "type.three", RowOperation::Put),
        ];
        let (_, reader) = SegmentReader::build_sorted(rows.clone(), point_limits).unwrap();
        let ids = ["0", "a", "b", "c", "d", "z"];
        for snapshot in 0..=7 {
            for id in ids {
                let parsed = ResourceId::parse(id).unwrap();
                let expected = rows
                    .iter()
                    .filter(|row| {
                        row.resource_id == parsed && row.commit_seq <= CommitSeq(snapshot)
                    })
                    .max_by_key(|row| row.commit_seq)
                    .cloned();
                assert_eq!(
                    reader.visible(&parsed, CommitSeq(snapshot)).unwrap(),
                    expected
                );
            }
        }
        let point_usage = reader.cache_usage().unwrap();
        assert_eq!(point_usage.registered_segments, 1);
        assert_eq!(point_usage.registered_groups, 3);
        assert_eq!(point_usage.groups, 0);
        assert_eq!(point_usage.hits, 0);
        assert_eq!(point_usage.misses, 0);

        assert_eq!(reader.all_rows().unwrap(), rows);
        let populated = reader.cache_usage().unwrap();
        assert_eq!(populated.groups, 0);
        for snapshot in 0..=6 {
            for id in ids {
                let parsed = ResourceId::parse(id).unwrap();
                let expected = rows
                    .iter()
                    .filter(|row| {
                        row.resource_id == parsed && row.commit_seq <= CommitSeq(snapshot)
                    })
                    .max_by_key(|row| row.commit_seq)
                    .cloned();
                assert_eq!(
                    reader.visible(&parsed, CommitSeq(snapshot)).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    fn randomized_snapshots_match_ordered_oracle() {
        let mut seed = 0x4d59_5df4_d0f3_3173u64;
        let mut rows = Vec::new();
        let mut oracle = BTreeMap::<String, Vec<PhysicalRow>>::new();
        for seq in 1..=300u64 {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = format!("resource-{:02}", seed % 31);
            let operation = if seed % 7 == 0 {
                RowOperation::Delete
            } else {
                RowOperation::Put
            };
            let value = row(
                &id,
                seq,
                if seed & 1 == 0 { "even" } else { "odd" },
                operation,
            );
            oracle.entry(id).or_default().push(value.clone());
            rows.push(value);
        }
        let (_, reader) = SegmentReader::build(rows, limits()).unwrap();
        for snapshot in [0, 1, 17, 149, 300] {
            let expected = oracle
                .values()
                .filter_map(|versions| {
                    versions
                        .iter()
                        .rev()
                        .find(|row| row.commit_seq <= CommitSeq(snapshot))
                        .cloned()
                })
                .collect::<Vec<_>>();
            assert_eq!(reader.visible_rows(CommitSeq(snapshot)).unwrap(), expected);
        }
    }
}
