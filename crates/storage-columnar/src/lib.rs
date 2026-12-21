#![forbid(unsafe_code)]

mod cache;
mod codec;
mod codec_usage;
mod column_codec;
mod cursor_memory;
mod dictionary;
mod directory_owner;
mod encode_memory;
mod fence_directory;
mod format_v3;
mod lazy;
#[cfg(feature = "metadata-tail")]
mod metadata_tail;
mod model;
mod page_directory;
mod parse_memory;
mod payload_codec;
mod point_filter;
mod read_memory;
mod read_scope;
mod reader;
mod source;
mod source_schema_summary;
pub use source_schema_summary::TypePresence;
mod stream_encoder;
mod typed;

pub use cache::{
    ReadCachePool, RowGroupCachePool, RowGroupCacheUsage, maximum_isolated_columnar_memory_bytes,
};
pub use codec_usage::PayloadCodecUsage;
pub use cognivium_page_codec::{
    FIRST_EXTENSION_CODEC_ID as FIRST_EXTENSION_PAGE_CODEC_ID, PageCodec, PageCodecDecoder,
    PageCodecEncoder, PageCodecKey, PageCodecRegistry, PageCodecUsage,
};
pub use column_codec::{ColumnCodec, ColumnCodecCapability, ColumnCodecRegistry};
pub use encode_memory::{EncodeMemoryPool, EncodeMemoryUsage};
pub use lazy::{
    LazyPhysicalRow, LazyReadOperationObserver, LazyReadOperationReceipt, LazyReadUsage,
};
#[cfg(feature = "metadata-tail")]
pub use metadata_tail::{
    ExpectedMetadataTailIntegrity, MetadataSpool, MetadataSpoolReader, MetadataTailEncodeStats,
    MetadataTailEncoder, MetadataTailProof, MetadataTailReadOptions,
};
pub use model::{
    ColumnarLimits, PayloadCompression, PhysicalRow, PointFilterPolicy, RowHeader, RowOperation,
};
pub use point_filter::{PointFilterUsage, PointLookup};
pub use read_scope::SourceReadMemory;
pub use reader::{
    BudgetedLazyRowCursor, ExpectedSegmentIntegrity, GovernedLazyPhysicalRow,
    GovernedLazyRowCursor, LazyRowCursor, SegmentCursor, SegmentIntegrityState,
    SegmentIntegrityUsage, SegmentReader,
};
pub use source::{
    ByteSource, ByteSourceUsage, MemoryByteSource, PhysicalBackupInput, SourceBytes,
    read_source_bytes, validate_source_region,
};
pub use stream_encoder::{SegmentEncodeStats, SortedSegmentEncoder, maximum_encode_memory_bytes};
pub use typed::{
    CandidateVisitControl, EncodedTypedColumn, FiniteF64, PhysicalCandidateKind,
    PhysicalIdRangeVisitReceipt, PhysicalIdVisitReceipt, ProjectedTypedRow,
    TypedColumnEncodingLimits, TypedColumnGroup, TypedColumnGroupState, TypedColumnProjector,
    TypedColumnReadReceipt, TypedColumnReadResult, TypedColumnSelection, TypedColumnStatistics,
    TypedColumnValue, TypedField, TypedIntegerEncoding, TypedPhysicalCandidateRangeReceipt,
    TypedPhysicalCandidateReceipt, TypedPhysicalCandidateResult, TypedPredicate,
    TypedPredicateAlgorithm, TypedPredicateAlgorithmKey, TypedPredicateBound, TypedPredicateGroup,
    TypedPredicateGroupState, TypedPredicateOperator, TypedPredicateRegistry,
    TypedPredicateScanReceipt, TypedPredicateScanRequest, TypedPredicateScanResult,
    TypedProjectionRegistry, TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey,
    TypedSourceFilter, TypedValueKind, decode_typed_column, encode_typed_column,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Cursor;
    use std::io::{Error, ErrorKind};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    use cognivium_common::SharedMemoryBudget;
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, seq: u64, type_url: &str, operation: RowOperation) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: type_url.into(),
            schema_version: if seq.is_multiple_of(3) { 2 } else { 1 },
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
            point_filter: PointFilterPolicy::Off,
            max_point_filter_bytes: 64 * 1024,
            max_filter_cache_entries: 16 * 1024,
            max_filter_cache_bytes: 16 * 1024 * 1024,
            max_row_group_bytes: 100_000,
            max_decoded_row_group_bytes: 100_000,
            max_column_bytes: 90_000,
            max_columns_per_group: 64,
            payload_page_bytes: 64,
            payload_compression: PayloadCompression::Raw,
            payload_compression_probe:
                cognivium_page_codec::CompressionProbeKey::sampled_correlation(),
            max_page_expansion_ratio: 1_024,
            max_read_extent_bytes: 1_024,
            max_payload_pages_per_group: 1_000,
            max_lazy_materializations_per_batch: 1_000,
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
                ..ByteSourceUsage::default()
            }
        }
    }

    #[derive(Debug)]
    struct FailingSource {
        length: u64,
    }

    #[derive(Debug)]
    struct MutableSource {
        bytes: Mutex<Vec<u8>>,
    }

    impl MutableSource {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Mutex::new(bytes),
            }
        }

        fn flip(&self, offset: usize) {
            self.bytes.lock().unwrap()[offset] ^= 0x40;
        }
    }

    impl ByteSource for MutableSource {
        fn len(&self) -> u64 {
            self.bytes.lock().unwrap().len() as u64
        }

        fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
            let bytes = self.bytes.lock().unwrap();
            let start = usize::try_from(offset)
                .map_err(|_| Error::new(ErrorKind::InvalidInput, "offset overflow"))?;
            let end = start
                .checked_add(buffer.len())
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "range overflow"))?;
            buffer.copy_from_slice(
                bytes
                    .get(start..end)
                    .ok_or_else(|| Error::new(ErrorKind::UnexpectedEof, "short source"))?,
            );
            Ok(())
        }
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
            "e5846831dc69b948f60e438668fd1a2d79d1abf02073dc8076db0d3f4d5e9c12"
        );
        let (reordered, reopened) =
            SegmentReader::build(rows.into_iter().rev().collect(), limits()).unwrap();
        assert_eq!(bytes, reordered);
        assert_eq!(reader.row_count(), 6);
        assert_eq!(reader.cache_usage().unwrap().source_buffer_memory.peak, 0);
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
    fn legacy_v2_fixture_remains_readable_after_v3_writer_switch() {
        let rows = vec![
            row("a", 1, "type.a", RowOperation::Put),
            row("a", 2, "type.b", RowOperation::Put),
            row("b", 3, "type.a", RowOperation::Delete),
        ];
        let bytes = crate::codec::encode_v2_fixture(rows.clone(), &limits()).unwrap();
        assert_eq!(&bytes[..8], b"CVCLSG02");
        let reader = SegmentReader::open(bytes.clone(), limits()).unwrap();
        assert_eq!(reader.format_major(), 2);
        assert_eq!(reader.all_rows().unwrap(), rows);
        let mut lazy = reader.lazy_cursor();
        let mut materialized = Vec::new();
        while let Some(row) = lazy.next_row().unwrap() {
            materialized.push(row.materialize().unwrap());
        }
        assert_eq!(materialized, rows);

        let source = Arc::new(CountingSource::new(bytes.clone()));
        let cache = RowGroupCachePool::from_limits(&limits()).unwrap();
        let file_reader = SegmentReader::open_source_region_with_cache(
            source,
            0..bytes.len() as u64,
            limits(),
            cache.clone(),
        )
        .unwrap();
        assert_eq!(file_reader.format_major(), 2);
        assert!(cache.usage().unwrap().source_buffer_memory.peak > 0);
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    }

    #[test]
    fn v3_lazy_cursor_reads_metadata_then_only_selected_payload_pages() {
        let mut configured = limits();
        configured.row_group_rows = 4;
        let rows = (0..4)
            .map(|index| PhysicalRow {
                resource_id: ResourceId::parse(format!("row-{index}")).unwrap(),
                commit_seq: CommitSeq(index + 1),
                type_url: if index == 2 { "wanted" } else { "other" }.into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![b'a' + index as u8; 700],
            })
            .collect::<Vec<_>>();
        let encoded = SegmentReader::build_sorted(rows, configured.clone())
            .unwrap()
            .0;
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            configured,
            cache.clone(),
        )
        .unwrap();
        assert_eq!(reader.format_major(), 3);
        let opened = source.usage();
        let mut cursor = reader.lazy_cursor();
        let mut selected = None;
        while let Some(row) = cursor.next_row().unwrap() {
            if row.header().type_url == "wanted" {
                selected = Some(row);
            }
        }
        let metadata_only = source.usage();
        let lazy = reader.lazy_usage();
        assert_eq!(lazy.metadata_read_calls, 1);
        assert_eq!(lazy.payload_materializations, 0);
        assert_eq!(lazy.payload_read_pages, 0);
        assert_eq!(lazy.payload_available_bytes, 2_800);
        assert!(metadata_only.read_bytes - opened.read_bytes < 2_800);
        let materialized = selected.unwrap().materialize().unwrap();
        assert_eq!(materialized.payload, vec![b'c'; 700]);
        let lazy = reader.lazy_usage();
        assert_eq!(lazy.payload_materializations, 1);
        assert!(lazy.payload_read_pages > 0);
        assert_eq!(lazy.payload_read_extents, 1);
        assert!(lazy.payload_read_bytes < lazy.payload_available_bytes);
        assert_eq!(lazy.payload_materialized_bytes, 700);

        let operation = LazyReadOperationObserver::new();
        let mut observed = reader
            .lazy_cursor_from_observed(&ResourceId::parse("row-2").unwrap(), operation.clone());
        let row = observed.next_row().unwrap().unwrap();
        assert_eq!(row.header().resource_id.as_str(), "row-2");
        assert_eq!(row.materialize().unwrap().payload, vec![b'c'; 700]);
        let receipt = operation.receipt();
        assert_eq!(receipt.lazy.metadata_read_calls, 0);
        assert_eq!(receipt.lazy.payload_materializations, 1);
        assert_eq!(receipt.lazy.payload_materialized_bytes, 700);
        assert!(receipt.lazy.payload_read_pages > 0);
        assert_eq!(receipt.source.source_calls, 1);
        assert!(receipt.source.backend.is_none());
    }

    #[test]
    fn v3_lazy_rows_reuse_a_verified_payload_extent() {
        let mut configured = limits();
        configured.row_group_rows = 3;
        let rows = (0..3)
            .map(|index| PhysicalRow {
                resource_id: ResourceId::parse(format!("cache-{index}")).unwrap(),
                commit_seq: CommitSeq(index + 1),
                type_url: "wanted".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![b'a' + index as u8; 20],
            })
            .collect::<Vec<_>>();
        let encoded = SegmentReader::build_sorted(rows, configured.clone())
            .unwrap()
            .0;
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            Arc::new(CountingSource::new(encoded.clone())),
            0..encoded.len() as u64,
            configured,
            cache.clone(),
        )
        .unwrap();
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert!(cache.usage().unwrap().source_buffer_memory.peak > 0);
        let mut cursor = reader.lazy_cursor();
        let first = cursor.next_row().unwrap().unwrap();
        let second = cursor.next_row().unwrap().unwrap();
        assert_eq!(first.materialize().unwrap().payload, vec![b'a'; 20]);
        assert_eq!(second.materialize().unwrap().payload, vec![b'b'; 20]);
        let usage = reader.lazy_usage();
        assert_eq!(usage.payload_materializations, 2);
        assert_eq!(usage.payload_read_extents, 1);
        assert_eq!(usage.payload_read_pages, 1);
        assert_eq!(usage.payload_extent_cache_hits, 1);
        let memory = cache.usage().unwrap();
        assert!(memory.lazy_extent_memory.used > 0);
        assert!(memory.lazy_extent_memory.peak <= memory.lazy_extent_memory.limit);
        assert_eq!(memory.lazy_decode_memory.used, 0);
        assert!(memory.lazy_decode_memory.peak > 0);
        assert_eq!(memory.source_buffer_memory.used, 0);
        drop(first);
        drop(second);
        drop(cursor);
        assert_eq!(cache.usage().unwrap().lazy_extent_memory.used, 0);
    }

    #[test]
    fn lazy_payload_detects_page_mutation_after_open() {
        let mut configured = limits();
        configured.row_group_rows = 1;
        let payload = vec![0xab; 300];
        let row = PhysicalRow {
            resource_id: ResourceId::parse("damaged").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "wanted".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: payload.clone(),
        };
        let encoded = SegmentReader::build_sorted(vec![row], configured.clone())
            .unwrap()
            .0;
        let payload_offset = encoded
            .windows(32)
            .position(|window| window.iter().all(|byte| *byte == 0xab))
            .unwrap();
        let source = Arc::new(MutableSource::new(encoded.clone()));
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            configured,
            cache.clone(),
        )
        .unwrap();
        let row = reader.lazy_cursor().next_row().unwrap().unwrap();
        source.flip(payload_offset + 7);
        assert_eq!(row.materialize().unwrap_err().code, "COLUMNAR_CORRUPT");
        let usage = reader.lazy_usage();
        assert_eq!(usage.payload_errors, 1);
        assert_eq!(usage.payload_codec.raw_pages, 1);
        assert_eq!(usage.payload_codec.encoded_crc_calls, 1);
        assert_eq!(usage.payload_codec.errors, 1);
        assert!(usage.payload_codec.invariants_hold());
        let memory = cache.usage().unwrap();
        assert_eq!(memory.source_buffer_memory.used, 0);
        assert_eq!(memory.lazy_extent_memory.used, 0);
        assert_eq!(memory.lazy_decode_memory.used, 0);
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
    fn lower_bound_cursors_preserve_all_boundary_versions_across_groups() {
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("a", 2, "type", RowOperation::Put),
            row("b", 1, "type", RowOperation::Put),
            row("b", 2, "type", RowOperation::Delete),
            row("b", 3, "type", RowOperation::Put),
            row("c", 1, "type", RowOperation::Put),
            row("d", 1, "type", RowOperation::Put),
        ];
        let (_, reader) = SegmentReader::build_sorted(rows.clone(), limits()).unwrap();
        for lower in ["a", "b", "c", "d", "z"] {
            let expected = rows
                .iter()
                .filter(|row| row.resource_id.as_str() >= lower)
                .cloned()
                .collect::<Vec<_>>();
            let id = ResourceId::parse(lower).unwrap();
            let mut eager = reader.cursor_from(&id);
            let mut actual = Vec::new();
            while let Some(row) = eager.next_row().unwrap() {
                actual.push(row);
            }
            assert_eq!(actual, expected);

            let mut lazy = reader.lazy_cursor_from(&id);
            let mut actual = Vec::new();
            while let Some(row) = lazy.next_row().unwrap() {
                actual.push(row.materialize().unwrap());
            }
            assert_eq!(actual, expected);
        }

        let (_, last_group_reader) = SegmentReader::build_sorted(rows, limits()).unwrap();
        let before = last_group_reader.lazy_usage();
        let mut last_group = last_group_reader.lazy_cursor_from(&ResourceId::parse("d").unwrap());
        assert_eq!(
            last_group
                .next_row()
                .unwrap()
                .unwrap()
                .materialize()
                .unwrap()
                .resource_id
                .as_str(),
            "d"
        );
        assert!(last_group.next_row().unwrap().is_none());
        let after = last_group_reader.lazy_usage();
        assert_eq!(after.metadata_read_calls - before.metadata_read_calls, 1);
        assert_eq!(
            after.payload_materializations - before.payload_materializations,
            1
        );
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
        assert_eq!(stats.crc32, cognivium_common::checksum::hash(&actual));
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
    fn encoded_limits_split_before_writing_v3_groups() {
        let rows: Vec<_> = (1..=4)
            .map(|seq| {
                let mut value = row("a", seq, "type", RowOperation::Put);
                value.payload = vec![seq as u8; 1000];
                value
            })
            .collect();
        for (group_bytes, column_bytes, pages, expected) in [
            (4300, 4300, 4, 2),
            (10000, 4100, 4, 2),
            (10000, 10000, 1, 4),
            (10000, 10000, 4, 1),
        ] {
            let bounded = ColumnarLimits {
                row_group_rows: 4,
                max_row_group_bytes: group_bytes,
                max_column_bytes: column_bytes,
                payload_page_bytes: 1024,
                max_payload_pages_per_group: pages,
                ..limits()
            };
            let root = SharedMemoryBudget::new(maximum_encode_memory_bytes(&bounded).unwrap());
            let mut encoder = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
                Cursor::new(Vec::new()),
                0,
                bounded.clone(),
                Arc::new(ColumnCodecRegistry::with_builtins()),
                EncodeMemoryPool::new(&root),
            )
            .unwrap();
            for value in &rows {
                encoder.push(value.clone()).unwrap();
            }
            let (bytes, stats) = encoder.finish().unwrap();
            assert_eq!(root.usage().used, 0);
            assert_eq!(stats.groups, expected);
            assert_eq!(stats.maximum_buffered_rows, 4);
            assert_eq!(stats.payload_codec.raw_pages, 4);
            let reader = SegmentReader::open(bytes, bounded).unwrap();
            reader.verify().unwrap();
            assert_eq!(reader.all_rows().unwrap(), rows);
            for value in &rows {
                assert_eq!(
                    reader.visible_rows(value.commit_seq).unwrap(),
                    vec![value.clone()]
                );
            }
        }
    }

    #[test]
    fn encoded_limits_refuse_one_oversized_row_or_too_many_split_groups() {
        for (group_bytes, reason) in [
            (1200, "encoded row group exceeds configured byte maximum"),
            (2600, "row group count exceeds configured maximum"),
        ] {
            let bounded = ColumnarLimits {
                row_group_rows: 2,
                max_row_group_bytes: group_bytes,
                payload_page_bytes: 1024,
                max_cached_row_groups: 1,
                max_row_groups: 1,
                ..limits()
            };
            let mut a = row("a", 1, "type", RowOperation::Put);
            let mut b = row("b", 2, "type", RowOperation::Put);
            a.payload = vec![1; 1000];
            b.payload = vec![2; 1000];
            let mut encoder = SortedSegmentEncoder::new(bounded).unwrap();
            encoder.push(a).unwrap();
            let error = encoder.push(b).unwrap_err();
            assert_eq!(error.code, "COLUMNAR_LIMIT");
            assert_eq!(error.message, reason);
            assert_eq!(encoder.finish().unwrap_err().code, "COLUMNAR_ENCODER_STATE");
        }
    }

    #[test]
    fn writer_splits_on_decoded_bytes_and_releases_shared_memory() {
        let mut bounded = limits();
        bounded.row_group_rows = 10;
        bounded.max_rows = 10;
        bounded.max_row_groups = 10;
        bounded.max_cached_row_groups = 2;
        bounded.max_decoded_row_group_bytes = 1_600;
        let root = SharedMemoryBudget::new(maximum_encode_memory_bytes(&bounded).unwrap());
        let memory = EncodeMemoryPool::new(&root);
        let mut encoder = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
            Cursor::new(Vec::new()),
            0,
            bounded.clone(),
            Arc::new(ColumnCodecRegistry::with_builtins()),
            memory.clone(),
        )
        .unwrap();
        for (id, seq) in [("a", 1), ("b", 2), ("c", 3)] {
            let mut value = row(id, seq, "type", RowOperation::Put);
            value.payload = vec![seq as u8; 600];
            encoder.push(value).unwrap();
        }
        let (bytes, stats) = encoder.finish().unwrap();
        assert_eq!(stats.rows, 3);
        assert_eq!(stats.groups, 3);
        assert_eq!(stats.maximum_buffered_rows, 1);
        assert!(stats.maximum_buffered_admitted_bytes > 0);
        assert!(stats.maximum_scratch_admitted_bytes > 0);
        assert_eq!(SegmentReader::open(bytes, bounded).unwrap().row_count(), 3);
        let usage = memory.usage();
        assert_eq!(usage.buffered.used, 0);
        assert_eq!(usage.scratch.used, 0);
        assert!(usage.buffered.peak > 0);
        assert!(usage.scratch.peak > 0);
        assert_eq!(root.usage().used, 0);
    }

    #[test]
    fn writer_scratch_rejection_is_retryable_terminal_and_leak_free() {
        let mut bounded = limits();
        bounded.row_group_rows = 10;
        bounded.max_rows = 10;
        bounded.max_row_groups = 10;
        bounded.max_cached_row_groups = 2;
        bounded.max_decoded_row_group_bytes = 1_600;
        let root = SharedMemoryBudget::new(32 * 1024);
        let memory = EncodeMemoryPool::new(&root);
        let mut encoder = SortedSegmentEncoder::with_sink_at_and_codecs_and_memory(
            Cursor::new(Vec::new()),
            0,
            bounded,
            Arc::new(ColumnCodecRegistry::with_builtins()),
            memory.clone(),
        )
        .unwrap();
        encoder
            .push(row("a", 1, "type", RowOperation::Put))
            .unwrap();
        let error = encoder.finish().unwrap_err();
        assert_eq!(error.code, "COLUMNAR_ENCODE_MEMORY");
        assert!(error.retryable);
        let usage = memory.usage();
        assert_eq!(usage.buffered.used, 0);
        assert_eq!(usage.scratch.used, 0);
        assert_eq!(usage.scratch_rejections, 1);
        assert_eq!(root.usage().used, 0);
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
        assert_eq!(stats.crc32, cognivium_common::checksum::hash(&expected));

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
        assert_eq!(opened.read_bytes, encoded.len() as u64 + 8);
        assert_eq!(reader.source_backend(), "counting-test");
        assert!(
            reader
                .visible(&ResourceId::parse("a").unwrap(), CommitSeq(4))
                .unwrap()
                .is_some()
        );
        let queried = source.usage();
        assert_eq!(queried.read_calls, opened.read_calls + 2);
        assert!(queried.read_bytes > opened.read_bytes);
        assert!(queried.read_bytes - opened.read_bytes < encoded.len() as u64);
        assert_eq!(reader.lazy_usage().metadata_read_calls, 1);
        assert_eq!(reader.lazy_usage().payload_materializations, 1);
    }

    #[test]
    fn parent_memory_rejection_precedes_cache_miss_source_read_and_can_retry() {
        let mut bounded = limits();
        bounded.row_group_rows = 2;
        bounded.max_cached_row_groups = 2;
        bounded.max_cached_row_group_bytes = 900_000;
        let rows = vec![
            row("a", 1, "type", RowOperation::Put),
            row("b", 2, "type", RowOperation::Put),
        ];
        let encoded = SegmentReader::build_sorted(rows.clone(), bounded.clone())
            .unwrap()
            .0;
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&bounded, parent.clone()).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            bounded,
            cache.clone(),
        )
        .unwrap();
        // Leave exactly one free byte after the live page directory's charge.
        let competing = parent.reserve(parent.available_bytes() - 1).unwrap();
        let before = source.usage();
        let error = reader.all_rows().unwrap_err();
        assert_eq!(error.code, "COLUMNAR_CACHE_MEMORY");
        assert!(error.retryable);
        assert_eq!(source.usage(), before);
        assert_eq!(cache.usage().unwrap().memory_rejections, 1);

        drop(competing);
        assert_eq!(reader.all_rows().unwrap(), rows);
        let usage = cache.usage().unwrap();
        assert_eq!(usage.groups, 1);
        assert!(usage.resident_memory_used_bytes > 0);
        assert!(usage.resident_memory_peak_bytes <= usage.resident_memory_limit_bytes);
        assert!(parent.usage().peak <= parent.usage().limit);
    }

    #[test]
    fn source_buffer_rejection_follows_row_admission_but_precedes_io() {
        let mut bounded = limits();
        bounded.row_group_rows = 2;
        bounded.max_cached_row_groups = 2;
        bounded.max_cached_row_group_bytes = 900_000;
        let rows = vec![
            row("source-a", 1, "type", RowOperation::Put),
            row("source-b", 2, "type", RowOperation::Put),
        ];
        let encoded = SegmentReader::build_sorted(rows.clone(), bounded.clone())
            .unwrap()
            .0;
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let parent = cognivium_common::SharedMemoryBudget::new(2 * 1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&bounded, parent.clone()).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            bounded,
            cache.clone(),
        )
        .unwrap();
        let decoded = cache.usage().unwrap().registered_estimated_bytes;
        // Preserve the original exact decoded-row headroom, while the existing
        // directory allocation remains paid by this same parent.
        let competing = parent.reserve(parent.available_bytes() - decoded).unwrap();
        let before = source.usage();
        let error = reader.all_rows().unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert!(error.retryable);
        assert_eq!(source.usage(), before);
        let usage = cache.usage().unwrap();
        assert_eq!(usage.source_buffer_memory_rejections, 1);
        assert_eq!(usage.source_buffer_memory.used, 0);
        assert_eq!(usage.resident_memory_used_bytes, 0);

        drop(competing);
        assert_eq!(reader.all_rows().unwrap(), rows);
        assert!(source.usage().read_calls > before.read_calls);
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    }

    #[test]
    fn lazy_metadata_and_extent_reject_before_io_then_release_last_owner() {
        let mut bounded = limits();
        bounded.row_group_rows = 2;
        bounded.payload_page_bytes = 64;
        bounded.max_read_extent_bytes = 128;
        bounded.max_cached_row_group_bytes = 1;
        let rows = vec![PhysicalRow {
            resource_id: ResourceId::parse("lazy-memory").unwrap(),
            commit_seq: CommitSeq(1),
            type_url: "type".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![9; 200],
        }];
        let encoded = SegmentReader::build_sorted(rows.clone(), bounded.clone())
            .unwrap()
            .0;
        let source = Arc::new(CountingSource::new(encoded.clone()));
        let parent = cognivium_common::SharedMemoryBudget::new(1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&bounded, parent.clone()).unwrap();
        let reader = SegmentReader::open_source_region_with_cache(
            source.clone(),
            0..encoded.len() as u64,
            bounded,
            cache.clone(),
        )
        .unwrap();

        let held = parent.reserve(parent.available_bytes()).unwrap();
        let before_metadata = source.usage();
        let error = reader
            .visible_lazy(&ResourceId::parse("lazy-memory").unwrap(), CommitSeq(1))
            .unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(source.usage(), before_metadata);
        assert_eq!(cache.usage().unwrap().lazy_decode_memory_rejections, 1);
        drop(held);

        let lazy = reader
            .visible_lazy(&ResourceId::parse("lazy-memory").unwrap(), CommitSeq(1))
            .unwrap()
            .unwrap();
        let held = parent.reserve(parent.available_bytes()).unwrap();
        let before_payload = source.usage();
        let error = lazy.materialize().unwrap_err();
        assert_eq!(error.code, "COLUMNAR_READ_MEMORY");
        assert_eq!(source.usage(), before_payload);
        assert_eq!(cache.usage().unwrap().lazy_extent_memory_rejections, 1);
        drop(held);

        assert_eq!(lazy.materialize().unwrap(), rows[0]);
        let usage = cache.usage().unwrap();
        assert!(usage.lazy_extent_memory.used > 0);
        assert_eq!(usage.source_buffer_memory.used, 0);
        assert_eq!(usage.lazy_decode_memory.used, 0);
        assert!(parent.usage().used >= usage.lazy_extent_memory.used);
        drop(lazy);
        assert_eq!(cache.usage().unwrap().lazy_extent_memory.used, 0);
        assert_eq!(
            parent.usage().used,
            cache.usage().unwrap().directory_page_memory.used
                + cache.usage().unwrap().directory_memory.used
        );
        drop(reader);
        assert_eq!(parent.usage().used, 0);
    }

    #[test]
    fn source_errors_and_oversized_group_fail_before_group_allocation() {
        let cache = RowGroupCachePool::from_limits(&limits()).unwrap();
        assert_eq!(
            SegmentReader::open_source_region_with_cache(
                Arc::new(FailingSource { length: 1_000 }),
                0..1_000,
                limits(),
                cache.clone(),
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
        assert!(cache.usage().unwrap().source_buffer_memory.peak > 0);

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
        narrow.max_column_bytes = 100;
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
        let crc = cognivium_common::checksum::hash(&feature[..56]);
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
        assert_eq!(point_usage.groups, 1);
        assert_eq!(point_usage.authority_metadata_entries, 1);
        assert_eq!(point_usage.hits, 0);
        assert_eq!(point_usage.misses, 0);

        assert_eq!(reader.all_rows().unwrap(), rows);
        let populated = reader.cache_usage().unwrap();
        assert_eq!(populated.groups, 1);
        assert_eq!(populated.authority_metadata_entries, 1);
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
            let operation = if seed.is_multiple_of(7) {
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
