//! Real parser/reader handoff regression and explicit performance experiment.
use super::*;
use std::hint::black_box;
use std::time::Instant;

use crate::codec::ParsedSegment;

#[test]
fn empty_reader_clones_keep_zero_directory_heap_and_no_endpoints() {
    for (major, deferred) in [(2, false), (3, false), (3, true)] {
        let fixture = Fixture::new(0, major);
        let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
        let (parsed, usage) = fixture.parse(major, deferred, &cache);
        let reader = fixture.handoff(parsed, usage, major, deferred, cache.clone());
        let clone = reader.clone();
        assert_eq!(reader.groups.heap_capacity_bytes(), 0);
        assert_eq!(clone.resource_range(), None);
        assert!(clone.all_rows().unwrap().is_empty());
        assert_eq!(cache.usage().unwrap().directory_memory.used, 0);
        drop((reader, clone));
        assert_eq!(cache.usage().unwrap().directory_memory.used, 0);
    }
}

struct Fixture {
    source: Arc<dyn ByteSource>,
    limits: ColumnarLimits,
    codecs: Arc<ColumnCodecRegistry>,
    expected: ExpectedSegmentIntegrity,
}

impl Fixture {
    fn new(groups: usize, major: u16) -> Self {
        let limits = ColumnarLimits {
            row_group_rows: 1,
            ..ColumnarLimits::default()
        };
        let rows = (0..groups)
            .map(|i| PhysicalRow {
                resource_id: ResourceId::parse(format!("tenant/知识/共同前缀/{i:08}")).unwrap(),
                commit_seq: CommitSeq(i as u64 + 1),
                type_url: "type.resource".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![42; 16],
            })
            .collect();
        let bytes = if major == 2 {
            crate::codec::encode_v2_fixture(rows, &limits).unwrap()
        } else {
            encode_sorted(rows, &limits).unwrap()
        };
        let expected = ExpectedSegmentIntegrity {
            digest: Digest::blake3(&bytes),
            crc32: cognivium_common::checksum::hash(&bytes),
            row_count: groups,
        };
        Self {
            source: Arc::new(MemoryByteSource::from_vec(bytes)),
            limits,
            codecs: Arc::new(ColumnCodecRegistry::with_builtins()),
            expected,
        }
    }

    fn parse(
        &self,
        major: u16,
        deferred: bool,
        cache: &RowGroupCachePool,
    ) -> (ParsedSegment, format_v3::DeferredParseUsage) {
        let region = 0..self.source.len();
        if deferred {
            return format_v3::parse_source_deferred(
                self.source.as_ref(),
                region,
                &self.limits,
                &self.codecs,
                cache.read_memory(),
                &self.expected,
            )
            .unwrap();
        }
        let parsed = if major == 2 {
            parse_source(
                self.source.as_ref(),
                region,
                &self.limits,
                cache.read_memory(),
            )
        } else {
            format_v3::parse_source(
                self.source.as_ref(),
                region,
                &self.limits,
                &self.codecs,
                cache.read_memory(),
            )
        }
        .unwrap();
        (parsed, format_v3::DeferredParseUsage::default())
    }

    fn handoff(
        &self,
        parsed: ParsedSegment,
        usage: format_v3::DeferredParseUsage,
        major: u16,
        deferred: bool,
        cache: RowGroupCachePool,
    ) -> SegmentReader {
        SegmentReader::from_parsed(
            Arc::clone(&self.source),
            0..self.source.len(),
            self.limits.clone(),
            cache,
            Arc::clone(&self.codecs),
            parsed,
            major,
            if deferred {
                SegmentIntegrityState::DeferredPayload
            } else {
                SegmentIntegrityState::FullyVerified
            },
            usage,
        )
        .unwrap()
    }
}

#[test]
fn directory_and_key_admission_follows_actual_shared_owners() {
    for (major, deferred) in [(2, false), (3, false), (3, true)] {
        let fixture = Fixture::new(257, major);
        let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
        let (parsed, usage) = fixture.parse(major, deferred, &cache);
        let charged = cache.read_memory().usage().directory.used;
        assert!(
            charged >= 257 * size_of::<GroupMetadata>(),
            "actual array and key allocations must be admitted: major={major}, deferred={deferred}, charged={charged}"
        );
        assert_eq!(cache.read_memory().usage().directory_scratch.used, 0);
        let reader = fixture.handoff(parsed, usage, major, deferred, cache.clone());
        let clone = reader.clone();
        let cursor = reader.cursor();
        let key = reader.groups[0].fences.clone();
        assert!(cache.read_memory().usage().directory.used > 0);
        drop(reader);
        drop(clone);
        assert!(cache.read_memory().usage().directory.used > 0);
        drop(cursor);
        assert!(
            cache.read_memory().usage().directory.used > 0,
            "independent key still pins its original block"
        );
        drop(key);
        assert_eq!(cache.read_memory().usage().directory.used, 0);
    }
}

#[test]
fn directory_handoff_reuses_validated_group_allocation() {
    for (major, deferred) in [(2, false), (3, false), (3, true)] {
        let fixture = Fixture::new(257, major);
        let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
        let (parsed, usage) = fixture.parse(major, deferred, &cache);
        assert_eq!(parsed.groups.capacity(), parsed.groups.len());
        let original = parsed.groups.as_ptr();
        let reader = fixture.handoff(parsed, usage, major, deferred, cache);
        assert_eq!(
            reader.groups.as_ptr(),
            original,
            "major={major} deferred={deferred}"
        );
        assert_eq!(reader.row_count(), 257);
        assert_eq!(reader.groups.len(), 257);
        for i in [0, 128, 256] {
            let id = ResourceId::parse(format!("tenant/知识/共同前缀/{i:08}")).unwrap();
            assert_eq!(
                reader
                    .visible(&id, CommitSeq(257))
                    .unwrap()
                    .unwrap()
                    .resource_id,
                id
            );
        }
    }
}

#[test]
fn directory_owner_survives_reader_and_cursor_clones_until_last_drop() {
    let fixture = Fixture::new(9, 3);
    let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
    let (parsed, usage) = fixture.parse(3, true, &cache);
    let reader = fixture.handoff(parsed, usage, 3, true, cache.clone());
    let weak = Arc::downgrade(reader.groups.owner_for_test());
    let cloned = reader.clone();
    assert!(Arc::ptr_eq(
        reader.groups.owner_for_test(),
        cloned.groups.owner_for_test()
    ));
    let mut cursor = reader.cursor();
    drop(reader);
    drop(cloned);
    assert!(weak.upgrade().is_some());
    assert_eq!(cache.usage().unwrap().registered_segments, 1);
    let mut count = 0;
    while cursor.next_row().unwrap().is_some() {
        count += 1;
    }
    assert_eq!(count, 9);
    drop(cursor);
    assert!(weak.upgrade().is_none());
    assert_eq!(cache.usage().unwrap().registered_segments, 0);
}

#[test]
fn directory_handoff_handles_empty_and_spare_capacity() {
    for count in [0, 4] {
        let fixture = Fixture::new(count, 3);
        let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
        let (mut parsed, usage) = fixture.parse(3, true, &cache);
        parsed.groups.reserve_for_test(4096).unwrap();
        let expected = parsed.groups.to_vec();
        let reader = fixture.handoff(parsed, usage, 3, true, cache);
        assert_eq!(&reader.groups[..], &expected);
        assert_eq!(reader.row_count(), count);
        assert_eq!(reader.cursor().next_row().unwrap().is_some(), count != 0);
    }
}

#[test]
#[ignore = "explicit fixed-sample directory handoff performance experiment"]
fn directory_handoff_performance() {
    const SAMPLES: usize = 30;
    for count in [0, 4, 1024, 16384] {
        let fixture = Fixture::new(count, 3);
        let id = ResourceId::parse("tenant/知识/共同前缀/00000002").unwrap();
        for sample in 0..SAMPLES {
            let cache = RowGroupCachePool::from_limits(&fixture.limits).unwrap();
            let start = Instant::now();
            let (parsed, usage) = fixture.parse(3, true, &cache);
            let parse_ns = start.elapsed().as_nanos();
            let original = parsed.groups.as_ptr();
            let capacity = parsed.groups.capacity();
            let start = Instant::now();
            let reader = fixture.handoff(parsed, usage, 3, true, cache);
            let handoff_ns = start.elapsed().as_nanos();
            let start = Instant::now();
            for _ in 0..4096 {
                black_box(reader.candidate_groups(black_box(&id)));
            }
            let query_ns = start.elapsed().as_nanos();
            println!(
                "DIRECTORY_SAMPLE {}",
                serde_json::json!({
                    "groups": count, "sample": sample,
                    "input_digest": fixture.expected.digest,
                    "group_size": size_of::<GroupMetadata>(),
                    "group_array_payload_bytes": count * size_of::<GroupMetadata>(),
                    "parsed_capacity": capacity,
                    "array_reused": count == 0 || reader.groups.as_ptr() == original,
                    "parse_ns": parse_ns, "handoff_ns": handoff_ns,
                    "query_ns": query_ns,
                    "physical_hdd_claim": false,
                })
            );
        }
    }
}
