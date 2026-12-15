//! Capacity-based directory diagnostics, actual parser contract and opt-in A/B.
use super::*;
use crate::PayloadCompression;
use std::collections::BTreeMap;
use std::hint::black_box;
use std::time::Instant;

trait StorageProbe {
    fn storage_id(&self) -> usize;
    fn allocation_bytes(&self) -> usize;
}
impl StorageProbe for String {
    fn storage_id(&self) -> usize {
        self.as_ptr() as usize
    }
    fn allocation_bytes(&self) -> usize {
        self.capacity()
    }
}
impl StorageProbe for crate::fence_directory::FenceKey<'_> {
    fn storage_id(&self) -> usize {
        self.storage_id()
    }
    fn allocation_bytes(&self) -> usize {
        self.allocation_bytes()
    }
}

fn cost(reader: &SegmentReader) -> serde_json::Value {
    let mut keys = BTreeMap::new();
    let mut layouts = BTreeMap::new();
    let mut other = 0;
    for group in reader.groups.iter() {
        for key in [group.min_id(), group.max_id()] {
            keys.insert(
                StorageProbe::storage_id(&key),
                StorageProbe::allocation_bytes(&key),
            );
        }
        other += group
            .homogeneous_put_type
            .as_ref()
            .map_or(0, |hint| hint.len());
        other += group.source_schema_summary.heap_capacity_bytes();
        if let GroupStorage::V3(layout) = &group.storage {
            layouts
                .entry(layout.as_ref() as *const _ as usize)
                .or_insert(
                    size_of_val(layout.as_ref())
                        + size_of_val(layout.columns.as_ref())
                        + layout.payload_pages.heap_capacity_bytes(),
                );
        }
    }
    let array = reader.groups.heap_capacity_bytes();
    let key_bytes = keys.values().sum::<usize>();
    let total = array + key_bytes + layouts.values().sum::<usize>() + other;
    serde_json::json!({"array":array,"key_buffers":keys.len(),"key_storage":key_bytes,
        "other":other,"layout_storage":layouts.values().sum::<usize>(),
        "total_capacity_bytes":total,"allocator_rss_claim":false})
}

fn rows(count: usize, mode: usize) -> Vec<PhysicalRow> {
    (0..count)
        .map(|i| {
            let id = match mode {
                0 => format!("key/{i:08}"),
                1 => format!("tenant/知识/{}/{i:08}", "长公共前缀".repeat(18)),
                _ => {
                    let mut state = (i as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
                    let mut key = String::new();
                    for _ in 0..48 {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        key.push((b'a' + (state % 26) as u8) as char);
                    }
                    key
                }
            };
            PhysicalRow {
                resource_id: ResourceId::parse(id).unwrap(),
                commit_seq: CommitSeq(i as u64 + 1),
                type_url: "type.fence".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![42; 16],
            }
        })
        .collect()
}

fn configured() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 1,
        ..ColumnarLimits::default()
    }
}

#[test]
fn parsed_directory_has_bounded_fence_storage() {
    let (bytes, reader) = SegmentReader::build(rows(257, 1), configured()).unwrap();
    let usage = cost(&reader);
    assert!(usage["key_buffers"].as_u64().unwrap() <= 3, "{usage}");
    assert_eq!(reader.all_rows().unwrap().len(), 257);
    reader.verify().unwrap();
    assert_eq!(reader.file_digest(), &Digest::blake3(&bytes));
}

#[test]
fn all_materialized_directory_children_are_paid_and_parse_scratch_releases() {
    for (major, deferred) in [(2, false), (3, false), (3, true)] {
        let values = rows(257, 1);
        let configured = configured();
        let bytes = if major == 2 {
            crate::codec::encode_v2_fixture(values, &configured).unwrap()
        } else {
            encode_sorted(values, &configured).unwrap()
        };
        let expected = ExpectedSegmentIntegrity {
            digest: Digest::blake3(&bytes),
            crc32: cognivium_common::checksum::hash(&bytes),
            row_count: 257,
        };
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        let source = Arc::new(MemoryByteSource::from_vec(bytes));
        let length = source.len();
        let reader = if deferred {
            SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                source,
                0..length,
                configured,
                cache.clone(),
                Arc::new(ColumnCodecRegistry::with_builtins()),
                expected,
            )
        } else {
            SegmentReader::open_source_region_with_cache(
                source,
                0..length,
                configured,
                cache.clone(),
            )
        }
        .unwrap();
        let actual = cost(&reader)["total_capacity_bytes"].as_u64().unwrap() as usize;
        let usage = cache.usage().unwrap();
        let paid = usage.directory_memory.used + usage.directory_page_memory.used;
        assert!(
            paid >= actual,
            "materialized children must remain paid: major={major} deferred={deferred} actual={actual} paid={paid}"
        );
        assert!(
            usage.lazy_decode_memory.peak > 0,
            "authority decode must have prior scratch admission"
        );
        assert_eq!(usage.lazy_decode_memory.used, 0);
        assert_eq!(usage.directory_scratch_memory.used, 0);
        drop(reader);
        assert_eq!(cache.usage().unwrap().directory_memory.used, 0);
        assert_eq!(cache.usage().unwrap().directory_page_memory.used, 0);
    }
}

#[test]
fn full_row_queries_preserve_oracle_without_rebuilding_directory_pages() {
    for (major, minor) in [(2, 0), (3, 0), (3, 1)] {
        for compression in [
            PayloadCompression::Raw,
            PayloadCompression::AdaptiveLz4Fast,
            PayloadCompression::AdaptiveZstdLevel1,
        ] {
            let mut configured = configured();
            configured.row_group_rows = 2;
            configured.payload_page_bytes = 1024;
            configured.payload_compression = compression;
            configured.max_cached_row_group_bytes = 1;
            let mut values = rows(6, 0);
            for row in &mut values {
                row.payload.resize(4096, 42);
            }
            let bytes = if major == 2 {
                crate::codec::encode_v2_fixture(values.clone(), &configured).unwrap()
            } else {
                let bytes = encode_sorted(values.clone(), &configured).unwrap();
                if minor == 0 {
                    crate::format_v3::downgrade_to_minor0_fixture(bytes).unwrap()
                } else {
                    bytes
                }
            };
            let reader = SegmentReader::open(bytes, configured).unwrap();
            let before = reader.cache_usage().unwrap();
            assert_eq!(reader.all_rows().unwrap(), values);
            let after = reader.cache_usage().unwrap();
            assert_eq!(
                after.directory_page_memory.peak, before.directory_page_memory.peak,
                "row-only decode must not allocate another page directory"
            );
            assert_eq!(after.directory_memory.used, before.directory_memory.used);
            assert_eq!(
                after.directory_page_memory.used,
                before.directory_page_memory.used
            );
            assert_eq!(after.lazy_decode_memory.used, 0);
        }
    }
}

#[test]
fn pooled_directory_preserves_cross_block_versions_and_full_borrowed_endpoints() {
    let ids = (0..3)
        .map(|i| ResourceId::parse(format!("tenant/{}/{i}", "文".repeat(1300))).unwrap())
        .collect::<Vec<_>>();
    let values = ids
        .iter()
        .flat_map(|id| {
            (1..=130).map(move |seq| PhysicalRow {
                resource_id: id.clone(),
                commit_seq: CommitSeq(seq),
                type_url: "type.history".into(),
                schema_version: 1,
                operation: if seq == 65 || seq == 130 {
                    RowOperation::Delete
                } else {
                    RowOperation::Put
                },
                payload: if seq == 65 || seq == 130 {
                    Vec::new()
                } else {
                    seq.to_le_bytes().to_vec()
                },
            })
        })
        .collect::<Vec<_>>();
    for major in [2, 3] {
        let limits = configured();
        let bytes = if major == 2 {
            crate::codec::encode_v2_fixture(values.clone(), &limits).unwrap()
        } else {
            encode_sorted(values.clone(), &limits).unwrap()
        };
        let reader = SegmentReader::open(bytes, limits).unwrap();
        assert_eq!(
            reader.resource_range(),
            Some((ids[0].as_str(), ids[2].as_str()))
        );
        for id in &ids {
            assert_eq!(reader.candidate_groups(id).len(), 130);
            for snapshot in [0, 1, 64, 65, 66, 129, 130] {
                let expected = values
                    .iter()
                    .filter(|r| r.resource_id == *id && r.commit_seq <= CommitSeq(snapshot))
                    .max_by_key(|r| r.commit_seq)
                    .cloned();
                assert_eq!(reader.visible(id, CommitSeq(snapshot)).unwrap(), expected);
            }
        }
        assert!(
            reader
                .visible(&ResourceId::parse("missing").unwrap(), CommitSeq(130))
                .unwrap()
                .is_none()
        );
        assert_eq!(reader.all_rows().unwrap(), values);
    }
}

#[test]
fn one_group_candidate_shortcut_covers_lower_upper_and_missing_ids() {
    let limits = ColumnarLimits {
        row_group_rows: 4,
        ..ColumnarLimits::default()
    };
    let mut values = rows(2, 0);
    values[0].resource_id = ResourceId::parse("b").unwrap();
    values[1].resource_id = ResourceId::parse("d").unwrap();
    let (_, reader) = SegmentReader::build_sorted(values, limits).unwrap();
    for (id, count) in [("a", 0), ("b", 1), ("c", 1), ("d", 1), ("e", 0)] {
        assert_eq!(
            reader
                .candidate_groups(&ResourceId::parse(id).unwrap())
                .len(),
            count
        );
    }
}

#[test]
fn candidate_search_preserves_gaps_and_repeated_boundary_versions() {
    let prefixes = [String::new(), "知识/长公共前缀/".repeat(20)];
    for (prefix, rows_per_group) in prefixes
        .iter()
        .flat_map(|prefix| [2, 3, 4].map(|rows| (prefix, rows)))
    {
        let mut values = rows(9, 0);
        for (row, suffix) in values
            .iter_mut()
            .zip(["a", "a", "b", "c", "c", "c", "c", "d", "z"])
        {
            row.resource_id = ResourceId::parse(format!("{prefix}{suffix}")).unwrap();
        }
        let limits = ColumnarLimits {
            row_group_rows: rows_per_group,
            ..ColumnarLimits::default()
        };
        for (major, minor) in [(2, 0), (3, 0), (3, 1)] {
            let bytes = if major == 2 {
                crate::codec::encode_v2_fixture(values.clone(), &limits).unwrap()
            } else {
                let bytes = encode_sorted(values.clone(), &limits).unwrap();
                if minor == 0 {
                    crate::format_v3::downgrade_to_minor0_fixture(bytes).unwrap()
                } else {
                    bytes
                }
            };
            let reader = SegmentReader::open(bytes, limits.clone()).unwrap();
            for suffix in ["0", "a", "aa", "b", "bb", "c", "cc", "d", "e", "z", "zz"] {
                let id = ResourceId::parse(format!("{prefix}{suffix}")).unwrap();
                let groups = values
                    .chunks(rows_per_group)
                    .filter(|rows| {
                        rows[0].resource_id <= id && id <= rows.last().unwrap().resource_id
                    })
                    .count();
                assert_eq!(reader.candidate_groups(&id).len(), groups);
                for snapshot in [0, 1, 3, 5, 7, 9] {
                    let expected = values
                        .iter()
                        .filter(|r| r.resource_id == id && r.commit_seq <= CommitSeq(snapshot))
                        .max_by_key(|r| r.commit_seq)
                        .cloned();
                    assert_eq!(reader.visible(&id, CommitSeq(snapshot)).unwrap(), expected);
                }
            }
        }
    }
}

#[test]
#[ignore = "fixed30-sample actual directory capacity and CPU A/B"]
fn pooled_directory_performance() {
    for mode in 0..3 {
        for count in [0, 1, 128, 8192] {
            let (bytes, oracle) = SegmentReader::build(rows(count, mode), configured()).unwrap();
            let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes));
            let expected = ExpectedSegmentIntegrity {
                digest: oracle.file_digest().clone(),
                crc32: oracle.file_crc32(),
                row_count: count,
            };
            let id = oracle
                .resource_range()
                .map(|(lo, _)| ResourceId::parse(lo).unwrap())
                .unwrap_or_else(|| ResourceId::parse("missing").unwrap());
            drop(oracle);
            for sample in 0..30 {
                let limits = configured();
                let cache = RowGroupCachePool::from_limits(&limits).unwrap();
                let start = Instant::now();
                let reader =
                    SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                        source.clone(),
                        0..source.len(),
                        limits,
                        cache,
                        Arc::new(ColumnCodecRegistry::with_builtins()),
                        expected.clone(),
                    )
                    .unwrap();
                let open_ns = start.elapsed().as_nanos();
                let start = Instant::now();
                for _ in 0..65536 {
                    black_box(reader.candidate_groups(black_box(&id)));
                }
                let query_ns = start.elapsed().as_nanos();
                println!(
                    "FENCE_SAMPLE {}",
                    serde_json::json!({"mode":mode,"groups":count,"sample":sample,
                    "input_digest":expected.digest,"group_size":size_of::<GroupMetadata>(),"cost":cost(&reader),
                    "open_ns":open_ns,"query_ns":query_ns,"queries":65536,"physical_hdd_claim":false})
                );
            }
        }
    }
}
