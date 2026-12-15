use super::*;
use cognivium_common::SharedMemoryBudget;

#[derive(Debug)]
struct ScanSource {
    data: MemoryByteSource,
    calls: AtomicU64,
    bytes: AtomicU64,
    fail_at: AtomicU64,
}

impl ByteSource for ScanSource {
    fn len(&self) -> u64 {
        self.data.len()
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(buffer.len() as u64, Ordering::Relaxed);
        if self.fail_at.load(Ordering::Relaxed) == offset {
            return Err(std::io::Error::other("scan read fault"));
        }
        self.data.read_exact_at(offset, buffer)
    }
}

fn history() -> Vec<PhysicalRow> {
    (1..=8)
        .map(|seq| {
            let deleted = seq == 5;
            PhysicalRow {
                resource_id: ResourceId::parse(if seq <= 5 { "a" } else { "中文" }).unwrap(),
                commit_seq: CommitSeq(seq),
                type_url: "scan".into(),
                schema_version: 1,
                operation: if deleted {
                    RowOperation::Delete
                } else {
                    RowOperation::Put
                },
                payload: if deleted {
                    vec![]
                } else {
                    vec![seq as u8; 100]
                },
            }
        })
        .collect()
}

fn scan_reader(
    rows: &[PhysicalRow],
    legacy: bool,
    capacity: usize,
    parent: SharedMemoryBudget,
) -> (SegmentReader, Arc<ScanSource>) {
    let limits = ColumnarLimits {
        row_group_rows: 2,
        max_cached_row_groups: capacity,
        ..ColumnarLimits::default()
    };
    let bytes = if legacy {
        crate::codec::encode_v2_fixture(rows.to_vec(), &limits).unwrap()
    } else {
        encode(rows.to_vec(), &limits).unwrap()
    };
    let source = Arc::new(ScanSource {
        data: MemoryByteSource::from_vec(bytes),
        calls: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
        fail_at: AtomicU64::new(u64::MAX),
    });
    let cache = RowGroupCachePool::from_limits_with_memory(&limits, parent).unwrap();
    let reader = SegmentReader::open_source_region_with_cache(
        source.clone(),
        0..source.len(),
        limits,
        cache,
    )
    .unwrap();
    source.calls.store(0, Ordering::Relaxed);
    (reader, source)
}

#[test]
fn scan_groups_preserve_ownership_order_and_retry() {
    let parent = SharedMemoryBudget::new(1024 * 1024 * 1024);
    let rows = history();
    for legacy in [true, false] {
        let (empty, source) = scan_reader(&[], legacy, 1, parent.clone());
        let before = empty.cache_usage().unwrap();
        assert_eq!(empty.all_rows().unwrap().capacity(), 0);
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        assert_eq!(empty.cache_usage().unwrap(), before);
        drop(empty);
        assert_eq!(parent.usage().used, 0);

        for capacity in [4, 1] {
            let cached = capacity == 4;
            let (reader, source) = scan_reader(&rows, legacy, capacity, parent.clone());
            assert_eq!(reader.cache_can_hold_all(), cached);
            let mut first = reader.all_rows().unwrap();
            assert_eq!(first, rows);
            first[0].payload.clear();
            assert_eq!(reader.all_rows().unwrap(), rows);
            assert_eq!(
                reader.visible_rows(CommitSeq(8)).unwrap(),
                [rows[4].clone(), rows[7].clone()]
            );
            let usage = reader.cache_usage().unwrap();
            assert_eq!(usage.hits, if cached { 8 } else { 0 });
            assert_eq!(usage.misses, if cached { 4 } else { 0 });
            assert_eq!(usage.transient_loads, if cached { 0 } else { 12 });
            assert_eq!(usage.transient_memory_used_bytes, 0);
            assert_eq!(usage.pinned_groups, 0);
            assert_eq!(
                source.calls.load(Ordering::Relaxed),
                if cached { 4 } else { 12 }
            );

            let mut cursor = reader.cursor();
            assert_eq!(cursor.next_row().unwrap().as_ref(), Some(&rows[0]));
            let held = reader.cache_usage().unwrap();
            assert_eq!(held.pinned_groups, usize::from(cached));
            assert_eq!(held.transient_memory_used_bytes > 0, !cached);
            drop(cursor);
            let released = reader.cache_usage().unwrap();
            assert_eq!(released.transient_memory_used_bytes, 0);
            assert_eq!(released.pinned_groups, 0);
            if !cached {
                let used = parent.usage().used;
                source
                    .fail_at
                    .store(reader.groups[3].offset as u64, Ordering::Relaxed);
                let error = reader.all_rows().unwrap_err();
                assert!(error.message.contains("scan read fault"));
                let failed = reader.cache_usage().unwrap();
                assert_eq!(failed.loader_failures, 1);
                assert_eq!(failed.transient_memory_used_bytes, 0);
                assert_eq!(failed.source_buffer_memory.used, 0);
                assert_eq!(parent.usage().used, used);
                source.fail_at.store(u64::MAX, Ordering::Relaxed);
                assert_eq!(reader.all_rows().unwrap(), rows);
                assert_eq!(reader.cache_usage().unwrap().transient_loads, 21);
                assert_eq!(source.calls.load(Ordering::Relaxed), 21);
            }
            drop(reader);
            assert_eq!(parent.usage().used, 0);
        }
    }
}

fn changing_history() -> Vec<PhysicalRow> {
    let mut rows = history();
    rows[2].type_url = "other".into();
    rows[6].type_url = "other".into();
    let mut recreated = rows[0].clone();
    recreated.commit_seq = CommitSeq(8);
    recreated.type_url = "other".into();
    let mut next = rows[0].clone();
    next.resource_id = ResourceId::parse("aa").unwrap();
    // The commit sequence drops at a key boundary. Groups are ordered by key.
    rows.splice(5..5, [recreated, next]);
    rows
}

fn verify_snapshot(
    reader: &SegmentReader,
    source: &ScanSource,
    rows: &[PhysicalRow],
    snapshot: CommitSeq,
) {
    let mut oracle = std::collections::BTreeMap::new();
    for row in rows.iter().filter(|row| row.commit_seq <= snapshot) {
        oracle.insert(&row.resource_id, row);
    }
    let cached = reader.cache_can_hold_all();
    let mut loads = 0;
    let mut bytes = 0;
    for group in reader.groups.iter().filter(|g| g.min_commit <= snapshot) {
        loads += 1;
        bytes += group.length as u64;
    }
    for filter in [None, Some("scan"), Some("other"), Some("absent")] {
        let expected: Vec<_> = oracle
            .values()
            .copied()
            .filter(|row| {
                filter.is_none_or(|t| row.operation == RowOperation::Put && row.type_url == t)
            })
            .cloned()
            .collect();
        let before = reader.cache_usage().unwrap();
        source.calls.store(0, Ordering::Relaxed);
        source.bytes.store(0, Ordering::Relaxed);
        let actual = match filter {
            Some(t) => reader.visible_puts_of_type(t, snapshot),
            None => reader.visible_rows(snapshot),
        }
        .unwrap();
        assert_eq!(actual, expected, "snapshot={snapshot:?} filter={filter:?}");
        let after = reader.cache_usage().unwrap();
        assert_eq!(after.misses, before.misses);
        assert_eq!(after.hits - before.hits, if cached { loads } else { 0 });
        assert_eq!(
            after.transient_loads - before.transient_loads,
            if cached { 0 } else { loads }
        );
        assert_eq!(
            source.calls.load(Ordering::Relaxed),
            if cached { 0 } else { loads }
        );
        assert_eq!(
            source.bytes.load(Ordering::Relaxed),
            if cached { 0 } else { bytes }
        );
        assert_eq!(after.transient_memory_used_bytes, 0);
        assert_eq!(after.pinned_groups, 0);
    }
}

#[test]
fn visible_scan_matches_ordered_map_before_and_after_type_changes() {
    let rows = changing_history();
    let parent = SharedMemoryBudget::new(1024 * 1024 * 1024);
    for (legacy, deferred) in [(true, false), (false, false), (false, true)] {
        for capacity in [1, 5] {
            let (mut reader, source) = scan_reader(&rows, legacy, capacity, parent.clone());
            if deferred {
                let proof = ExpectedSegmentIntegrity {
                    digest: reader.file_digest.clone(),
                    crc32: reader.file_crc32,
                    row_count: rows.len(),
                };
                let limits = reader.limits.clone();
                drop(reader);
                let cache =
                    RowGroupCachePool::from_limits_with_memory(&limits, parent.clone()).unwrap();
                reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                    source.clone(),
                    0..source.len(),
                    limits,
                    cache,
                    Arc::new(ColumnCodecRegistry::with_builtins()),
                    proof,
                )
                .unwrap();
                assert_eq!(
                    reader.integrity_state(),
                    SegmentIntegrityState::DeferredPayload
                );
            }
            assert_eq!(reader.cache_can_hold_all(), capacity == 5);
            assert_eq!(reader.all_rows().unwrap(), rows);
            for seq in (0..=9).chain([u64::MAX]) {
                verify_snapshot(&reader, &source, &rows, CommitSeq(seq));
            }
            if capacity == 1 {
                source.fail_at.store(
                    reader.groups.last().unwrap().offset as u64,
                    Ordering::Relaxed,
                );
                let err = reader
                    .visible_puts_of_type("absent", CommitSeq(8))
                    .unwrap_err();
                assert!(err.message.contains("scan read fault"));
                assert_eq!(reader.cache_usage().unwrap().transient_memory_used_bytes, 0);
                source.fail_at.store(u64::MAX, Ordering::Relaxed);
                verify_snapshot(&reader, &source, &rows, CommitSeq(8));
            }
            drop(reader);
            assert_eq!(parent.usage().used, 0);
        }
    }
}
