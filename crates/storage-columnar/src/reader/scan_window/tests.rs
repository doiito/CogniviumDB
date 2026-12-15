use super::*;
use cognivium_common::SharedMemoryBudget;
use std::sync::atomic::AtomicBool;

#[derive(Debug)]
struct Probe {
    inner: MemoryByteSource,
    reads: Mutex<Vec<(u64, usize)>>,
    checks: AtomicU64,
    reject: AtomicBool,
    fail: AtomicBool,
    corrupt_at: AtomicU64,
}

impl ByteSource for Probe {
    fn len(&self) -> u64 {
        self.inner.len()
    }

    fn contiguous_scan_limit(&self) -> usize {
        usize::MAX
    }

    fn check_buffered_scan_group(&self) -> std::io::Result<()> {
        self.checks.fetch_add(1, Ordering::Relaxed);
        if self.reject.load(Ordering::Relaxed) {
            return Err(std::io::Error::other(StableError::new(
                "IO_OPERATION_SEALED",
                "sealed",
            )));
        }
        Ok(())
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.reads.lock().unwrap().push((offset, buffer.len()));
        if self.fail.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("scan failed"));
        }
        self.inner.read_exact_at(offset, buffer)?;
        if let Some(i) = self.corrupt_at.load(Ordering::Relaxed).checked_sub(offset)
            && let Ok(i) = usize::try_from(i)
            && let Some(byte) = buffer.get_mut(i)
        {
            *byte ^= 1;
        }
        Ok(())
    }
}

impl Probe {
    fn take(&self) -> Vec<(u64, usize)> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
}

struct Scan {
    parent: SharedMemoryBudget,
    reader: SegmentReader,
    source: Arc<Probe>,
    rows: Vec<PhysicalRow>,
}

impl Scan {
    fn open(legacy: bool, deferred: bool, config: ColumnarLimits) -> Self {
        let rows: Vec<_> = (0..12)
            .map(|id| PhysicalRow {
                resource_id: ResourceId::parse(format!("id-{id:02}")).unwrap(),
                commit_seq: CommitSeq(1),
                type_url: "scan".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![id; 64],
            })
            .collect();
        let data = if legacy {
            crate::codec::encode_v2_fixture(rows.clone(), &config).unwrap()
        } else {
            encode(rows.clone(), &config).unwrap()
        };
        let expected = ExpectedSegmentIntegrity {
            digest: Digest::blake3(&data),
            crc32: cognivium_common::checksum::hash(&data),
            row_count: rows.len(),
        };
        let source = Arc::new(Probe {
            inner: MemoryByteSource::from_vec(data),
            reads: Mutex::default(),
            checks: AtomicU64::default(),
            reject: AtomicBool::default(),
            fail: AtomicBool::default(),
            corrupt_at: AtomicU64::new(u64::MAX),
        });
        let parent = SharedMemoryBudget::new(64 * 1024 * 1024);
        let cache = RowGroupCachePool::from_limits_with_memory(&config, parent.clone()).unwrap();
        let region = 0..source.len();
        let reader = if deferred {
            SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
                source.clone(),
                region,
                config,
                cache,
                Arc::new(ColumnCodecRegistry::with_builtins()),
                expected,
            )
        } else {
            SegmentReader::open_source_region_with_cache(source.clone(), region, config, cache)
        }
        .unwrap();
        source.take();
        Self {
            parent,
            reader,
            source,
            rows,
        }
    }

    fn per_group(&self) -> Vec<(u64, usize)> {
        self.reader
            .groups
            .iter()
            .map(|g| (g.offset as u64, g.length))
            .collect()
    }

    fn verify_release(&self, before: usize) {
        let usage = self.reader.cache_usage().unwrap();
        assert_eq!(usage.transient_memory_used_bytes, 0);
        assert_eq!(usage.source_buffer_memory.used, 0);
        assert_eq!(usage.lazy_decode_memory.used, 0);
        assert_eq!(self.parent.usage().used, before);
    }
}

fn limits() -> ColumnarLimits {
    ColumnarLimits {
        row_group_rows: 1,
        max_cached_row_groups: 1,
        ..ColumnarLimits::default()
    }
}

#[test]
fn tight_parent_reverts_to_individual_reads_and_rejects_before_io() {
    let scan = Scan::open(false, false, limits());
    let reader = &scan.reader;
    let used = scan.parent.usage().used;
    let single = reader
        .groups
        .iter()
        .map(|group| {
            group.length
                + decode_peak(group, &reader.limits, reader.decoded_groups.read_memory()).unwrap()
        })
        .max()
        .unwrap();
    let hold = scan
        .parent
        .reserve(scan.parent.available_bytes() - single)
        .unwrap();
    assert_eq!(reader.all_rows().unwrap(), scan.rows);
    assert_eq!(scan.source.take(), scan.per_group());
    assert_eq!(
        reader
            .cache_usage()
            .unwrap()
            .source_buffer_memory_rejections,
        0
    );
    let all = scan.parent.reserve(single).unwrap();
    assert!(reader.all_rows().is_err());
    assert!(scan.source.take().is_empty());
    drop((hold, all));
    scan.verify_release(used);
    assert_eq!(reader.all_rows().unwrap(), scan.rows);
    assert_eq!(scan.source.take().len(), 1);
    scan.verify_release(used);
}

#[test]
fn buffered_groups_check_operation_integrity_and_release_on_each_failure() {
    for deferred in [false, true] {
        let scan = Scan::open(false, deferred, limits());
        let reader = &scan.reader;
        let source = &scan.source;
        let used = scan.parent.usage().used;
        let end = reader.groups.last().unwrap();
        let range = [(
            reader.groups[0].offset as u64,
            end.offset + end.length - reader.groups[0].offset,
        )];
        source.fail.store(true, Ordering::Relaxed);
        assert!(
            reader
                .all_rows()
                .unwrap_err()
                .message
                .contains("scan failed")
        );
        assert_eq!(source.take(), range);
        scan.verify_release(used);
        source.fail.store(false, Ordering::Relaxed);
        source.reject.store(true, Ordering::Relaxed);
        assert_eq!(reader.all_rows().unwrap_err().code, "IO_OPERATION_SEALED");
        assert_eq!(source.take(), range);
        assert_eq!(source.checks.swap(0, Ordering::Relaxed), 1);
        scan.verify_release(used);
        source.reject.store(false, Ordering::Relaxed);
        source
            .corrupt_at
            .store((end.offset + end.length - 1) as u64, Ordering::Relaxed);
        assert_eq!(reader.all_rows().unwrap_err().code, "COLUMNAR_CORRUPT");
        assert_eq!(source.take(), range);
        assert_eq!(source.checks.swap(0, Ordering::Relaxed), 11);
        scan.verify_release(used);
        source.corrupt_at.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(reader.all_rows().unwrap(), scan.rows);
        assert_eq!(source.take(), range);
        assert_eq!(source.checks.load(Ordering::Relaxed), 11);
        assert_eq!(reader.cache_usage().unwrap().loader_failures, 3);
        scan.verify_release(used);
    }
}

#[test]
fn cache_legacy_and_extended_columns_keep_individual_reads() {
    let filtered = ColumnarLimits {
        point_filter: crate::PointFilterPolicy::blocked_bloom12(),
        ..limits()
    };
    let cached = ColumnarLimits {
        max_cached_row_groups: 12,
        ..limits()
    };
    for (legacy, config) in [(true, limits()), (false, filtered), (false, cached)] {
        let scan = Scan::open(legacy, false, config);
        assert_eq!(scan.reader.all_rows().unwrap(), scan.rows);
        assert_eq!(scan.source.take(), scan.per_group());
        if scan.reader.cache_can_hold_all() {
            assert_eq!(scan.reader.all_rows().unwrap(), scan.rows);
            assert!(scan.source.take().is_empty());
        }
    }
}

#[test]
fn windows_respect_columnar_extent_and_do_not_read_past_a_gap() {
    let config = ColumnarLimits {
        payload_page_bytes: 4096,
        max_read_extent_bytes: 4096,
        ..limits()
    };
    let scan = Scan::open(false, false, config);
    let reader = &scan.reader;
    assert_eq!(reader.all_rows().unwrap(), scan.rows);
    let reads = scan.source.take();
    assert!(reads.len() > 1 && reads.len() < 12);
    assert!(reads.iter().all(|(_, bytes)| *bytes <= 4096));
    assert_eq!(
        reads.iter().map(|(_, n)| n).sum::<usize>(),
        reader.groups.iter().map(|g| g.length).sum::<usize>()
    );
    let mut groups = reader.groups[..3].to_vec();
    groups[1].offset += 1;
    assert!(reader.scan_window(&groups, 4096).is_none());
    groups[0].offset = usize::MAX;
    assert!(reader.scan_window(&groups, 4096).is_none());
}
