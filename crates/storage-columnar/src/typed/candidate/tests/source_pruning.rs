use std::sync::atomic::AtomicU64;

use cognivium_common::Digest;

use super::*;
use crate::ExpectedSegmentIntegrity;

#[derive(Debug)]
struct MeteredSource {
    bytes: Vec<u8>,
    calls: AtomicU64,
    requested: AtomicU64,
    corrupt_reads: AtomicBool,
}

impl MeteredSource {
    fn take(&self) -> (u64, u64) {
        (
            self.calls.swap(0, Ordering::Relaxed),
            self.requested.swap(0, Ordering::Relaxed),
        )
    }
}

impl ByteSource for MeteredSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.requested
            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
        let start = usize::try_from(offset).unwrap();
        buffer.copy_from_slice(&self.bytes[start..start + buffer.len()]);
        if self.corrupt_reads.load(Ordering::Relaxed)
            && let Some(first) = buffer.first_mut()
        {
            *first ^= 1;
        }
        Ok(())
    }
}

fn fixture(
    rows: Vec<PhysicalRow>,
    group_rows: usize,
    deferred: bool,
) -> (SegmentReader, Arc<MeteredSource>, TypedPredicateScanRequest) {
    let mut registry = codecs();
    let schemas = Arc::get_mut(&mut registry).unwrap().typed_projections_mut();
    let fields = schemas.schema(802, 1).unwrap().fields.clone();
    for (id, name, version) in [(803, "candidate.other", 1), (804, "candidate.typed", 2)] {
        schemas
            .register_schema(
                TypedProjectionSchema::new(
                    id,
                    1,
                    3,
                    TypedProjectorKey::new(801, 1),
                    name,
                    version,
                    version,
                    fields.clone(),
                )
                .unwrap(),
            )
            .unwrap();
    }
    let limits = ColumnarLimits {
        row_group_rows: group_rows,
        ..ColumnarLimits::default()
    };
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(limits.clone(), registry.clone()).unwrap();
    let row_count = rows.len();
    for physical in rows {
        encoder.push(physical).unwrap();
    }
    let (bytes, _) = encoder.finish().unwrap();
    let source = Arc::new(MeteredSource {
        bytes,
        calls: AtomicU64::new(0),
        requested: AtomicU64::new(0),
        corrupt_reads: AtomicBool::new(false),
    });
    let cache = RowGroupCachePool::from_limits(&limits).unwrap();
    let scan = request(&registry, row_count);
    let reader = if deferred {
        let expected = ExpectedSegmentIntegrity {
            digest: Digest::blake3(&source.bytes),
            crc32: cognivium_common::checksum::hash(&source.bytes),
            row_count,
        };
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..source.len(),
            limits,
            cache,
            registry,
            expected,
        )
    } else {
        SegmentReader::open_source_region_with_cache_and_codecs(
            source.clone(),
            0..source.len(),
            limits,
            cache,
            registry,
        )
    }
    .unwrap();
    assert!(source.take().0 > 0);
    (reader, source, scan)
}

fn assert_excluded(receipt: TypedPhysicalCandidateReceipt) {
    assert_eq!(receipt.predicate.groups_considered, 16);
    assert_eq!(receipt.predicate.groups_requiring_fallback, 16);
    assert_eq!(receipt.predicate.groups_pruned_by_statistics, 0);
    assert_eq!(receipt.predicate.statistics_read_calls, 0);
    assert_eq!(receipt.predicate.value, Default::default());
    assert_eq!(receipt.summary_pruned_groups, 16);
    assert_eq!(receipt.summary_pruned_rows, 32);
    assert_eq!(receipt.schema_pruned_rows, 32);
    assert_eq!(receipt.physical_candidates, 0);
    assert_eq!(receipt.authority.lazy.metadata_read_calls, 0);
}

#[test]
fn registered_other_type_and_version_skip_projection_io_on_all_candidate_paths() {
    for deferred in [false, true] {
        let rows = (0..32)
            .map(|i| {
                let id = format!("id-{i:02}");
                if i < 16 {
                    row(&id, 1, "candidate.other", 32)
                } else {
                    PhysicalRow {
                        schema_version: 2,
                        ..row(&id, 1, "candidate.typed", 32)
                    }
                }
            })
            .collect();
        let (reader, source, mut scan) = fixture(rows, 2, deferred);
        scan.max_candidate_rows = 1;
        let baseline = reader.scan_typed_physical_predicate(&scan).unwrap();
        let (_, before) =
            visit_typed_candidates(&reader, &scan, baseline, |_, _| unreachable!()).unwrap();
        let (calls, bytes) = source.take();
        let stats = before.predicate.statistics_read_bytes;
        let pack = before.predicate.value.pack_read_bytes;
        assert_eq!(before.summary_pruned_groups, 16);
        assert_eq!(before.physical_candidates, 0);
        assert_eq!(before.authority.lazy.metadata_read_calls, 0);
        assert_eq!(before.predicate.statistics_read_calls, 16);
        assert_eq!(before.predicate.value.pack_read_calls, 16);
        assert!(stats > 0 && pack > 0);
        assert_eq!((calls, bytes), (32, stats + pack));

        let result = reader.scan_typed_physical_candidates(&scan).unwrap();
        assert!(result.resource_ids.is_empty());
        assert_excluded(result.receipt);
        assert_eq!(result.receipt.predicate.maximum_candidate_admitted_bytes, 4);
        drop(result);
        let visited = reader
            .visit_typed_physical_candidates(&scan, &mut |_, _| unreachable!())
            .unwrap();
        assert_excluded(visited);
        let observer = ReadOperationObserver::new();
        let page = reader
            .visit_typed_physical_candidates_after_observed(
                &scan,
                None,
                &observer,
                &mut |_, _| unreachable!(),
            )
            .unwrap();
        assert!(page.exhausted);
        assert_excluded(page.candidate);
        assert_eq!(observer.receipt().source_calls, 0);
        let (after_calls, after_bytes) = source.take();
        assert_eq!((after_calls, after_bytes), (0, 0));
        assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
        let mode = if deferred { "deferred" } else { "full" };
        eprintln!(
            "F3 {mode} groups=16 rows=32 baseline_calls={calls} baseline_bytes={bytes} statistics_bytes={stats} pack_bytes={pack} after_calls={after_calls} after_bytes={after_bytes}"
        );
    }
}

#[test]
fn mixed_groups_keep_typed_matches_and_fallback_tombstones_after_cursor() {
    let rows = vec![
        row("a", 1, "candidate.other", 32),
        row("b", 1, "candidate.other", 32),
        row("c", 1, "candidate.other", 32),
        PhysicalRow {
            operation: RowOperation::Delete,
            ..row("d", 1, "candidate.typed", 0)
        },
        row("e", 1, "candidate.typed", 12),
        row("f", 1, "candidate.other", 32),
    ];
    let (reader, _, mut scan) = fixture(rows, 2, true);
    let expected = [
        ("d".to_owned(), PhysicalCandidateKind::Fallback),
        ("e".to_owned(), PhysicalCandidateKind::TypedMatch),
    ];
    let mut baseline = Vec::new();
    let raw = reader.scan_typed_physical_predicate(&scan).unwrap();
    let (_, before) = visit_typed_candidates(&reader, &scan, raw, |id, kind| {
        baseline.push((id.as_str().to_owned(), kind));
        Ok(())
    })
    .unwrap();
    assert_eq!(baseline, expected);
    let result = reader.scan_typed_physical_candidates(&scan).unwrap();
    assert_eq!(
        result
            .resource_ids
            .iter()
            .map(ResourceId::as_str)
            .collect::<Vec<_>>(),
        ["d", "e"]
    );
    assert_eq!(result.receipt.summary_pruned_groups, 1);
    assert_eq!(
        result.receipt.predicate.statistics_read_calls + 1,
        before.predicate.statistics_read_calls
    );
    assert_eq!(
        result.receipt.predicate.value.pack_read_calls + 1,
        before.predicate.value.pack_read_calls
    );
    drop(result);
    let mut visited = Vec::new();
    let page = reader
        .visit_typed_physical_candidates_after(
            &scan,
            Some(&ResourceId::parse("b").unwrap()),
            &mut |id, kind| {
                visited.push((id.as_str().to_owned(), kind));
                Ok(CandidateVisitControl::Continue)
            },
        )
        .unwrap();
    assert_eq!(page.cursor_skipped_groups, 1);
    assert_eq!(page.candidate.summary_pruned_groups, 0);
    assert_eq!(visited, expected);
    scan.max_candidate_rows = 2;
    assert!(reader.scan_typed_physical_candidates(&scan).is_err());
    assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
}

#[test]
fn unavailable_summary_keeps_registered_target_in_large_mixed_group() {
    let mut rows: Vec<_> = (0..=crate::source_schema_summary::MAX_SOURCE_SCHEMA_SUMMARY_TYPES)
        .map(|i| row(&format!("id-{i:02}"), 1, &format!("other-{i:02}"), 8))
        .collect();
    rows.push(row("target", 1, "candidate.typed", 10));
    let (reader, source, scan) = fixture(rows, 64, false);
    assert!(!reader.groups[0].source_schema_summary.is_available());
    let result = reader.scan_typed_physical_candidates(&scan).unwrap();
    assert_eq!(result.resource_ids, [ResourceId::parse("target").unwrap()]);
    assert_eq!(result.receipt.summary_pruned_groups, 0);
    assert_eq!(result.receipt.predicate.statistics_read_calls, 1);
    assert!(source.take().0 > 0);
}

#[test]
fn proof_does_not_bypass_validation_deadline_or_direct_corruption_detection() {
    let (reader, source, scan) = fixture(vec![row("a", 1, "candidate.other", 32)], 1, true);
    let mut forged = scan.clone();
    forged.selection.schema_digest[0] ^= 1;
    assert_eq!(
        reader
            .scan_typed_physical_candidates(&forged)
            .unwrap_err()
            .code,
        "INVALID_TYPED_PROJECTION"
    );
    let expired = scan
        .clone()
        .with_deadline(Some(Deadline::after(Duration::ZERO)));
    assert_eq!(
        reader
            .scan_typed_physical_candidates(&expired)
            .unwrap_err()
            .code,
        "DEADLINE_EXCEEDED"
    );
    let mut excessive = scan.clone();
    excessive.max_candidate_rows = usize::MAX;
    assert_eq!(
        reader
            .scan_typed_physical_candidates(&excessive)
            .unwrap_err()
            .code,
        "TYPED_PREDICATE_LIMIT"
    );
    source.corrupt_reads.store(true, Ordering::Relaxed);
    assert!(
        reader
            .scan_typed_physical_candidates(&scan)
            .unwrap()
            .resource_ids
            .is_empty()
    );
    assert_eq!(source.take(), (0, 0));
    assert!(reader.scan_typed_physical_predicate(&scan).is_err());
    assert!(source.take().0 > 0);
    let mut other = scan;
    other.selection = TypedColumnSelection::from_schema(
        reader
            .codec_registry
            .typed_projections()
            .schema(803, 1)
            .unwrap(),
        1,
    )
    .unwrap();
    assert!(reader.scan_typed_physical_candidates(&other).is_err());
    assert!(source.take().0 > 0);
    assert_eq!(reader.cache_usage().unwrap().lazy_decode_memory.used, 0);
}
