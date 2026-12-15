//! ADR0907: layout experiment only; no new persistent format or production path.
use super::*;
use cognivium_common::SharedMemoryBudget;

mod mapping;
mod source;
use mapping::Plan;
use source::TransposedSource;

fn mapped_open(
    source: Arc<TransposedSource>,
    limits: ColumnarLimits,
    proof: ExpectedSegmentIntegrity,
) -> Result<SegmentReader> {
    let result = (|| {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..source.len(),
            limits.clone(),
            RowGroupCachePool::from_limits(&limits)?,
            Arc::new(ColumnCodecRegistry::with_builtins()),
            proof,
        )
    })();
    // Both success and parser failure must retire the test opening window.
    source.retire_open_window();
    result
}

fn observed_plan(bytes: &[u8], values: usize, configured: &ColumnarLimits) -> Plan {
    let source = Arc::new(CountingSource::new(bytes.to_vec()));
    open_deferred(
        source.clone(),
        bytes.len(),
        configured.clone(),
        expected(bytes, values),
    )
    .unwrap();
    Plan::from_reads(bytes.len() as u64, &source.reads()).unwrap()
}

#[test]
fn metadata_tail_mapping_restores_arbitrary_cross_boundary_reads_and_checks_bounds() {
    let original: Vec<u8> = (0..511).map(|index| (index * 37) as u8).collect();
    let plan = Plan::from_reads(
        511,
        &[
            (500, 11),
            (103, 9),
            (0, 64),
            (100, 7),
            (144, 16),
            (0, 64),
            (511, 0),
        ],
    )
    .unwrap();
    let physical = plan.transpose(&original);
    for start in 0..=original.len() {
        for count in 0..=(original.len() - start).min(37) {
            let mut restored = Vec::new();
            plan.visit(start as u64, count, |piece| {
                let start = piece.physical as usize;
                restored.extend_from_slice(&physical[start..start + piece.length]);
                Ok(())
            })
            .unwrap();
            assert_eq!(restored, original[start..start + count]);
        }
    }
    assert!(Plan::from_reads(511, &[(511, 1)]).is_err());
    assert!(Plan::from_reads(u64::MAX, &[(u64::MAX, 1)]).is_err());
    assert!(plan.visit(512, 0, |_| Ok(())).is_err());
    assert!(plan.visit(511, 1, |_| Ok(())).is_err());
    assert!(plan.visit(u64::MAX, 1, |_| Ok(())).is_err());
    for reads in [vec![], vec![(0, 511)], vec![(0, 0), (511, 0)]] {
        let plan = Plan::from_reads(511, &reads).unwrap();
        let physical = plan.transpose(&original);
        let mut restored = Vec::new();
        plan.visit(0, 511, |piece| {
            let start = piece.physical as usize;
            restored.extend_from_slice(&physical[start..start + piece.length]);
            Ok(())
        })
        .unwrap();
        assert_eq!(restored, original);
    }
}

#[test]
fn metadata_tail_real_reader_preserves_bytes_membership_mvcc_and_compressed_payloads() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for count in [0, 1, 7, 33] {
            for membership in [false, true] {
                let mut configured = limits(compression);
                if membership {
                    configured.point_filter = crate::PointFilterPolicy::blocked_bloom12();
                }
                let mut values = Vec::new();
                for (index, mut row) in rows(count, 8192).into_iter().enumerate() {
                    row.commit_seq = CommitSeq(1);
                    values.push(row.clone());
                    row.commit_seq = CommitSeq(3);
                    if index % 3 == 0 {
                        row.operation = RowOperation::Delete;
                        row.payload.clear();
                    }
                    values.push(row);
                }
                let bytes = SegmentReader::build_sorted(values.clone(), configured.clone())
                    .unwrap()
                    .0;
                let plan = observed_plan(&bytes, values.len(), &configured);
                let parent = SharedMemoryBudget::new(4096);
                let source = Arc::new(TransposedSource::new(&bytes, plan, 4096, &parent).unwrap());
                let reader = mapped_open(
                    source.clone(),
                    configured.clone(),
                    expected(&bytes, values.len()),
                )
                .unwrap();
                assert_eq!(parent.usage().used, 0);
                assert_eq!(parent.usage().peak, 4096);
                let mut restored = vec![0; bytes.len()];
                source.read_exact_at(0, &mut restored).unwrap();
                assert_eq!(restored, bytes);
                assert_eq!(
                    Digest::blake3(&restored),
                    expected(&bytes, values.len()).digest
                );
                assert_eq!(
                    cognivium_common::checksum::hash(&restored),
                    cognivium_common::checksum::hash(&bytes)
                );
                assert_eq!(reader.all_rows().unwrap(), values);
                for pair in values.chunks(2) {
                    for snapshot in [0, 1, 2, 3, 4] {
                        let oracle = pair
                            .iter()
                            .rev()
                            .find(|row| row.commit_seq.0 <= snapshot)
                            .cloned();
                        assert_eq!(
                            reader
                                .visible(&pair[0].resource_id, CommitSeq(snapshot))
                                .unwrap(),
                            oracle
                        );
                    }
                }
                assert!(
                    reader
                        .visible(&ResourceId::parse("missing").unwrap(), CommitSeq(4))
                        .unwrap()
                        .is_none()
                );
                let ids: Vec<_> = values.chunks(2).map(|pair| &pair[0].resource_id).collect();
                for snapshot in [0, 1, 2, 3, 4] {
                    let batch = reader
                        .visible_lazy_batch(&ids, CommitSeq(snapshot), None)
                        .unwrap()
                        .into_iter()
                        .map(|row| row.map(|row| row.materialize()).transpose())
                        .collect::<Result<Vec<_>>>()
                        .unwrap();
                    let oracle: Vec<_> = values
                        .chunks(2)
                        .map(|pair| {
                            pair.iter()
                                .rev()
                                .find(|row| row.commit_seq.0 <= snapshot)
                                .cloned()
                        })
                        .collect();
                    assert_eq!(batch, oracle);
                }
                for lower in ["deferred-0000", "deferred-0003", "missing"] {
                    let lower = ResourceId::parse(lower).unwrap();
                    let mut cursor = reader.cursor_from(&lower);
                    let mut actual = Vec::new();
                    while let Some(row) = cursor.next_row().unwrap() {
                        actual.push(row);
                    }
                    let oracle: Vec<_> = values
                        .iter()
                        .filter(|row| row.resource_id >= lower)
                        .cloned()
                        .collect();
                    assert_eq!(actual, oracle);
                }
                reader.verify().unwrap();
            }
        }
    }
}

#[test]
fn metadata_tail_window_is_bounded_for_metadata_larger_than_memory_and_reduces_source_calls() {
    let mut configured = limits(PayloadCompression::Raw);
    configured.point_filter = crate::PointFilterPolicy::blocked_bloom12();
    let values = rows(512, 8192);
    let bytes = SegmentReader::build_sorted(values.clone(), configured.clone())
        .unwrap()
        .0;
    let original = Arc::new(CountingSource::new(bytes.clone()));
    open_deferred(
        original.clone(),
        bytes.len(),
        configured.clone(),
        expected(&bytes, values.len()),
    )
    .unwrap();
    let before = original.usage();
    let plan = Plan::from_reads(bytes.len() as u64, &original.reads()).unwrap();
    let metadata_bytes = plan.length - plan.metadata_start;
    assert!(metadata_bytes > 4096 * 4);
    let parent = SharedMemoryBudget::new(4096);
    let source = Arc::new(TransposedSource::new(&bytes, plan, 4096, &parent).unwrap());
    let reader = mapped_open(source.clone(), configured, expected(&bytes, values.len())).unwrap();
    let after = source.usage();
    assert!(
        after.read_calls < before.read_calls,
        "before={before:?}, after={after:?}"
    );
    assert!(
        after.read_bytes <= metadata_bytes + 4 * 4096,
        "metadata={metadata_bytes}, after={after:?}"
    );
    assert_eq!(parent.usage().used, 0);
    assert_eq!(parent.usage().peak, 4096);
    println!(
        "METADATA_LAYOUT_SOURCE_WORK original_calls={} original_bytes={} tail_calls={} tail_bytes={} metadata_bytes={} window_bytes=4096 physical_hdd_claim=false",
        before.read_calls, before.read_bytes, after.read_calls, after.read_bytes, metadata_bytes
    );
    assert_eq!(reader.all_rows().unwrap(), values);
    reader.verify().unwrap();
}

#[test]
fn metadata_tail_window_short_budget_refuses_before_source_work_and_last_clone_refunds() {
    let bytes = vec![7; 128];
    let parent = SharedMemoryBudget::new(4095);
    assert!(
        TransposedSource::new(
            &bytes,
            Plan::from_reads(128, &[(0, 64)]).unwrap(),
            4096,
            &parent
        )
        .is_err()
    );
    assert_eq!(parent.usage().used, 0);
    assert_eq!(parent.usage().peak, 0);
    assert!(
        TransposedSource::new(&bytes, Plan::from_reads(128, &[]).unwrap(), 0, &parent).is_err()
    );
    let parent = SharedMemoryBudget::new(4096);
    let source = Arc::new(
        TransposedSource::new(
            &bytes,
            Plan::from_reads(128, &[(0, 64)]).unwrap(),
            4096,
            &parent,
        )
        .unwrap(),
    );
    let clone = source.clone();
    assert_eq!(source.usage().read_calls, 0);
    assert_eq!(parent.usage().used, 4096);
    drop(source);
    assert_eq!(parent.usage().used, 4096);
    drop(clone);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn metadata_tail_failed_open_refunds_window_and_verify_rechecks_changed_physical_metadata() {
    let configured = limits(PayloadCompression::Raw);
    let values = rows(7, 8192);
    let bytes = SegmentReader::build_sorted(values.clone(), configured.clone())
        .unwrap()
        .0;
    for bad_proof in [true, false] {
        let plan = observed_plan(&bytes, values.len(), &configured);
        let parent = SharedMemoryBudget::new(4096);
        let source = Arc::new(TransposedSource::new(&bytes, plan, 4096, &parent).unwrap());
        let mut proof = expected(&bytes, values.len());
        if bad_proof {
            proof.row_count += 1;
        }
        let opened = mapped_open(source.clone(), configured.clone(), proof);
        assert_eq!(parent.usage().used, 0);
        if bad_proof {
            assert_eq!(opened.unwrap_err().code, "COLUMNAR_CORRUPT");
        } else {
            let reader = opened.unwrap();
            source
                .plan
                .visit(56, 1, |piece| {
                    source.physical.flip(piece.physical as usize);
                    Ok(())
                })
                .unwrap();
            assert_eq!(reader.verify().unwrap_err().code, "COLUMNAR_CORRUPT");
        }
    }
    let plan = observed_plan(&bytes, values.len(), &configured);
    let parent = SharedMemoryBudget::new(4096);
    let source = Arc::new(TransposedSource::new(&bytes, plan, 4096, &parent).unwrap());
    let mut invalid = configured;
    invalid.row_group_rows = 0;
    assert!(mapped_open(source.clone(), invalid, expected(&bytes, values.len())).is_err());
    assert_eq!(source.usage().read_calls, 0);
    assert_eq!(parent.usage().used, 0);
}
