#![forbid(unsafe_code)]

mod compact;
mod cursor;
mod governed_range;
mod memtable;
mod merge;
mod point;
mod run;
mod selection;

pub use compact::{
    CompactionBuildStats, coalesce_run_into, coalesce_run_into_with_codecs,
    coalesce_run_into_with_codecs_and_memory, compact_run_bytes, compact_run_into,
    compact_run_into_with_codecs, compact_run_into_with_codecs_and_memory, compact_runs,
};
pub use cursor::{
    PhysicalMergeCursor, merge_physical_rows, merge_physical_rows_through, rows_after,
};
pub use governed_range::{
    GovernedRangeMergeCursor, GovernedRangeMergeOptions, GovernedRangeRow, GovernedRangeStep,
};
pub use memtable::{DeltaCursor, DeltaLimits, DeltaMemTable, DeltaSnapshot, SharedDeltaRow};
pub use merge::{
    RangeScanOptions, TypeScanBudget, drain_visible_puts_of_type_readers_with_budget,
    visible_puts_of_type, visible_puts_of_type_sources, visible_rows, visible_rows_readers,
    visible_rows_sources, visit_visible_puts_in_range_readers, visit_visible_puts_of_type_readers,
    visit_visible_puts_of_type_readers_with_budget, visit_visible_puts_of_type_sources,
};
pub use point::{visible_row, visible_row_readers, visible_row_sources};
pub use run::{
    ExpectedRunIntegrity, ImmutableRun, MAX_RUN_LEVEL, RunEncodeStats, SortedRunEncoder,
};
pub use selection::{PhysicalInput, RowSelection, SelectedSegmentCursor};

#[cfg(test)]
mod tests {
    mod proof;
    mod source_work;
    mod visible_key;
    use std::sync::Arc;

    use cognivium_storage_columnar::{
        ByteSource, ColumnarLimits, MemoryByteSource, PhysicalRow, RowGroupCachePool, RowOperation,
        SegmentReader,
    };
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, seq: u64, operation: RowOperation) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: "test".into(),
            schema_version: 1,
            operation,
            payload: if operation == RowOperation::Put {
                format!("{id}-{seq}").into_bytes()
            } else {
                Vec::new()
            },
        }
    }

    fn typed_row(
        id: &str,
        seq: u64,
        type_url: &str,
        operation: RowOperation,
        payload_bytes: usize,
    ) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(seq),
            type_url: type_url.into(),
            schema_version: 1,
            operation,
            payload: if operation == RowOperation::Put {
                vec![seq as u8; payload_bytes]
            } else {
                Vec::new()
            },
        }
    }

    fn limits(max_rows: usize) -> DeltaLimits {
        DeltaLimits {
            max_rows,
            max_bytes: 1_000_000,
            max_retained_bytes: 2_000_000,
            columnar: ColumnarLimits {
                row_group_rows: 2,
                max_rows: max_rows.max(1_000),
                max_row_groups: max_rows.max(1_000),
                max_cached_row_groups: 2,
                max_cached_row_group_bytes: 100_000,
                max_row_group_bytes: 100_000,
                max_column_bytes: 90_000,
                max_columns_per_group: 64,
                payload_page_bytes: 64,
                payload_compression: cognivium_storage_columnar::PayloadCompression::Raw,
                max_page_expansion_ratio: 1_024,
                max_read_extent_bytes: 1_024,
                max_payload_pages_per_group: 1_000,
                max_lazy_materializations_per_batch: 1_000,
                max_resource_id_bytes: 100,
                max_type_url_bytes: 100,
                max_payload_bytes: 1_000,
                max_total_payload_bytes: 1_000_000,
                max_segment_bytes: 2_000_000,
                ..Default::default()
            },
        }
    }

    #[test]
    fn batch_admission_is_atomic_and_removal_preserves_accounting() {
        let mut table = DeltaMemTable::new(limits(2)).unwrap();
        table.apply(&[row("a", 1, RowOperation::Put)]).unwrap();
        let before = table.snapshot();
        assert_eq!(
            table
                .apply(&[
                    row("b", 2, RowOperation::Put),
                    row("c", 2, RowOperation::Put),
                ])
                .unwrap_err()
                .code,
            "STORAGE_BACKPRESSURE"
        );
        assert_eq!(table.snapshot().all_rows(), before.all_rows());
        assert_eq!(table.snapshot().logical_bytes(), before.logical_bytes());
        assert_eq!(
            table
                .apply(&[row("a", 1, RowOperation::Put)])
                .unwrap_err()
                .code,
            "DUPLICATE_DELTA_KEY"
        );
        table.apply(&[row("b", 2, RowOperation::Put)]).unwrap();
        assert_eq!(table.remove_through(CommitSeq(1)).unwrap(), 1);
        assert_eq!(table.len(), 1);
        assert!(table.logical_bytes() > 0);
    }

    #[test]
    fn delta_lower_bound_cursor_is_logarithmic_and_keeps_boundary_versions() {
        let mut table = DeltaMemTable::new(limits(16)).unwrap();
        table
            .apply(&[
                row("a", 1, RowOperation::Put),
                row("a", 2, RowOperation::Delete),
                row("b", 1, RowOperation::Put),
                row("b", 3, RowOperation::Put),
                row("c", 4, RowOperation::Put),
            ])
            .unwrap();
        let snapshot = table.snapshot();
        let rows = snapshot
            .cursor_from(&ResourceId::parse("b").unwrap())
            .map(|row| (row.resource_id.as_str().to_owned(), row.commit_seq.0))
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            vec![("b".into(), 1), ("b".into(), 3), ("c".into(), 4)]
        );
        assert_eq!(
            snapshot
                .cursor_from(&ResourceId::parse("z").unwrap())
                .count(),
            0
        );
    }

    #[test]
    fn lower_bound_range_merge_preserves_mvcc_tombstones_and_exclusive_cursor() {
        let columnar = limits(32).columnar;
        let (_, base) = SegmentReader::build_sorted(
            vec![
                row("a", 1, RowOperation::Put),
                row("b", 1, RowOperation::Put),
                row("c", 1, RowOperation::Put),
                row("d", 1, RowOperation::Put),
            ],
            columnar,
        )
        .unwrap();
        let mut table = DeltaMemTable::new(limits(32)).unwrap();
        table
            .apply(&[
                row("b", 2, RowOperation::Delete),
                row("c", 2, RowOperation::Put),
                row("e", 2, RowOperation::Put),
            ])
            .unwrap();
        let snapshot = table.snapshot();
        let lower = ResourceId::parse("b").unwrap();
        let upper = ResourceId::parse("e").unwrap();
        let mut ids = Vec::new();
        visit_visible_puts_in_range_readers(
            &[&base],
            &snapshot,
            RangeScanOptions {
                lower: &lower,
                upper: &upper,
                after: None,
                snapshot: CommitSeq(2),
                max_rows: 1,
                max_materialized_bytes: usize::MAX,
                deadline: None,
                observer: None,
            },
            &mut |batch| {
                ids.extend(batch.iter().map(|row| row.resource_id.as_str().to_owned()));
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(ids, vec!["c", "d"]);

        ids.clear();
        let after = ResourceId::parse("c").unwrap();
        visit_visible_puts_in_range_readers(
            &[&base],
            &snapshot,
            RangeScanOptions {
                lower: &lower,
                upper: &upper,
                after: Some(&after),
                snapshot: CommitSeq(1),
                max_rows: 2,
                max_materialized_bytes: usize::MAX,
                deadline: None,
                observer: None,
            },
            &mut |batch| {
                ids.extend(batch.iter().map(|row| row.resource_id.as_str().to_owned()));
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(ids, vec!["d"]);
        assert!(
            visit_visible_puts_in_range_readers(
                &[&base],
                &snapshot,
                RangeScanOptions {
                    lower: &upper,
                    upper: &lower,
                    after: None,
                    snapshot: CommitSeq(2),
                    max_rows: 1,
                    max_materialized_bytes: usize::MAX,
                    deadline: None,
                    observer: None,
                },
                &mut |_| Ok(true),
            )
            .is_err()
        );
    }

    #[test]
    fn base_delta_merge_matches_mvcc_update_delete_and_type_oracle() {
        let columnar = limits(10).columnar;
        let (_, base) = SegmentReader::build(
            vec![
                row("a", 1, RowOperation::Put),
                row("b", 2, RowOperation::Put),
            ],
            columnar,
        )
        .unwrap();
        let mut table = DeltaMemTable::new(limits(10)).unwrap();
        table
            .apply(&[
                row("a", 3, RowOperation::Delete),
                row("c", 4, RowOperation::Put),
            ])
            .unwrap();
        let snapshot = table.snapshot();
        assert_eq!(
            visible_row(
                Some(&base),
                &snapshot,
                &ResourceId::parse("a").unwrap(),
                CommitSeq(2),
            )
            .unwrap()
            .unwrap()
            .payload,
            b"a-1"
        );
        assert_eq!(
            visible_puts_of_type(Some(&base), &snapshot, "test", CommitSeq(4))
                .unwrap()
                .into_iter()
                .map(|row| row.resource_id.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["b", "c"]
        );
    }

    #[test]
    fn lazy_type_scan_consumes_covering_headers_before_materializing_payload() {
        let columnar = limits(100).columnar;
        let (_, base) = SegmentReader::build_sorted(
            vec![
                typed_row("a", 1, "target", RowOperation::Put, 700),
                typed_row("b", 1, "target", RowOperation::Put, 700),
                typed_row("c", 1, "other", RowOperation::Put, 700),
            ],
            columnar.clone(),
        )
        .unwrap();
        let (_, run) = ImmutableRun::build(
            vec![
                typed_row("a", 2, "other", RowOperation::Put, 700),
                typed_row("b", 2, "target", RowOperation::Delete, 0),
                typed_row("c", 2, "target", RowOperation::Put, 700),
            ],
            CommitSeq(2),
            CommitSeq(2),
            0,
            columnar,
        )
        .unwrap();
        let result = visible_puts_of_type_sources(
            Some(&base),
            &[run.reader()],
            &DeltaSnapshot::default(),
            "target",
            CommitSeq(2),
        )
        .unwrap();
        assert_eq!(
            result
                .iter()
                .map(|row| row.resource_id.as_str())
                .collect::<Vec<_>>(),
            vec!["c"]
        );
        assert_eq!(result[0].payload, vec![2; 700]);
        assert_eq!(base.lazy_usage().payload_materializations, 0);
        assert_eq!(run.reader().lazy_usage().payload_materializations, 1);
    }

    #[test]
    fn disjoint_unique_single_type_sources_use_the_proven_full_decode_path() {
        let columnar = limits(100).columnar;
        let (_, first) = SegmentReader::build_sorted(
            vec![
                typed_row("a", 1, "target", RowOperation::Put, 128),
                typed_row("b", 2, "target", RowOperation::Put, 128),
            ],
            columnar.clone(),
        )
        .unwrap();
        let (_, second) = SegmentReader::build_sorted(
            vec![
                typed_row("c", 3, "target", RowOperation::Put, 128),
                typed_row("d", 4, "target", RowOperation::Put, 128),
            ],
            columnar,
        )
        .unwrap();
        let result = visible_puts_of_type_sources(
            Some(&first),
            &[&second],
            &DeltaSnapshot::default(),
            "target",
            CommitSeq(4),
        )
        .unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(first.lazy_usage(), Default::default());
        assert_eq!(second.lazy_usage(), Default::default());
    }

    #[test]
    fn run_envelope_is_deterministic_and_fails_closed_on_corruption() {
        let rows = vec![
            row("b", 3, RowOperation::Put),
            row("a", 2, RowOperation::Put),
            row("a", 4, RowOperation::Delete),
        ];
        let columnar = limits(10).columnar;
        let (bytes, run) = ImmutableRun::build(
            rows.clone(),
            CommitSeq(2),
            CommitSeq(5),
            0,
            columnar.clone(),
        )
        .unwrap();
        assert_eq!(
            blake3::hash(&bytes).to_hex().as_str(),
            "7f1bd6142c2f5a4098ae4fd056c82ed43db8b064b7d868f9f23f3ed907ea51da"
        );
        let reordered = ImmutableRun::build(
            rows.into_iter().rev().collect(),
            CommitSeq(2),
            CommitSeq(5),
            0,
            columnar.clone(),
        )
        .unwrap()
        .0;
        assert_eq!(bytes, reordered);
        assert_eq!(run.coverage_start(), CommitSeq(2));
        assert_eq!(run.coverage_end(), CommitSeq(5));
        assert_eq!(run.row_count(), 3);
        run.verify().unwrap();

        let source: Arc<dyn ByteSource> = Arc::new(MemoryByteSource::from_vec(bytes.clone()));
        let cache = RowGroupCachePool::from_limits(&columnar).unwrap();
        let shared = ImmutableRun::open_source_region_with_cache(
            source.clone(),
            0..bytes.len() as u64,
            columnar.clone(),
            cache,
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&source), 3);
        assert_eq!(shared.reader().source_backend(), "memory");
        drop(shared);
        assert_eq!(Arc::strong_count(&source), 1);

        let (empty_bytes, empty) =
            ImmutableRun::build(Vec::new(), CommitSeq(6), CommitSeq(7), 0, columnar.clone())
                .unwrap();
        assert_eq!(empty.row_count(), 0);
        assert!(ImmutableRun::open(empty_bytes, columnar.clone()).is_ok());
        assert_eq!(
            ImmutableRun::build(
                vec![row("outside", 8, RowOperation::Put)],
                CommitSeq(2),
                CommitSeq(7),
                0,
                columnar.clone(),
            )
            .unwrap_err()
            .code,
            "INVALID_DELTA_RUN"
        );

        for offset in [0, 24, 64, 72, bytes.len() - 1] {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 0x40;
            assert!(ImmutableRun::open(damaged, columnar.clone()).is_err());
        }
        let mut unknown_feature = bytes;
        unknown_feature[12] = 1;
        let header_crc = cognivium_common::checksum::hash(&unknown_feature[..64]);
        unknown_feature[64..68].copy_from_slice(&header_crc.to_le_bytes());
        assert_eq!(
            ImmutableRun::open(unknown_feature, columnar)
                .unwrap_err()
                .code,
            "INCOMPATIBLE_FORMAT"
        );
    }

    #[test]
    fn multi_source_merge_streams_batches_and_compaction_preserves_versions() {
        let columnar = limits(100).columnar;
        let (_, base) = SegmentReader::build(
            vec![
                row("a", 1, RowOperation::Put),
                row("b", 2, RowOperation::Put),
            ],
            columnar.clone(),
        )
        .unwrap();
        let (_, first) = ImmutableRun::build(
            vec![
                row("a", 3, RowOperation::Put),
                row("c", 4, RowOperation::Put),
            ],
            CommitSeq(3),
            CommitSeq(4),
            0,
            columnar.clone(),
        )
        .unwrap();
        let (_, second) = ImmutableRun::build(
            vec![
                row("b", 5, RowOperation::Delete),
                row("d", 6, RowOperation::Put),
            ],
            CommitSeq(5),
            CommitSeq(6),
            0,
            columnar.clone(),
        )
        .unwrap();
        let mut table = DeltaMemTable::new(limits(100)).unwrap();
        table
            .apply(&[
                row("a", 7, RowOperation::Delete),
                row("e", 8, RowOperation::Put),
            ])
            .unwrap();
        let run_readers = [first.reader(), second.reader()];
        assert_eq!(
            visible_puts_of_type_sources(
                Some(&base),
                &run_readers,
                &table.snapshot(),
                "test",
                CommitSeq(8),
            )
            .unwrap()
            .into_iter()
            .map(|row| row.resource_id.as_str().to_owned())
            .collect::<Vec<_>>(),
            vec!["c", "d", "e"]
        );
        let mut calls = 0;
        visit_visible_puts_of_type_sources(
            Some(&base),
            &run_readers,
            &table.snapshot(),
            "test",
            CommitSeq(8),
            1,
            &mut |batch| {
                calls += 1;
                assert_eq!(batch.len(), 1);
                Ok(false)
            },
        )
        .unwrap();
        assert_eq!(calls, 1);

        let (_, compacted) = compact_runs(&[&first, &second], 1, columnar.clone()).unwrap();
        assert_eq!(compacted.coverage_start(), CommitSeq(3));
        assert_eq!(compacted.coverage_end(), CommitSeq(6));
        assert_eq!(compacted.level(), 1);
        let mut expected = [first.all_rows().unwrap(), second.all_rows().unwrap()].concat();
        expected.sort_by(|left, right| {
            (&left.resource_id, left.commit_seq).cmp(&(&right.resource_id, right.commit_seq))
        });
        assert_eq!(compacted.all_rows().unwrap(), expected);
        assert!(compact_runs(&[&first, &second], 2, columnar).is_err());
    }

    #[test]
    fn duplicate_cross_source_key_is_rejected() {
        let columnar = limits(10).columnar;
        let (_, base) = SegmentReader::build(
            vec![row("duplicate", 1, RowOperation::Put)],
            columnar.clone(),
        )
        .unwrap();
        let (_, run) = ImmutableRun::build(
            vec![row("duplicate", 1, RowOperation::Put)],
            CommitSeq(1),
            CommitSeq(1),
            0,
            columnar,
        )
        .unwrap();
        assert_eq!(
            visible_rows_sources(
                Some(&base),
                &[run.reader()],
                &DeltaSnapshot::default(),
                CommitSeq(1),
            )
            .unwrap_err()
            .code,
            "DELTA_MERGE_CORRUPT"
        );
    }

    #[test]
    fn public_physical_cursor_streams_a_commit_upper_bound() {
        let columnar = limits(10).columnar;
        let (_, first) = SegmentReader::build_sorted(
            vec![
                row("a", 1, RowOperation::Put),
                row("a", 4, RowOperation::Put),
                row("c", 2, RowOperation::Put),
            ],
            columnar.clone(),
        )
        .unwrap();
        let (_, second) =
            SegmentReader::build_sorted(vec![row("b", 5, RowOperation::Put)], columnar).unwrap();
        let mut cursor = PhysicalMergeCursor::through(
            &[&first, &second],
            vec![row("d", 3, RowOperation::Put)],
            CommitSeq(3),
        )
        .unwrap();
        let mut keys = Vec::new();
        while let Some(value) = cursor.next_row().unwrap() {
            keys.push((value.resource_id.as_str().to_owned(), value.commit_seq));
        }
        assert_eq!(
            keys,
            vec![
                ("a".into(), CommitSeq(1)),
                ("c".into(), CommitSeq(2)),
                ("d".into(), CommitSeq(3)),
            ]
        );
    }

    #[test]
    fn randomized_base_runs_and_memtable_match_mvcc_oracle() {
        use std::collections::BTreeMap;

        let limits = limits(500);
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut all = Vec::new();
        let mut oracle = BTreeMap::<String, Vec<PhysicalRow>>::new();
        for seq in 1..=300 {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = format!("resource-{:02}", seed % 37);
            let value = row(
                &id,
                seq,
                if seed.is_multiple_of(9) {
                    RowOperation::Delete
                } else {
                    RowOperation::Put
                },
            );
            oracle.entry(id).or_default().push(value.clone());
            all.push(value);
        }
        let (_, base) = SegmentReader::build(all[..100].to_vec(), limits.columnar.clone()).unwrap();
        let (_, first) = ImmutableRun::build(
            all[100..170].to_vec(),
            CommitSeq(101),
            CommitSeq(170),
            0,
            limits.columnar.clone(),
        )
        .unwrap();
        let (_, second) = ImmutableRun::build(
            all[170..240].to_vec(),
            CommitSeq(171),
            CommitSeq(240),
            0,
            limits.columnar.clone(),
        )
        .unwrap();
        let mut table = DeltaMemTable::new(limits).unwrap();
        table.apply(&all[240..]).unwrap();
        for snapshot in [0, 1, 99, 100, 169, 240, 277, 300] {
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
            assert_eq!(
                visible_rows_sources(
                    Some(&base),
                    &[first.reader(), second.reader()],
                    &table.snapshot(),
                    CommitSeq(snapshot),
                )
                .unwrap(),
                expected
            );
        }
    }
}
