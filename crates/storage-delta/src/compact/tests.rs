use super::*;
use cognivium_storage_columnar::{
    PayloadCompression, PhysicalRow, PointFilterPolicy, RowOperation,
};
use cognivium_types::ResourceId;

fn row(seq: u64) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse("shared").unwrap(),
        commit_seq: CommitSeq(seq),
        type_url: format!("type-{seq}"),
        schema_version: seq as u32,
        operation: if seq == 3 {
            RowOperation::Delete
        } else {
            RowOperation::Put
        },
        payload: if seq == 3 {
            Vec::new()
        } else {
            vec![seq as u8; 4097]
        },
    }
}

#[test]
fn cross_level_and_empty_coverage_preserve_every_version_and_strict_api() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for filter in [PointFilterPolicy::Off, PointFilterPolicy::blocked_bloom12()] {
            let limits = ColumnarLimits {
                row_group_rows: 1,
                payload_compression: compression,
                point_filter: filter,
                max_cached_row_group_bytes: 1,
                ..Default::default()
            };
            let runs = [1, MAX_RUN_LEVEL, 0, 3]
                .into_iter()
                .enumerate()
                .map(|(i, level)| {
                    let seq = i as u64 + 1;
                    ImmutableRun::build(
                        if seq == 2 { Vec::new() } else { vec![row(seq)] },
                        CommitSeq(seq),
                        CommitSeq(seq),
                        level,
                        limits.clone(),
                    )
                    .unwrap()
                    .1
                })
                .collect::<Vec<_>>();
            let refs = runs.iter().collect::<Vec<_>>();
            assert!(compact_run_into(&refs, 2, limits.clone(), Cursor::new(Vec::new())).is_err());
            let (sink, stats, encoded) =
                coalesce_run_into(&refs, limits.clone(), Cursor::new(Vec::new())).unwrap();
            assert_eq!(stats.input_rows, 3);
            assert_eq!(stats.output_rows, 3);
            assert_eq!(stats.output_bytes, encoded.encoded_bytes);
            let merged = ImmutableRun::open(sink.into_inner(), limits.clone()).unwrap();
            assert_eq!(merged.level(), MAX_RUN_LEVEL);
            assert_eq!(
                (merged.coverage_start(), merged.coverage_end()),
                (CommitSeq(1), CommitSeq(4))
            );
            assert_eq!(
                merged.reader().all_rows().unwrap(),
                vec![row(1), row(3), row(4)]
            );
            for seq in 0..=4 {
                let expected = match seq {
                    0 => None,
                    1 | 2 => Some(row(1)),
                    3 => Some(row(3)),
                    _ => Some(row(4)),
                };
                assert_eq!(
                    merged
                        .reader()
                        .visible(&row(1).resource_id, CommitSeq(seq))
                        .unwrap(),
                    expected
                );
            }
            for invalid in [
                vec![],
                vec![&runs[0]],
                vec![&runs[0], &runs[2]],
                vec![&runs[1], &runs[0]],
                vec![&runs[0], &runs[0]],
            ] {
                let mut sink = Cursor::new(Vec::new());
                assert!(coalesce_run_into(&invalid, limits.clone(), &mut sink).is_err());
                assert!(sink.get_ref().is_empty());
            }
        }
    }
}
