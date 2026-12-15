use super::*;
use RowOperation::{Delete, Put};
use std::collections::BTreeMap;

fn options<'a>(
    lower: &'a ResourceId,
    upper: &'a ResourceId,
    snapshot: CommitSeq,
) -> RangeScanOptions<'a> {
    RangeScanOptions {
        lower,
        upper,
        after: None,
        snapshot,
        max_rows: 2,
        max_materialized_bytes: usize::MAX,
        deadline: None,
        observer: None,
    }
}

#[test]
fn three_visible_scans_match_winners_across_future_keys_and_updates() {
    let ids = (0..32)
        .map(|i| format!("资源{:02}{}", i, "中".repeat(26)))
        .collect::<Vec<_>>();
    let mut parts = [Vec::new(), Vec::new(), Vec::new()];
    for (i, key) in ids.iter().enumerate() {
        let start = if i % 4 == 1 { 8 } else { 1 };
        parts[0].push(typed_row(key, start, "a", Put, 17));
        if i % 4 == 0 {
            parts[1].push(typed_row(key, 3, "b", Put, 19));
            parts[2].push(typed_row(key, 5, "a", Delete, 0));
            parts[2].push(typed_row(key, 7, "a", Put, 23));
        } else if i % 4 == 2 {
            parts[1].push(typed_row(key, 2, "a", Delete, 0));
            parts[2].push(typed_row(key, 4, "b", Put, 31));
        } else if i % 4 == 3 {
            parts[2].push(typed_row(key, 6, "a", Put, 35));
        }
    }
    let cfg = limits(128);
    let (_, base) = SegmentReader::build(parts[0].clone(), cfg.columnar.clone()).unwrap();
    let (_, run) = SegmentReader::build(parts[1].clone(), cfg.columnar.clone()).unwrap();
    let mut mem = DeltaMemTable::new(cfg).unwrap();
    mem.apply(&parts[2]).unwrap();
    let delta = mem.snapshot();
    let lower = ResourceId::parse(ids[0].as_str()).unwrap();
    let upper = ResourceId::parse(ids[31].as_str()).unwrap();
    let after = ResourceId::parse(ids[5].as_str()).unwrap();
    for seq in 0..=8 {
        let snapshot = CommitSeq(seq);
        let mut oracle = BTreeMap::<&ResourceId, &PhysicalRow>::new();
        for r in parts.iter().flatten().filter(|r| r.commit_seq <= snapshot) {
            if oracle
                .get(&r.resource_id)
                .is_none_or(|old| old.commit_seq < r.commit_seq)
            {
                oracle.insert(&r.resource_id, r);
            }
        }
        let expected = oracle.into_values().cloned().collect::<Vec<_>>();
        let puts = expected
            .iter()
            .filter(|r| r.operation == Put)
            .cloned()
            .collect::<Vec<_>>();
        for readers in [[&base, &run], [&run, &base]] {
            assert_eq!(
                visible_rows_readers(&readers, &delta, snapshot).unwrap(),
                expected
            );
            for ty in ["a", "b", "absent"] {
                let mut actual = Vec::new();
                visit_visible_puts_of_type_readers(
                    &readers,
                    &delta,
                    ty,
                    snapshot,
                    3,
                    &mut |batch| {
                        assert!(!batch.is_empty() && batch.len() <= 3);
                        actual.extend_from_slice(batch);
                        Ok(true)
                    },
                )
                .unwrap();
                assert!(actual.iter().eq(puts.iter().filter(|r| r.type_url == ty)));
            }
            for cursor in [None, Some(&after)] {
                let mut actual = Vec::new();
                let mut opts = options(&lower, &upper, snapshot);
                opts.after = cursor;
                visit_visible_puts_in_range_readers(&readers, &delta, opts, &mut |batch| {
                    assert!(!batch.is_empty() && batch.len() <= 2);
                    actual.extend(batch);
                    Ok(true)
                })
                .unwrap();
                assert!(
                    actual
                        .iter()
                        .eq(puts.iter().filter(|r| r.resource_id < upper
                            && cursor.is_none_or(|bound| r.resource_id > *bound)))
                );
            }
        }
    }
}

#[test]
fn first_future_key_flushes_previous_before_later_duplicate_or_callback_error() {
    let cfg = limits(32);
    let (_, base) = SegmentReader::build_sorted(
        vec![row("a", 1, Put), row("b", 5, Put), row("c", 7, Put)],
        cfg.columnar,
    )
    .unwrap();
    let mut mem = DeltaMemTable::new(limits(32)).unwrap();
    mem.apply(&[row("c", 7, Put)]).unwrap();
    let delta = mem.snapshot();
    let lower = ResourceId::parse("a").unwrap();
    let upper = ResourceId::parse("z").unwrap();
    let snapshot = CommitSeq(1);
    for range in [true, false] {
        for stop in 0..3 {
            let mut visits = 0;
            let mut visit = |rows: &[PhysicalRow]| {
                assert_eq!(rows, [row("a", 1, Put)]);
                visits += 1;
                match stop {
                    0 => Ok(false),
                    1 => Err(cognivium_common::StableError::new("STOP", "visitor error")),
                    _ => Ok(true),
                }
            };
            let result = if range {
                let mut o = options(&lower, &upper, snapshot);
                o.max_rows = 1;
                visit_visible_puts_in_range_readers(&[&base], &delta, o, &mut |rows| visit(&rows))
            } else {
                visit_visible_puts_of_type_readers(
                    &[&base],
                    &delta,
                    "test",
                    snapshot,
                    1,
                    &mut visit,
                )
            };
            assert_eq!(visits, 1);
            match stop {
                0 => result.unwrap(),
                1 => assert_eq!(result.unwrap_err().code, "STOP"),
                _ => assert_eq!(result.unwrap_err().code, "DELTA_MERGE_CORRUPT"),
            }
        }
    }
}
