use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget, SharedResourceBudget};

use super::*;

fn work(units: usize, deadline: Deadline) -> SharedResourceBudget {
    SharedResourceBudget::new(
        ResourceBudget::new(units, 0, deadline),
        &SharedMemoryBudget::new(4096),
    )
    .unwrap()
}

fn scan(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    snapshot: u64,
    budget: &SharedResourceBudget,
    visitor: &mut dyn FnMut(&[PhysicalRow]) -> cognivium_common::Result<bool>,
) -> cognivium_common::Result<()> {
    visit_visible_puts_of_type_readers_with_budget(
        readers,
        delta,
        "test",
        CommitSeq(snapshot),
        1,
        Some(TypeScanBudget {
            deadline: budget.snapshot()?.deadline,
            work: budget,
        }),
        visitor,
    )
}

#[test]
fn type_presence_tracks_atomic_publication_and_held_snapshots() {
    let mut table = DeltaMemTable::new(limits(20)).unwrap();
    table.apply(&[row("a", 1, RowOperation::Put)]).unwrap();
    let old = table.snapshot();
    assert!(old.type_presence().excludes("other"));
    let second = typed_row("a", 2, "other", RowOperation::Delete, 0);
    assert!(table.apply(&[second.clone(), second.clone()]).is_err());
    assert!(table.snapshot().type_presence().excludes("other"));
    table.apply(&[second]).unwrap();
    assert_eq!(table.remove_through(CommitSeq(1)).unwrap(), 1);
    let pinned = table.snapshot();
    assert!(!pinned.type_presence().excludes("other"));
    assert_eq!(table.remove_through(CommitSeq(2)).unwrap(), 1);
    assert!(table.snapshot().type_presence().excludes("other"));
    assert!(!pinned.type_presence().excludes("other"));
    assert!(old.type_presence().excludes("other"));
    assert!(!old.type_presence().excludes("test"));
}

#[test]
fn resident_history_tombstones_and_nonmatching_types_are_admitted_before_output() {
    let mut table = DeltaMemTable::new(limits(20)).unwrap();
    table
        .apply(&[
            typed_row("a", 1, "other", RowOperation::Put, 1),
            typed_row("a", 2, "other", RowOperation::Delete, 0),
            typed_row("b", 3, "other", RowOperation::Put, 1),
        ])
        .unwrap();
    let delta = table.snapshot();
    let denied = work(3, Deadline::unbounded());
    assert_eq!(
        scan(&[], &delta, 3, &denied, &mut |_| panic!(
            "no candidate allowed"
        ))
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(denied.snapshot().unwrap().remaining_candidates, 3);
    let exact = work(4, Deadline::unbounded());
    scan(&[], &delta, 3, &exact, &mut |_| panic!("no matching type")).unwrap();
    assert_eq!(exact.snapshot().unwrap().remaining_candidates, 0);
    assert_eq!(exact.snapshot().unwrap().remaining_io_bytes, 0);
    assert_eq!(
        scan(&[], &delta, 3, &exact.clone(), &mut |_| Ok(true))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn empty_input_still_charges_the_delta_source_and_invalid_calls_do_not_charge() {
    let budget = work(1, Deadline::unbounded());
    assert!(
        visit_visible_puts_of_type_readers_with_budget(
            &[],
            &DeltaSnapshot::default(),
            "",
            CommitSeq(1),
            1,
            Some(TypeScanBudget {
                deadline: Deadline::unbounded(),
                work: &budget
            }),
            &mut |_| Ok(true),
        )
        .is_err()
    );
    assert_eq!(budget.snapshot().unwrap().remaining_candidates, 1);
    scan(&[], &DeltaSnapshot::default(), 1, &budget, &mut |_| {
        panic!("empty")
    })
    .unwrap();
    assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
}

#[test]
fn mixed_base_run_delta_preserves_mvcc_oracle_and_charges_all_inputs_each_time() {
    let (_, base) = SegmentReader::build(
        vec![
            row("a", 1, RowOperation::Put),
            row("b", 2, RowOperation::Put),
        ],
        limits(20).columnar,
    )
    .unwrap();
    let (_, run) = SegmentReader::build(
        vec![
            typed_row("a", 3, "other", RowOperation::Put, 1),
            row("b", 4, RowOperation::Delete),
        ],
        limits(20).columnar,
    )
    .unwrap();
    let mut table = DeltaMemTable::new(limits(20)).unwrap();
    table
        .apply(&[
            row("c", 5, RowOperation::Put),
            row("c", 6, RowOperation::Delete),
            typed_row("d", 7, "other", RowOperation::Put, 1),
            row("e", 8, RowOperation::Put),
        ])
        .unwrap();
    let delta = table.snapshot();
    let budget = work(33, Deadline::unbounded());
    for (index, seq) in [2, 4, 8].into_iter().enumerate() {
        let mut oracle = Vec::new();
        visit_visible_puts_of_type_readers(
            &[&base, &run],
            &delta,
            "test",
            CommitSeq(seq),
            1,
            &mut |rows| {
                oracle.extend_from_slice(rows);
                Ok(true)
            },
        )
        .unwrap();
        let mut actual = Vec::new();
        scan(&[&base, &run], &delta, seq, &budget, &mut |rows| {
            actual.extend_from_slice(rows);
            Ok(true)
        })
        .unwrap();
        assert_eq!(actual, oracle);
        assert_eq!(
            budget.snapshot().unwrap().remaining_candidates,
            33 - (index + 1) * 11
        );
    }
}

#[test]
fn unique_type_fast_path_and_early_stop_retain_conservative_admission() {
    let (_, base) = SegmentReader::build(
        vec![
            row("a", 1, RowOperation::Put),
            row("b", 1, RowOperation::Put),
        ],
        limits(20).columnar,
    )
    .unwrap();
    assert!(base.is_unique_put_type_through("test", CommitSeq(1)));
    for fail in [false, true] {
        let budget = work(4, Deadline::unbounded());
        let mut seen = 0;
        let result = scan(
            &[&base],
            &DeltaSnapshot::default(),
            1,
            &budget,
            &mut |rows| {
                seen += rows.len();
                if fail {
                    Err(cognivium_common::StableError::new("TEST_STOP", "original"))
                } else {
                    Ok(false)
                }
            },
        );
        if fail {
            assert_eq!(result.unwrap_err().code, "TEST_STOP");
        } else {
            result.unwrap();
        }
        assert_eq!(seen, 1);
        assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
    }
}

#[test]
fn deadline_extension_and_expiry_are_rejected_without_admission() {
    let deadline = Deadline::after(Duration::from_secs(1));
    let budget = work(1, deadline);
    for (requested, expected) in [
        (Deadline::unbounded(), "SCAN_BUDGET_CONTRACT"),
        (Deadline::after(Duration::ZERO), "DEADLINE_EXCEEDED"),
    ] {
        let error = visit_visible_puts_of_type_readers_with_budget(
            &[],
            &DeltaSnapshot::default(),
            "test",
            CommitSeq(1),
            1,
            Some(TypeScanBudget {
                deadline: requested,
                work: &budget,
            }),
            &mut |_| panic!("must not visit"),
        )
        .unwrap_err();
        assert_eq!(error.code, expected);
        assert_eq!(budget.snapshot().unwrap().remaining_candidates, 1);
    }
}

#[test]
fn visitor_cannot_turn_an_expired_success_into_a_valid_scan() {
    for fast in [false, true] {
        let (_, base) =
            SegmentReader::build(vec![row("a", 1, RowOperation::Put)], limits(20).columnar)
                .unwrap();
        let mut table = DeltaMemTable::new(limits(20)).unwrap();
        if !fast {
            table.apply(&[row("b", 2, RowOperation::Put)]).unwrap();
        }
        let budget = work(10, Deadline::after(Duration::from_secs(1)));
        let error = scan(&[&base], &table.snapshot(), 2, &budget, &mut |_| {
            while budget.snapshot().unwrap().deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(10));
            }
            Ok(false)
        })
        .unwrap_err();
        assert_eq!(error.code, "DEADLINE_EXCEEDED");
    }
}

#[test]
fn owned_batches_can_be_partially_consumed_without_affecting_later_rows() {
    let source = (0..7)
        .map(|i| row(&format!("row-{i}"), 1, RowOperation::Put))
        .collect::<Vec<_>>();
    let (_, base) = SegmentReader::build(source.clone(), limits(10).columnar).unwrap();
    assert!(base.is_unique_put_type_through("test", CommitSeq(1)));
    let mut table = DeltaMemTable::new(limits(10)).unwrap();
    table
        .apply(&[typed_row("z", 1, "other", RowOperation::Put, 4)])
        .unwrap();
    for delta in [DeltaSnapshot::default(), table.snapshot()] {
        for fail in [true, false] {
            let budget = work(source.len() + delta.len() + 2, Deadline::unbounded());
            let mut first = Vec::new();
            let result = drain_visible_puts_of_type_readers_with_budget(
                &[&base],
                &delta,
                "test",
                CommitSeq(1),
                3,
                Some(TypeScanBudget {
                    deadline: Deadline::unbounded(),
                    work: &budget,
                }),
                &mut |mut batch| {
                    let i = first.len() * 3;
                    assert_eq!(batch.as_slice(), &source[i..(i + 3).min(source.len())]);
                    let mut owned = batch.next().unwrap();
                    first.push(owned.resource_id);
                    owned.payload.fill(0);
                    if fail {
                        return Err(cognivium_common::StableError::new("STOP", "original error"));
                    }
                    Ok(true)
                },
            );
            assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
            if fail {
                assert_eq!(result.unwrap_err().code, "STOP");
                assert_eq!(first.len(), 1);
            } else {
                result.unwrap();
                assert!(
                    first
                        .iter()
                        .eq(source.iter().step_by(3).map(|r| &r.resource_id))
                );
            }
            assert_eq!(
                visible_puts_of_type(Some(&base), &delta, "test", CommitSeq(1)).unwrap(),
                source
            );
        }
    }
}
