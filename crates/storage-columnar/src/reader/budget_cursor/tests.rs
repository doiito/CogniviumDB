use super::super::cursor_test_support::{lower, reader, rows};
use super::*;
use cognivium_common::{Deadline, ResourceBudget, SharedMemoryBudget};
use std::time::{Duration, Instant};
fn work(units: usize) -> SharedResourceBudget {
    SharedResourceBudget::new(
        ResourceBudget::new(units, 19, Deadline::unbounded()),
        &SharedMemoryBudget::new(4096),
    )
    .unwrap()
}

#[test]
fn construction_and_group_exact_one_short_refuse_before_source_reads() {
    let (reader, source) = reader(rows(4), false);
    let calls = source.calls.load(Ordering::Relaxed);
    let denied = work(0);
    assert_eq!(
        reader
            .budgeted_lazy_cursor_from(&lower(0), None, denied.clone())
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    let short = work(4); // one seek + four group headers requires five.
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(0), None, short.clone())
        .unwrap();
    assert_eq!(cursor.next_row().unwrap_err().code, "BUDGET_EXCEEDED");
    assert_eq!(short.snapshot().unwrap().remaining_candidates, 3);
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);

    let exact = work(5);
    let operation = LazyReadOperationObserver::new();
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(0), Some(operation.clone()), exact.clone())
        .unwrap();
    for i in 0..4 {
        assert_eq!(
            cursor.next_row().unwrap().unwrap().header().resource_id,
            lower(i)
        );
        assert_eq!(exact.snapshot().unwrap().remaining_candidates, 0);
    }
    assert!(cursor.next_row().unwrap().is_none());
    assert!(source.calls.load(Ordering::Relaxed) > calls);
    assert_eq!(operation.receipt().lazy.payload_materializations, 0);
    assert_eq!(operation.receipt().lazy.payload_read_bytes, 0);
    assert_eq!(exact.snapshot().unwrap().remaining_io_bytes, 19);
    // A second cursor uses the same exhausted account, even on cached metadata.
    assert_eq!(
        reader
            .budgeted_lazy_cursor_from(&lower(0), None, exact.clone())
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn inside_group_lower_pays_for_skipped_headers_and_refuses_next_group_before_io() {
    let (reader, source) = reader(rows(6), false);
    let exact_first = work(5);
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(3), None, exact_first.clone())
        .unwrap();
    assert_eq!(
        cursor.next_row().unwrap().unwrap().header().resource_id,
        lower(3)
    );
    assert_eq!(exact_first.snapshot().unwrap().remaining_candidates, 0);
    let calls = source.calls.load(Ordering::Relaxed);
    assert_eq!(cursor.next_row().unwrap_err().code, "BUDGET_EXCEEDED");
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    let full = work(7);
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(3), None, full.clone())
        .unwrap();
    for i in 3..6 {
        assert_eq!(
            cursor.next_row().unwrap().unwrap().header().resource_id,
            lower(i)
        );
    }
    assert!(cursor.next_row().unwrap().is_none());
    assert_eq!(full.snapshot().unwrap().remaining_candidates, 0);
}

#[test]
fn v2_v3_history_tombstones_and_early_stop_keep_full_group_admission() {
    let mut input = rows(4);
    input[1].resource_id = input[0].resource_id.clone();
    input[1].operation = RowOperation::Delete;
    input[1].payload.clear();
    input[2].resource_id = input[0].resource_id.clone();
    input[3].operation = RowOperation::Delete;
    input[3].payload.clear();
    for legacy in [false, true] {
        let (reader, _) = reader(input.clone(), legacy);
        let budget = work(5);
        let mut cursor = reader
            .budgeted_lazy_cursor_from(&lower(0), None, budget.clone())
            .unwrap();
        let mut actual = Vec::new();
        while let Some(row) = cursor.next_row().unwrap() {
            actual.push(row.materialize().unwrap());
        }
        assert_eq!(actual, input);
        assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
        let stopped = work(5);
        let mut cursor = reader
            .budgeted_lazy_cursor_from(&lower(0), None, stopped.clone())
            .unwrap();
        assert!(cursor.next_row().unwrap().is_some());
        drop(cursor);
        assert_eq!(stopped.snapshot().unwrap().remaining_candidates, 0);
    }
}

#[test]
fn empty_and_past_end_seek_pay_only_source_unit() {
    for input in [Vec::new(), rows(4)] {
        let (reader, source) = reader(input, false);
        let calls = source.calls.load(Ordering::Relaxed);
        let budget = work(1);
        let mut cursor = reader
            .budgeted_lazy_cursor_from(&lower(9999), None, budget.clone())
            .unwrap();
        assert!(cursor.next_row().unwrap().is_none());
        assert!(cursor.next_row().unwrap().is_none());
        assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
        assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    }
}

#[test]
fn tightened_original_deadline_rejects_before_new_group_read() {
    let (reader, source) = reader(rows(4), false);
    let budget = work(5);
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(0), None, budget.clone())
        .unwrap();
    assert!(
        budget
            .with_budget(|work| {
                work.tighten_deadline(Deadline::at(Instant::now() - Duration::from_secs(1)));
                Ok(())
            })
            .is_err()
    );
    let calls = source.calls.load(Ordering::Relaxed);
    let error = cursor.next_row().unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn admitted_source_error_keeps_spent_work_and_cannot_reread_for_free() {
    let (reader, source) = reader(rows(4), false);
    let budget = work(5);
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(0), None, budget.clone())
        .unwrap();
    let calls = source.calls.load(Ordering::Relaxed);
    source.fail.store(true, Ordering::Relaxed);
    assert!(cursor.next_row().is_err());
    assert_eq!(budget.snapshot().unwrap().remaining_candidates, 0);
    let failed_calls = source.calls.load(Ordering::Relaxed);
    assert!(failed_calls > calls);
    source.fail.store(false, Ordering::Relaxed);
    assert_eq!(cursor.next_row().unwrap_err().code, "BUDGET_EXCEEDED");
    assert_eq!(source.calls.load(Ordering::Relaxed), failed_calls);
}

#[test]
fn cursor_retains_only_original_account_until_last_owner_and_redacts_lower() {
    let (reader, _) = reader(rows(4), false);
    let parent = SharedMemoryBudget::new(4096);
    let budget =
        SharedResourceBudget::new(ResourceBudget::new(5, 0, Deadline::unbounded()), &parent)
            .unwrap();
    let mut cursor = reader
        .budgeted_lazy_cursor_from(&lower(0), None, budget.clone())
        .unwrap();
    drop(budget);
    assert!(parent.usage().used > 0);
    assert_eq!(format!("{cursor:?}"), "BudgetedLazyRowCursor { .. }");
    assert!(cursor.next_row().unwrap().is_some());
    drop(cursor);
    assert_eq!(parent.usage().used, 0);
}
