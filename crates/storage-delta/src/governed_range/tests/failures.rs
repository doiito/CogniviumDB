use super::*;

#[test]
fn invalid_bounds_or_unrelated_memory_fail_without_work() {
    let (memory, work) = accounts(1024 * 1024, 10, 0);
    let (lower, upper) = (id(1), id(2));
    for (start, end, after) in [(&upper, &lower, None), (&lower, &upper, Some(&upper))] {
        let mut requested = options(start, end, &work, &memory);
        requested.after = after;
        assert_eq!(
            GovernedRangeMergeCursor::new(&[], &DeltaSnapshot::default(), requested)
                .unwrap_err()
                .code,
            "INVALID_DELTA_SCAN"
        );
    }
    assert_eq!(
        GovernedRangeMergeCursor::new(
            &[],
            &DeltaSnapshot::default(),
            options(&lower, &upper, &work, &SharedMemoryBudget::new(1024 * 1024))
        )
        .unwrap_err()
        .code,
        "CURSOR_BUDGET_CONTRACT"
    );
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 10);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn duplicate_keys_fail_even_for_future_or_tombstone_and_permanently_fence() {
    for snapshot in [0, 100] {
        let duplicate = row(0, 2, RowOperation::Delete);
        let (base, _) = reader(vec![duplicate.clone()]);
        let delta = table(&[duplicate]).snapshot();
        let (memory, work) = accounts(1024 * 1024, 100, 0);
        let (lower, upper) = (id(0), id(2));
        let mut requested = options(&lower, &upper, &work, &memory);
        requested.snapshot = CommitSeq(snapshot);
        let mut cursor = GovernedRangeMergeCursor::new(&[&base], &delta, requested).unwrap();
        assert_eq!(cursor.next_id().unwrap_err().code, "DELTA_MERGE_CORRUPT");
        assert_eq!(cursor.next_id().unwrap_err().code, "CURSOR_FENCED");
        assert_eq!(memory.usage().used, account_bytes());
    }
}

#[test]
fn source_error_and_unwind_release_all_pending_groups_and_fence_original_cursor() {
    for panic in [false, true] {
        let (base, source) = reader((0..6).map(|i| row(i, 1, RowOperation::Put)).collect());
        let (memory, work) = accounts(1024 * 1024, 100, 0);
        let (lower, upper) = (id(0), id(6));
        let mut cursor = GovernedRangeMergeCursor::new(
            &[&base],
            &DeltaSnapshot::default(),
            options(&lower, &upper, &work, &memory),
        )
        .unwrap();
        drop(cursor.next_id().unwrap().unwrap());
        if panic {
            source.panic.store(true, AtomicOrdering::Relaxed);
        } else {
            source.fail.store(true, AtomicOrdering::Relaxed);
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cursor.next_id()));
        if panic {
            assert!(result.is_err());
        } else {
            assert!(result.unwrap().is_err());
        }
        assert_eq!(cursor.next_id().unwrap_err().code, "CURSOR_FENCED");
        assert_eq!(memory.usage().used, account_bytes());
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 93);
    }
}

#[test]
fn absolute_deadline_applies_to_next_step_and_returned_lazy_row_without_extension() {
    use std::time::Duration;
    let delta = table(&[row(0, 1, RowOperation::Put), row(1, 1, RowOperation::Put)]).snapshot();
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let deadline = Deadline::after(Duration::from_secs(1));
    let work =
        SharedResourceBudget::new(ResourceBudget::new(100, 4096, deadline), &memory).unwrap();
    let (lower, upper) = (id(0), id(3));
    let mut cursor =
        GovernedRangeMergeCursor::new(&[], &delta, options(&lower, &upper, &work, &memory))
            .unwrap();
    let step = cursor.next_id().unwrap().unwrap();
    while deadline.check().is_ok() {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        step.winner().unwrap().materialize().unwrap_err().code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(cursor.next_id().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(cursor.next_id().unwrap_err().code, "CURSOR_FENCED");
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 96);
    assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 4096);
    drop(step);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}
