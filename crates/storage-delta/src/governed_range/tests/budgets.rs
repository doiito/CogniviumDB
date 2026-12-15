use super::*;

#[test]
fn delta_next_including_eof_is_prepaid_and_shared_handles_never_refill() {
    let delta = table(&[row(0, 1, RowOperation::Put), row(1, 1, RowOperation::Put)]).snapshot();
    let (lower, upper) = (id(0), id(2));
    for units in [4, 5] {
        let (memory, work) = accounts(1024 * 1024, units, 0);
        let mut cursor = GovernedRangeMergeCursor::new(
            &[],
            &delta,
            options(&lower, &upper, &work.clone(), &memory),
        )
        .unwrap();
        assert!(cursor.next_id().unwrap().unwrap().winner().is_some());
        if units == 4 {
            assert_eq!(cursor.next_id().unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(cursor.next_id().unwrap_err().code, "CURSOR_FENCED");
        } else {
            assert!(cursor.next_id().unwrap().unwrap().winner().is_some());
            assert!(cursor.next_id().unwrap().is_none());
        }
        assert_eq!(memory.usage().used, account_bytes());
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
        assert_eq!(
            GovernedRangeMergeCursor::new(
                &[],
                &delta,
                options(&lower, &upper, &work.clone(), &memory)
            )
            .unwrap_err()
            .code,
            "BUDGET_EXCEEDED"
        );
    }
}

#[test]
fn frame_exact_and_one_short_admit_before_allocation_or_work_and_release_at_eof() {
    let (lower, upper) = (id(0), id(2));
    let (probe_memory, probe_work) = accounts(1024 * 1024, 1, 0);
    let bytes = GovernedRangeMergeCursor::frame_bytes(
        0,
        &options(&lower, &upper, &probe_work, &probe_memory),
    )
    .unwrap();
    assert!(
        GovernedRangeMergeCursor::frame_bytes(
            usize::MAX,
            &options(&lower, &upper, &probe_work, &probe_memory)
        )
        .is_err()
    );
    for extra in [bytes - 1, bytes] {
        let (memory, work) = accounts(extra, 1, 0);
        let result = GovernedRangeMergeCursor::new(
            &[],
            &DeltaSnapshot::default(),
            options(&lower, &upper, &work, &memory),
        );
        if extra < bytes {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 1);
        } else {
            let mut cursor = result.unwrap();
            assert_eq!(memory.usage().used, memory.usage().limit);
            assert!(cursor.next_id().unwrap().is_none());
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
        }
        assert_eq!(memory.usage().used, account_bytes());
    }
}

#[test]
fn insufficient_full_group_work_refuses_before_source_io_and_releases_frame() {
    let (reader, source) = reader(vec![
        row(0, 1, RowOperation::Put),
        row(1, 1, RowOperation::Put),
    ]);
    let baseline = source.calls.load(AtomicOrdering::Relaxed);
    let (memory, work) = accounts(1024 * 1024, 3, 0);
    let (lower, upper) = (id(0), id(2));
    assert_eq!(
        GovernedRangeMergeCursor::new(
            &[&reader],
            &DeltaSnapshot::default(),
            options(&lower, &upper, &work, &memory)
        )
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(source.calls.load(AtomicOrdering::Relaxed), baseline);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 1);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn output_memory_exact_and_one_short_precedes_payload_copy_or_logical_io() {
    let delta = table(&[row(0, 1, RowOperation::Put)]).snapshot();
    let (lower, upper) = (id(0), id(2));
    for short in [false, true] {
        let (memory, work) = accounts(1024 * 1024, 10, 1024);
        let mut cursor =
            GovernedRangeMergeCursor::new(&[], &delta, options(&lower, &upper, &work, &memory))
                .unwrap();
        let step = cursor.next_id().unwrap().unwrap();
        drop(cursor);
        let winner = step.winner().unwrap();
        let bytes = size_of::<cognivium_common::Retained<PhysicalRow>>()
            + 4 * size_of::<usize>()
            + winner.estimated_materialized_bytes().unwrap();
        let competition = memory
            .reserve(memory.usage().limit - memory.usage().used - bytes + usize::from(short))
            .unwrap();
        let result = winner.materialize();
        if short {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 1024);
        } else {
            let value = result.unwrap();
            assert_eq!(memory.usage().used, memory.usage().limit);
            assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
            drop(step);
            drop(competition);
            drop(work);
            assert_eq!(memory.usage().used, bytes);
            drop(value);
            assert_eq!(memory.usage().used, 0);
            continue;
        }
        drop(competition);
        drop(step);
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn delta_and_columnar_materialization_share_original_logical_io_and_owner() {
    let (reader, source) = reader(vec![row(0, 1, RowOperation::Put)]);
    let delta = table(&[row(0, 1, RowOperation::Put)]).snapshot();
    let (lower, upper) = (id(0), id(2));
    for columnar in [false, true] {
        for io in [1023, 1024] {
            let (memory, work) = accounts(1024 * 1024, 10, io);
            let readers = if columnar { vec![&reader] } else { Vec::new() };
            let empty = DeltaSnapshot::default();
            let mut cursor = GovernedRangeMergeCursor::new(
                &readers,
                if columnar { &empty } else { &delta },
                options(&lower, &upper, &work, &memory),
            )
            .unwrap();
            let step = cursor.next_id().unwrap().unwrap();
            drop(cursor);
            let calls = source.calls.load(AtomicOrdering::Relaxed);
            let result = step
                .winner()
                .unwrap()
                .materialize_with(|row| (row.resource_id, row.payload));
            if io == 1023 {
                assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
                assert_eq!(source.calls.load(AtomicOrdering::Relaxed), calls);
                assert_eq!(work.snapshot().unwrap().remaining_io_bytes, io);
            } else {
                let value = result.unwrap();
                assert_eq!(value.0, lower);
                assert_eq!(value.1, vec![1; 1024]);
                drop(step);
                drop(work);
                assert!(memory.usage().used > 0);
                drop(value);
                assert_eq!(memory.usage().used, 0);
                continue;
            }
            drop(step);
            drop(work);
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn concurrent_query_children_compete_for_same_parent_without_work_on_refusal() {
    let (lower, upper) = (id(0), id(2));
    let (probe_memory, probe_work) = accounts(1024 * 1024, 1, 0);
    let frame = GovernedRangeMergeCursor::frame_bytes(
        0,
        &options(&lower, &upper, &probe_work, &probe_memory),
    )
    .unwrap();
    let parent = SharedMemoryBudget::new(2 * account_bytes() + 2 * frame - 1);
    let first = parent.child(1024 * 1024);
    let second = parent.child(1024 * 1024);
    let first_work =
        SharedResourceBudget::new(ResourceBudget::new(1, 0, Deadline::unbounded()), &first)
            .unwrap();
    let second_work =
        SharedResourceBudget::new(ResourceBudget::new(1, 0, Deadline::unbounded()), &second)
            .unwrap();
    let cursor = GovernedRangeMergeCursor::new(
        &[],
        &DeltaSnapshot::default(),
        options(&lower, &upper, &first_work, &first),
    )
    .unwrap();
    assert_eq!(
        GovernedRangeMergeCursor::new(
            &[],
            &DeltaSnapshot::default(),
            options(&lower, &upper, &second_work, &second)
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(second_work.snapshot().unwrap().remaining_candidates, 1);
    drop(cursor);
    let retry = GovernedRangeMergeCursor::new(
        &[],
        &DeltaSnapshot::default(),
        options(&lower, &upper, &second_work, &second),
    )
    .unwrap();
    drop(retry);
    drop(first_work);
    drop(second_work);
    assert_eq!(parent.usage().used, 0);
}
