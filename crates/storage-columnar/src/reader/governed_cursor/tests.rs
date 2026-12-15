use super::super::cursor_test_support::{lower, reader, reader_mode, rows};
use super::*;
use cognivium_common::{Deadline, ResourceBudget};
use std::time::{Duration, Instant};

fn account_bytes() -> usize {
    let memory = SharedMemoryBudget::new(4096);
    let _work =
        SharedResourceBudget::new(ResourceBudget::new(1, 1, Deadline::unbounded()), &memory)
            .unwrap();
    memory.usage().used
}
fn accounts(
    extra: usize,
    candidates: usize,
    io: u64,
) -> (SharedMemoryBudget, SharedResourceBudget) {
    let memory = SharedMemoryBudget::new(account_bytes() + extra);
    let work = SharedResourceBudget::new(
        ResourceBudget::new(candidates, io, Deadline::unbounded()),
        &memory,
    )
    .unwrap();
    (memory, work)
}
fn frame() -> usize {
    SegmentReader::governed_cursor_frame_bytes(&lower(0)).unwrap()
}
fn group(reader: &SegmentReader, index: usize) -> usize {
    reader.groups[index]
        .governed_header_memory
        .unwrap()
        .peak_bytes()
}
fn retained(reader: &SegmentReader, index: usize) -> usize {
    reader.groups[index]
        .governed_header_memory
        .unwrap()
        .retained_bytes()
}

#[test]
fn governed_cursor_frame_and_group_exact_one_short_precede_io() {
    let (reader, source) = reader(rows(4), false);
    let initial_calls = source.calls.load(Ordering::Relaxed);
    let (short, work) = accounts(frame() - 1, 5, 0);
    assert!(
        reader
            .governed_lazy_cursor_from(&lower(0), None, work.clone(), short.clone())
            .is_err()
    );
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 5);
    assert_eq!(short.usage().used, account_bytes());
    assert_eq!(source.calls.load(Ordering::Relaxed), initial_calls);
    let (short, work) = accounts(frame() + group(&reader, 0) - 1, 5, 0);
    let mut cursor = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), short.clone())
        .unwrap();
    assert_eq!(
        cursor.next_row().unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 4);
    assert_eq!(short.usage().used, account_bytes() + frame());
    assert_eq!(source.calls.load(Ordering::Relaxed), initial_calls);
    assert_eq!(cursor.next_row().unwrap_err().code, "CURSOR_FENCED");
    let (exact, work) = accounts(frame() + group(&reader, 0), 5, 0);
    let operation = LazyReadOperationObserver::new();
    let mut cursor = reader
        .governed_lazy_cursor_from(
            &lower(0),
            Some(operation.clone()),
            work.clone(),
            exact.clone(),
        )
        .unwrap();
    let row = cursor.next_row().unwrap().unwrap();
    assert_eq!(row.header().resource_id, lower(0));
    assert_eq!(exact.usage().peak, exact.usage().limit);
    assert_eq!(
        exact.usage().used,
        account_bytes() + frame() + retained(&reader, 0)
    );
    assert_eq!(operation.receipt().lazy.payload_read_bytes, 0);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
    drop(cursor);
    assert_eq!(exact.usage().used, account_bytes() + retained(&reader, 0));
    drop(row);
    assert_eq!(exact.usage().used, account_bytes());
    drop(work);
    assert_eq!(exact.usage().used, 0);
}

#[test]
fn governed_cursor_groups_are_loaded_once_and_old_heap_rows_retain_their_owner() {
    let (reader, _) = reader(rows(8), false);
    let (memory, work) = accounts(1024 * 1024, 9, 0);
    let operation = LazyReadOperationObserver::new();
    let mut cursor = reader
        .governed_lazy_cursor_from(
            &lower(0),
            Some(operation.clone()),
            work.clone(),
            memory.clone(),
        )
        .unwrap();
    let mut old = Vec::new();
    for i in 0..4 {
        let row = cursor.next_row().unwrap().unwrap();
        assert_eq!(row.header().resource_id, lower(i));
        old.push(row);
    }
    let latest = cursor.next_row().unwrap().unwrap();
    assert_eq!(latest.header().resource_id, lower(4));
    assert_eq!(
        memory.usage().used,
        account_bytes() + frame() + retained(&reader, 0) + retained(&reader, 1)
    );
    assert_eq!(operation.receipt().lazy.metadata_read_calls, 2);
    drop(old);
    assert_eq!(
        memory.usage().used,
        account_bytes() + frame() + retained(&reader, 1)
    );
    for i in 5..8 {
        assert_eq!(
            cursor.next_row().unwrap().unwrap().header().resource_id,
            lower(i)
        );
    }
    assert!(cursor.next_row().unwrap().is_none());
    assert!(cursor.next_row().unwrap().is_none());
    assert_eq!(operation.receipt().lazy.metadata_read_calls, 2);
    drop(cursor);
    assert_eq!(memory.usage().used, account_bytes() + retained(&reader, 1));
    drop(latest);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn governed_cursor_work_short_and_mismatched_account_refuse_without_source_read() {
    let (reader, source) = reader(rows(4), false);
    let calls = source.calls.load(Ordering::Relaxed);
    let (memory, work) = accounts(1024 * 1024, 4, 0);
    let unrelated = SharedMemoryBudget::new(1024 * 1024);
    assert_eq!(
        reader
            .governed_lazy_cursor_from(&lower(0), None, work.clone(), unrelated.clone())
            .unwrap_err()
            .code,
        "CURSOR_BUDGET_CONTRACT"
    );
    assert_eq!(unrelated.usage().used, 0);
    let mut cursor = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
        .unwrap();
    assert_eq!(cursor.next_row().unwrap_err().code, "BUDGET_EXCEEDED");
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 3);
    assert_eq!(memory.usage().used, account_bytes() + frame());
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn governed_cursor_materialization_has_exact_logical_io_and_owned_result_lifetime() {
    for io in [1023, 1024] {
        let (reader, source) = reader(rows(4), false);
        let (memory, work) = accounts(1024 * 1024, 5, io);
        let operation = LazyReadOperationObserver::new();
        let mut cursor = reader
            .governed_lazy_cursor_from(
                &lower(0),
                Some(operation.clone()),
                work.clone(),
                memory.clone(),
            )
            .unwrap();
        let row = cursor.next_row().unwrap().unwrap();
        let calls = source.calls.load(Ordering::Relaxed);
        let result = row.materialize_with(|value| (value.resource_id, value.payload));
        if io == 1023 {
            assert_eq!(result.unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(source.calls.load(Ordering::Relaxed), calls);
            assert_eq!(operation.receipt().lazy.payload_materializations, 0);
        } else {
            let result = result.unwrap();
            assert_eq!(result.0, lower(0));
            assert_eq!(result.1, vec![b'x'; 1024]);
            assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
            assert!(operation.receipt().lazy.payload_read_bytes > 0);
            assert!(row.materialize().is_err());
            drop(row);
            drop(cursor);
            assert!(memory.usage().used > account_bytes());
            drop(result);
            assert_eq!(memory.usage().used, account_bytes());
            drop(work);
            assert_eq!(memory.usage().used, 0);
        }
        assert!(memory.usage().peak <= memory.usage().limit);
    }
}

#[test]
fn governed_cursor_payload_source_decode_and_extent_compete_in_original_memory() {
    let (reader, source) = reader(rows(4), false);
    let heap_bytes =
        size_of::<PhysicalRow>() + lower(0).as_str().len() + "budget.test".len() + 1024;
    let output = size_of::<Retained<PhysicalRow>>() + 4 * size_of::<usize>() + heap_bytes;
    // This raw fixture is a single 4096-byte page: extent, source and decode
    // reservations coexist. Denial of the last byte precedes backend I/O.
    let required = frame() + retained(&reader, 0) + output + 3 * 4096;
    for (extra, succeeds) in [(required - 1, false), (required, true)] {
        let (memory, work) = accounts(extra, 5, 1024);
        let mut cursor = reader
            .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
            .unwrap();
        let row = cursor.next_row().unwrap().unwrap();
        let calls = source.calls.load(Ordering::Relaxed);
        let result = row.materialize();
        assert_eq!(result.is_ok(), succeeds, "extra={extra}: {result:?}");
        if succeeds {
            assert_eq!(memory.usage().peak, memory.usage().limit);
        } else {
            assert_eq!(source.calls.load(Ordering::Relaxed), calls);
        }
        drop(result);
        drop(row);
        drop(cursor);
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn governed_cursor_source_error_or_panic_fences_state_and_releases_pending_group() {
    for panic in [false, true] {
        let (reader, source) = reader(rows(4), false);
        let (memory, work) = accounts(1024 * 1024, 5, 0);
        let mut cursor = reader
            .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
            .unwrap();
        source.fail.store(!panic, Ordering::Relaxed);
        source.panic_reads.store(panic, Ordering::Relaxed);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| cursor.next_row()));
        if panic {
            assert!(result.is_err());
        } else {
            assert!(result.unwrap().is_err());
        }
        assert_eq!(memory.usage().used, account_bytes() + frame());
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
        let calls = source.calls.load(Ordering::Relaxed);
        assert_eq!(cursor.next_row().unwrap_err().code, "CURSOR_FENCED");
        assert_eq!(source.calls.load(Ordering::Relaxed), calls);
        drop(cursor);
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn governed_cursor_rejects_v2_without_disabling_compatibility_cursors() {
    let (reader, source) = reader(rows(4), true);
    let (memory, work) = accounts(1024 * 1024, 10, 0);
    let calls = source.calls.load(Ordering::Relaxed);
    assert_eq!(
        reader
            .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
            .unwrap_err()
            .code,
        "UNSUPPORTED_COLUMNAR_OPERATION"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 10);
    assert!(
        reader
            .lazy_cursor_from(&lower(0))
            .next_row()
            .unwrap()
            .is_some()
    );
    assert!(
        reader
            .budgeted_lazy_cursor_from(&lower(0), None, work.clone())
            .unwrap()
            .next_row()
            .unwrap()
            .is_some()
    );
}

#[test]
fn governed_cursor_original_deadline_fences_lazy_materialization_and_future_rows() {
    let (reader, source) = reader(rows(4), false);
    let (memory, work) = accounts(1024 * 1024, 5, 1024);
    let mut cursor = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
        .unwrap();
    let row = cursor.next_row().unwrap().unwrap();
    assert!(
        work.with_budget(|work| {
            work.tighten_deadline(Deadline::at(Instant::now() - Duration::from_secs(1)));
            Ok(())
        })
        .is_err()
    );
    let calls = source.calls.load(Ordering::Relaxed);
    assert_eq!(row.materialize().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(cursor.next_row().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(cursor.next_row().unwrap_err().code, "CURSOR_FENCED");
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    drop(cursor);
    drop(row);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn governed_cursor_concurrent_group_owners_compete_through_same_parent() {
    let (reader, source) = reader(rows(4), false);
    let (memory, work) = accounts(
        2 * frame() + retained(&reader, 0) + group(&reader, 0) - 1,
        20,
        0,
    );
    let mut first = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
        .unwrap();
    let mut second = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
        .unwrap();
    let row = first.next_row().unwrap().unwrap();
    let calls = source.calls.load(Ordering::Relaxed);
    assert_eq!(
        second.next_row().unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 14);
    drop(first);
    drop(second);
    assert_eq!(memory.usage().used, account_bytes() + retained(&reader, 0));
    drop(row);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn governed_cursor_full_deferred_header_plans_match_and_ignore_payload_size() {
    let small = rows(4);
    let mut large = small.clone();
    for row in &mut large {
        row.payload.resize(32 * 1024, b'x');
    }
    let (full, _) = reader_mode(small.clone(), false, false);
    let (deferred, _) = reader_mode(small, false, true);
    let (large, _) = reader_mode(large, false, true);
    assert_eq!(
        full.groups[0].governed_header_memory,
        deferred.groups[0].governed_header_memory
    );
    assert_eq!(
        full.groups[0].governed_header_memory,
        large.groups[0].governed_header_memory
    );
    let (memory, work) = accounts(frame() + group(&full, 0), 5, 0);
    let mut cursor = deferred
        .governed_lazy_cursor_from(&lower(3), None, work.clone(), memory.clone())
        .unwrap();
    let row = cursor.next_row().unwrap().unwrap();
    assert_eq!(row.header().resource_id, lower(3));
    assert_eq!(format!("{row:?}"), "GovernedLazyPhysicalRow { .. }");
    assert_eq!(format!("{cursor:?}"), "GovernedLazyRowCursor { .. }");
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
}

#[test]
fn governed_cursor_releases_decode_scratch_while_retaining_live_group_rows() {
    let (reader, _) = reader(rows(4), false);
    let (memory, work) = accounts(1024 * 1024, 5, 0);
    let mut cursor = reader
        .governed_lazy_cursor_from(&lower(0), None, work.clone(), memory.clone())
        .unwrap();
    let row = cursor.next_row().unwrap().unwrap();
    assert!(
        memory.usage().peak > memory.usage().used + 1024,
        "decode scratch remains charged after group publication: {:?}",
        memory.usage()
    );
    println!(
        "owned_group_memory_peak={} retained={} scratch_released={}",
        memory.usage().peak,
        memory.usage().used,
        memory.usage().peak - memory.usage().used
    );
    drop(cursor);
    assert!(memory.usage().used > account_bytes());
    assert_eq!(row.header().resource_id, lower(0));
    drop(row);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}
