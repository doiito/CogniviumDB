use super::*;

#[test]
fn invalid_caps_bounds_and_unrelated_accounts_do_not_visit_sources_or_work() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(&storage, 1, &[("a", MutationOperation::Put, 1, 64)]);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let (memory, work) = accounts(1000, 4096);
    let observer = ReadOperationObserver::new();
    for invalid in 0..9 {
        let mut requested = request(&memory, &work, 1, 1);
        requested.observer = Some(observer.clone());
        match invalid {
            0 => requested.upper_exclusive = requested.lower_inclusive.clone(),
            1 => requested.after = Some(requested.upper_exclusive.clone()),
            2 => requested.max_rows = 0,
            3 => requested.max_rows = 3,
            4 => requested.max_scanned_ids = 0,
            5 => requested.max_scanned_ids = 3,
            6 => requested.max_materialized_bytes = 0,
            7 => requested.max_materialized_bytes = 1_000_001,
            _ => requested.memory = SharedMemoryBudget::new(1024 * 1024),
        }
        let code = if invalid == 8 {
            "CURSOR_BUDGET_CONTRACT"
        } else {
            "INVALID_RANGE_PAGE"
        };
        assert_eq!(
            snapshot
                .open_governed_id_range(&requested)
                .unwrap_err()
                .code,
            code
        );
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 1000);
        assert_eq!(observer.receipt().source_calls, 0);
    }
}

#[test]
fn exact_and_short_page_bytes_reject_before_offending_payload_without_partial_page() {
    for files in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
        write(
            &storage,
            1,
            &[
                ("a", MutationOperation::Put, 1, 64),
                ("b", MutationOperation::Put, 1, 65),
            ],
        );
        if files {
            storage.checkpoint(CommitSeq(1)).unwrap();
        }
        let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
        let first_bytes = size_of::<PhysicalRow>() + 1 + "owned.range".len() + 64;
        for cap in [first_bytes - 1, first_bytes * 2, first_bytes * 2 + 1] {
            let (memory, work) = accounts(1000, 129);
            let observer = ReadOperationObserver::new();
            let mut requested = request(&memory, &work, 2, 2);
            requested.max_materialized_bytes = cap;
            requested.observer = Some(observer.clone());
            let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
            drop(requested);
            let result = cursor.next_page();
            if cap == first_bytes * 2 + 1 {
                let page = result.unwrap().unwrap();
                assert_eq!(page.rows().len(), 2);
                assert!(cursor.next_page().unwrap().is_none());
                assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
                drop(page);
            } else {
                assert_eq!(result.unwrap_err().code, "STORAGE_LIMIT");
                assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
                assert_eq!(
                    work.snapshot().unwrap().remaining_io_bytes,
                    if cap < first_bytes { 129 } else { 65 }
                );
                if cap < first_bytes {
                    assert_eq!(observer.receipt().resident_calls, 0);
                }
            }
            assert_eq!(memory.usage().used, account_bytes());
        }
    }
}

#[test]
fn work_failure_on_later_page_fences_without_reset_and_keeps_returned_page() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 1, 64),
            ("b", MutationOperation::Put, 1, 64),
        ],
    );
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    for units in [4, 5] {
        let (memory, work) = accounts(units, 128);
        let mut cursor = snapshot
            .open_governed_id_range(&request(&memory, &work.clone(), 1, 1))
            .unwrap();
        let first = cursor.next_page().unwrap().unwrap();
        assert_eq!(rows(&first), vec![("a".into(), 1, 1)]);
        if units == 4 {
            assert_eq!(cursor.next_page().unwrap_err().code, "BUDGET_EXCEEDED");
            assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
            assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 64);
        } else {
            assert_eq!(
                rows(&cursor.next_page().unwrap().unwrap()),
                vec![("b".into(), 1, 1)]
            );
            assert!(cursor.next_page().unwrap().is_none());
        }
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
        drop(cursor);
        drop(work);
        assert!(memory.usage().used > 0);
        drop(first);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn page_container_refusal_happens_before_new_work_and_payload_copy() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(&storage, 1, &[("a", MutationOperation::Put, 1, 64)]);
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let (memory, work) = accounts(1000, 64);
    let observer = ReadOperationObserver::new();
    let mut requested = request(&memory, &work, 1, 1);
    requested.observer = Some(observer.clone());
    let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
    drop(requested);
    let before = work.snapshot().unwrap();
    let competition = memory
        .reserve(
            memory.usage().limit
                - memory.usage().used
                - GovernedIdRangePageBuilder::frame_bytes(1).unwrap()
                + 1,
        )
        .unwrap();
    assert_eq!(
        cursor.next_page().unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
    assert_eq!(work.snapshot().unwrap(), before);
    assert_eq!(observer.receipt().resident_calls, 0);
    drop(competition);
    assert_eq!(memory.usage().used, account_bytes());
}

#[test]
fn later_page_obeys_original_tightened_deadline_without_refresh() {
    let directory = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
    write(
        &storage,
        1,
        &[
            ("a", MutationOperation::Put, 1, 64),
            ("b", MutationOperation::Put, 1, 64),
        ],
    );
    let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
    let (memory, work) = accounts(1000, 128);
    let mut cursor = snapshot
        .open_governed_id_range(&request(&memory, &work, 1, 1))
        .unwrap();
    let first = cursor.next_page().unwrap().unwrap();
    let before = work.snapshot().unwrap();
    assert_eq!(
        work.with_budget(|budget| {
            budget.tighten_deadline(Deadline::after(std::time::Duration::ZERO));
            Ok(())
        })
        .unwrap_err()
        .code,
        "DEADLINE_EXCEEDED"
    );
    assert_eq!(cursor.next_page().unwrap_err().code, "DEADLINE_EXCEEDED");
    assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
    assert_eq!(
        work.snapshot().unwrap().remaining_candidates,
        before.remaining_candidates
    );
    assert_eq!(
        work.snapshot().unwrap().remaining_io_bytes,
        before.remaining_io_bytes
    );
    drop(cursor);
    drop(work);
    drop(first);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn logical_io_refusal_precedes_file_payload_and_fences_the_whole_page() {
    for files in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
        write(&storage, 1, &[("a", MutationOperation::Put, 1, 64)]);
        if files {
            storage.checkpoint(CommitSeq(1)).unwrap();
        }
        let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
        let (memory, work) = accounts(1000, 63);
        let observer = ReadOperationObserver::new();
        let mut requested = request(&memory, &work, 1, 1);
        requested.observer = Some(observer.clone());
        let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
        drop(requested);
        let before = observer.receipt();
        assert_eq!(cursor.next_page().unwrap_err().code, "BUDGET_EXCEEDED");
        assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
        assert_eq!(observer.receipt(), before);
        assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 63);
        assert_eq!(memory.usage().used, account_bytes());
    }
}
