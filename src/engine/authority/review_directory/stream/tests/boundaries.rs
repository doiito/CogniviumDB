use super::*;

#[test]
fn proof_exact_short_work_io_and_memory_admission_precede_bounded_batch() {
    for (candidates, io, free, succeeds) in [
        (2, 264, 8192, false),
        (3, 263, 8192, false),
        (3, 264, 8191, false),
        (3, 264, 8192, true),
    ] {
        let source = proof_snapshot();
        let (memory, work) = accounts(candidates, io);
        let competitor = memory
            .reserve(memory.usage().limit - memory.usage().used - free)
            .unwrap();
        let before = work.snapshot().unwrap();
        let result = proof::verify(&source, 1, &request(&memory, &work));
        assert_eq!(result.is_ok(), succeeds);
        assert_eq!(source.calls.load(Ordering::SeqCst), usize::from(succeeds));
        if free < 8192 {
            assert_eq!(work.snapshot().unwrap(), before);
        }
        if succeeds {
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
            assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
        }
        drop(competitor);
        drop(work);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn invalid_request_bounds_and_accounts_fail_before_proof_and_empty_root_is_canonical() {
    let source = proof_snapshot();
    let (memory, work) = accounts(100, 1000);
    for case in 0..10 {
        let other = SharedMemoryBudget::new(8192);
        let mut r = request(&memory, &work);
        match case {
            0 => r.tenant = "",
            1 => r.max_rows = 0,
            2 => r.max_rows = 65,
            3 => r.max_scanned_ids = 0,
            4 => r.max_scanned_ids = 4097,
            5 => r.max_materialized_bytes = 0,
            6 => r.max_row_payload_bytes = 0,
            7 => {
                r.first_created_at = 1;
                r.last_created_at = 0;
            }
            8 => r.after = Some("unissued-and-not-canonical"),
            _ => r.memory = &other,
        }
        assert!(matches!(
            open(&source, 1, 1, &r),
            Err(Error::InvalidInput(_))
        ));
        assert_eq!(source.calls.load(Ordering::SeqCst), 0);
        assert_eq!(work.snapshot().unwrap().remaining_candidates, 100);
    }
    proof::verify(&source, 0, &request(&memory, &work)).unwrap();
    assert_eq!(source.calls.load(Ordering::SeqCst), 0);
    assert_eq!(work.snapshot().unwrap().remaining_candidates, 100);
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let mut empty = storage
        .capture_authority(0, 0)
        .unwrap()
        .open_review_directory(&request(&memory, &work))
        .unwrap();
    assert!(empty.next_page().unwrap().is_none());
    assert!(empty.next_page().unwrap().is_none());
    drop(empty);
}

#[test]
fn page_frame_refusal_precedes_new_source_work_and_payload_then_fences() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let mut mutations = proof_mutations(1);
    mutations.push(locator(
        "tenant-stream",
        "one",
        ObservationStatus::ReviewRequired,
        0,
        1,
    ));
    publish(&storage, 1, mutations);
    let (memory, work) = accounts(1000, 10000);
    let observer = ReadOperationObserver::new();
    let mut r = request(&memory, &work);
    r.observer = Some(observer.clone());
    let authority = storage.capture_authority(1, 1).unwrap();
    let mut cursor = authority.open_review_directory(&r).unwrap();
    let before = work.snapshot().unwrap();
    let reads = observer.receipt();
    let competitor = memory
        .reserve(memory.usage().limit - memory.usage().used - page::frame_bytes(2).unwrap() + 1)
        .unwrap();
    assert!(
        matches!(cursor.next_page(),Err(Error::Backpressure{code,..}) if code=="MEMORY_BUDGET_EXCEEDED")
    );
    assert!(matches!(cursor.next_page(), Err(Error::Conflict(_))));
    assert_eq!(work.snapshot().unwrap(), before);
    assert_eq!(observer.receipt(), reads);
    drop(competitor);
    drop(work);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn original_work_exact_and_one_short_deadline_and_last_page_owner_are_cumulative() {
    let root = tempfile::tempdir().unwrap();
    let storage = LocalStorage::open_with_config(root.path(), config()).unwrap();
    let mut mutations = proof_mutations(1);
    for time in 0..2 {
        mutations.push(locator(
            "tenant-stream",
            &format!("row-{time}"),
            ObservationStatus::ReviewRequired,
            time,
            1,
        ));
    }
    publish(&storage, 1, mutations);
    storage.checkpoint(CommitSeq(1)).unwrap();
    let authority = storage.capture_authority(1, 1).unwrap();
    let (probe, account) = accounts(65536, 10000);
    let mut r = request(&probe, &account);
    r.max_rows = 1;
    r.max_scanned_ids = 1;
    collect(&mut authority.open_review_directory(&r).unwrap());
    let used = 65536 - account.snapshot().unwrap().remaining_candidates;
    for candidates in [used - 1, used] {
        let (memory, work) = accounts(candidates, 10000);
        let mut r = request(&memory, &work);
        r.max_rows = 1;
        r.max_scanned_ids = 1;
        let mut cursor = authority.open_review_directory(&r).unwrap();
        let mut pages = Vec::new();
        let mut failed = false;
        loop {
            match cursor.next_page() {
                Ok(Some(page)) => pages.push(page),
                Ok(None) => break,
                Err(_) => {
                    failed = true;
                    assert!(cursor.next_page().is_err());
                    break;
                }
            }
        }
        assert_eq!(failed, candidates < used);
        if !failed {
            assert_eq!(pages.len(), 2);
            assert_eq!(pages[0].snapshot(), 1);
            assert_eq!(pages[0].rows().next().unwrap().id, "row-0");
            assert_eq!(work.snapshot().unwrap().remaining_candidates, 0);
        }
        drop(cursor);
        drop(work);
        if !pages.is_empty() {
            assert!(memory.usage().used > 0);
        }
        drop(pages);
        assert_eq!(memory.usage().used, 0);
    }
    let (memory, work) = accounts(65536, 10000);
    let mut r = request(&memory, &work);
    r.max_rows = 1;
    r.max_scanned_ids = 1;
    let mut cursor = authority.open_review_directory(&r).unwrap();
    let first = cursor.next_page().unwrap().unwrap();
    assert!(
        work.with_budget(|budget| {
            budget.tighten_deadline(Deadline::after(Duration::ZERO));
            Ok(())
        })
        .is_err()
    );
    assert!(matches!(cursor.next_page(), Err(Error::DeadlineExceeded)));
    assert!(matches!(cursor.next_page(), Err(Error::Conflict(_))));
    assert_eq!(first.rows().next().unwrap().id, "row-0");
    drop(cursor);
    drop(work);
    drop(first);
    assert_eq!(memory.usage().used, 0);
}
