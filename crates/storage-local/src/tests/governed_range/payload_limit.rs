use super::*;

fn persist(storage: &LocalStorage, mode: &str, seq: u64) {
    match mode {
        "base" => {
            storage.checkpoint(CommitSeq(seq)).unwrap();
        }
        "run" => {
            storage.flush_delta().unwrap();
        }
        "delta" => {}
        _ => unreachable!(),
    }
}

#[test]
fn payload_cap_exact_short_zero_and_none_cover_base_run_delta_before_materialization() {
    for mode in ["base", "run", "delta"] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
        write(&storage, 1, &[("a", MutationOperation::Put, 7, 64)]);
        persist(&storage, mode, 1);
        let snapshot = storage.snapshot(CommitSeq(1)).unwrap();
        for cap in [Some(64), Some(63), Some(0), None] {
            let (memory, work) = accounts(1000, 64);
            let observer = ReadOperationObserver::new();
            let mut requested = request(&memory, &work, 1, 1);
            requested.max_row_payload_bytes = cap;
            requested.observer = Some(observer.clone());
            let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
            drop(requested);
            let before = observer.receipt();
            if cap.is_some_and(|bytes| bytes < 64) {
                assert_eq!(cursor.next_page().unwrap_err().code, "STORAGE_LIMIT");
                assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 64);
                assert_eq!(
                    observer.receipt(),
                    before,
                    "{mode}: payload was read/copied"
                );
                assert_eq!(cursor.next_page().unwrap_err().code, "CURSOR_FENCED");
            } else {
                let page = cursor.next_page().unwrap().unwrap();
                assert_eq!(rows(&page), vec![("a".into(), 1, 7)]);
                assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
                assert!(cursor.next_page().unwrap().is_none());
                assert!(
                    observer.receipt().source_completed_bytes > before.source_completed_bytes
                        || observer.receipt().resident_calls > before.resident_calls
                );
                drop(page);
            }
            drop(cursor);
            assert_eq!(memory.usage().used, account_bytes());
        }
    }
}

#[test]
fn zero_payload_cap_accepts_empty_winner_and_tombstone_progress_only() {
    for mode in ["base", "run", "delta"] {
        let directory = tempfile::tempdir().unwrap();
        let storage = LocalStorage::open_with_config(directory.path(), config()).unwrap();
        write(&storage, 1, &[("a", MutationOperation::Put, 1, 64)]);
        write(
            &storage,
            2,
            &[
                ("a", MutationOperation::Delete, 0, 0),
                ("b", MutationOperation::Put, 0, 0),
            ],
        );
        persist(&storage, mode, 2);
        let snapshot = storage.snapshot(CommitSeq(2)).unwrap();
        let (memory, work) = accounts(1000, 0);
        let mut requested = request(&memory, &work, 1, 1);
        requested.max_row_payload_bytes = Some(0);
        let mut cursor = snapshot.open_governed_id_range(&requested).unwrap();
        drop(requested);
        let mut ids = Vec::new();
        while let Some(page) = cursor.next_page().unwrap() {
            assert_eq!(page.processed_ids(), 1);
            for row in page.rows() {
                assert!(row.payload.is_empty());
                ids.push(row.resource_id.as_str().to_owned());
            }
        }
        assert_eq!(ids, ["b"]);
        assert_eq!(work.snapshot().unwrap().remaining_io_bytes, 0);
        drop(cursor);
        assert_eq!(memory.usage().used, account_bytes());
    }
}
