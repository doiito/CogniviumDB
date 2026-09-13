use super::*;

#[test]
fn open_visitor_error_or_unwind_precedes_recovery_sync_and_tail_repair() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    wal.append(1, b"payload").unwrap();
    let current = wal.current_path();
    drop(wal);
    OpenOptions::new()
        .append(true)
        .open(current)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let before = bytes(directory.path());
    for panic in [false, true] {
        let controller = FaultController::default();
        controller
            .arm(FaultPoint::OpenCurrentSync, 1, FaultAction::Error)
            .unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            SegmentedWal::open_with_visitor_and_faults(
                directory.path(),
                config(),
                OpenMode::Existing,
                controller.clone(),
                |_| {
                    assert!(!panic, "visitor cancelled");
                    Err(cognivium_common::StableError::new("VISITOR_BUDGET", "stop"))
                },
            )
        }));
        if panic {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().unwrap_err().code, "VISITOR_BUDGET");
        }
        assert!(!controller.was_triggered());
        assert_eq!(bytes(directory.path()), before);
    }
    let mut seen = 0;
    let wal =
        SegmentedWal::open_with_visitor(directory.path(), config(), OpenMode::Existing, |frame| {
            assert_eq!(frame.payload, b"payload");
            seen += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!((wal.head(), seen), (1, 1));
    assert_eq!(wal.valid_len() + 4, before["WAL-000001.log"].len() as u64);
}

#[test]
fn wal_streaming_visit_matches_collecting_reader_and_never_repairs_or_hides_failure() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    for seq in 1..=21 {
        wal.append(seq, &[seq as u8; 256]).unwrap();
    }
    let current = wal.current_path();
    drop(wal);
    let expected = inspect(directory.path(), &config()).unwrap();
    let mut count = 0_usize;
    let report = visit(directory.path(), &config(), |frame| {
        let other = &expected.frames[count];
        assert_eq!(
            (
                frame.segment_id,
                frame.offset,
                frame.commit_seq,
                frame.format_version,
                frame.payload.as_slice()
            ),
            (
                other.segment_id,
                other.offset,
                other.commit_seq,
                other.format_version,
                other.payload.as_slice()
            )
        );
        count += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!((count, report.recovered_head), (21, 21));
    assert_eq!(report.valid_current_bytes, expected.valid_current_bytes);
    let before = bytes(directory.path());
    let mut calls = 0;
    let error = visit(directory.path(), &config(), |_| {
        calls += 1;
        Err(cognivium_common::StableError::new("CALLER_FAILED", "stop"))
    })
    .unwrap_err();
    assert_eq!((calls, error.code.as_str()), (1, "CALLER_FAILED"));
    assert_eq!(bytes(directory.path()), before);
    OpenOptions::new()
        .append(true)
        .open(current)
        .unwrap()
        .write_all(b"tail")
        .unwrap();
    let before = bytes(directory.path());
    let report = visit(directory.path(), &config(), |_| Ok(())).unwrap();
    assert_eq!(
        report.observed_current_bytes - report.valid_current_bytes,
        4
    );
    assert_eq!(bytes(directory.path()), before);
    let sealed = files::segment_path(&directory.path().join("wal"), 1);
    let mut damaged = fs::read(&sealed).unwrap();
    damaged[40] ^= 1;
    fs::write(sealed, damaged).unwrap();
    assert!(visit(directory.path(), &config(), |_| Ok(())).is_err());
}

#[test]
fn recovery_memory_is_constant_for_streaming_and_owned_by_collected_frames() {
    use cognivium_common::SharedMemoryBudget;

    let directory = tempfile::tempdir().unwrap();
    let payload = vec![7_u8; 400];
    let (mut wal, _) = SegmentedWal::open(directory.path(), 4096).unwrap();
    for sequence in 1..=3 {
        wal.append(sequence, &payload).unwrap();
    }
    drop(wal);

    let reader = crate::recovery_memory::reader_charge_bytes().unwrap();
    let frame = crate::recovery_memory::frame_charge_bytes(payload.len()).unwrap();
    let limit = reader.checked_add(frame * 2).unwrap() - 1;
    let collection_limit = reader + frame * 4;
    let parent = SharedMemoryBudget::new(collection_limit);
    let streaming = WalRecoveryMemory::from_budget(parent.child(limit));
    let mut streaming_config = config();
    streaming_config.recovery_memory_hard_bytes = limit;
    let mut count = 0;
    let report = visit_with_resources_and_context(
        directory.path(),
        &streaming_config,
        &default_governor().unwrap(),
        &streaming,
        IoContext::maintenance(),
        |_| {
            count += 1;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!((count, report.recovered_head), (3, 3));
    let streamed = streaming.snapshot();
    assert_eq!(streamed.memory.used, 0);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(streamed.frame_admissions_total, 3);
    assert_eq!(streamed.frames_delivered_total, 3);
    assert_eq!(streamed.rejections_total, 0);
    assert!(streamed.memory.peak >= reader + frame);
    assert!(streamed.memory.peak <= limit);

    let collecting = WalRecoveryMemory::from_budget(parent.child(limit));
    let error = inspect_with_resources(
        directory.path(),
        &streaming_config,
        &default_governor().unwrap(),
        &collecting,
    )
    .unwrap_err();
    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert!(error.retryable);
    let rejected = collecting.snapshot();
    assert_eq!(rejected.frame_admissions_total, 1);
    assert_eq!(rejected.frames_delivered_total, 1);
    assert_eq!(rejected.rejections_total, 1);
    assert_eq!(rejected.memory.used, 0);
    assert_eq!(parent.usage().used, 0);

    let collected = WalRecoveryMemory::from_budget(parent.child(collection_limit));
    let mut collection_config = config();
    collection_config.recovery_memory_hard_bytes = collection_limit;
    let inspection = inspect_with_resources(
        directory.path(),
        &collection_config,
        &default_governor().unwrap(),
        &collected,
    )
    .unwrap();
    assert_eq!(inspection.frames.len(), 3);
    assert_eq!(collected.snapshot().memory.used, frame * 3);
    drop(inspection);
    assert_eq!(collected.snapshot().memory.used, 0);
    assert_eq!(parent.usage().used, 0);
}
