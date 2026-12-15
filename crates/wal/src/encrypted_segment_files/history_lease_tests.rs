// Real history ownership prerequisite; current/Control alone are insufficient.
fn captured_history_prerequisites(
    f: &mut AppendPreflightFixture,
) -> (
    crate::EncryptedWalCurrentPrefix,
    crate::EncryptedWalControlVersion,
    crate::EncryptedWalHistoryLease,
) {
    (
        f.runtime.capture_current_prefix().unwrap(),
        f.runtime.capture_control_version().unwrap(),
        f.runtime.capture_history_lease().unwrap(),
    )
}

fn history_lease_reclaim_case(generic: bool) {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime
        .append_without_rotation(b"selected-history")
        .unwrap();
    f.runtime.rotate().unwrap();
    let selected = captured_history_prerequisites(f);
    let directory = f.root.path().join("wal");
    let paths = [
        files::encrypted_segment_path(&directory, 1),
        files::encrypted_witness_path(&directory, 1),
    ];
    let before: Vec<_> = paths.iter().map(|p| std::fs::read(p).unwrap()).collect();
    // A broken reclaim deliberately unlinks the originals. Preserve their
    // actual pre-delete bytes outside the authenticated database namespace.
    let expected_inputs = RetainedControlConsumerRoot(Some(tempfile::tempdir().unwrap()));
    for (path, bytes) in paths.iter().zip(&before) {
        std::fs::write(
            expected_inputs.path().join(path.file_name().unwrap()),
            bytes,
        )
        .unwrap();
    }
    let retirement = prepared_advance_retirement(&mut f.runtime, "history-lease");
    let report = if generic {
        f.runtime.reconcile_unreferenced_segments().unwrap()
    } else {
        retirement.reclaim().unwrap()
    };
    let present: Vec<_> = paths.iter().map(|p| p.is_file()).collect();
    eprintln!("history-lease generic={generic} report={report:?} selected_present={present:?}");
    let control = selected.1.authenticate().unwrap();
    assert_eq!((control.generation(), control.published_head()), (2, 1));
    let mut rows = Vec::new();
    let current = selected
        .0
        .authenticate(|frame| {
            rows.push(frame.commit_seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(current.head(), 1);
    assert!(rows.is_empty());
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
    assert!(
        present.iter().all(|v| *v),
        "selected sealed history lost while snapshot owners live"
    );
    for (path, bytes) in paths.iter().zip(before) {
        assert_eq!(std::fs::read(path).unwrap(), bytes);
    }
    assert!(report.pending_files >= 2);
}

#[test]
fn history_lease_exact_retirement_keeps_selected_sealed_inputs() {
    history_lease_reclaim_case(false);
}

#[test]
fn history_lease_generic_reconcile_keeps_selected_sealed_inputs() {
    history_lease_reclaim_case(true);
}

#[test]
fn history_lease_prepared_publication_observes_late_registration_and_retries_after_drop() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"selected").unwrap();
    f.runtime.rotate().unwrap();
    let plan = f
        .runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Advance)
        .unwrap();
    let anchor = planned_anchor(plan.frozen_head(), "prepared-before-pin");
    let prepared = f
        .runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let lease = f.runtime.capture_history_lease().unwrap();
    assert_eq!(lease.head(), 1);
    assert_eq!(f.files(), before);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let retirement = f
        .runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap();
    let report = retirement.reclaim().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (0, 0, 4)
    );
    drop(lease);
    let report = retirement.reclaim().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (2, 2, 0)
    );
    assert_eq!(
        retirement.reclaim().unwrap(),
        crate::EncryptedReclaimReport::default()
    );
    assert_eq!(f.runtime.append(b"ordinary suffix").unwrap(), 2);
}

#[test]
fn history_lease_new_capture_after_publication_does_not_repin_retired_prefix() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"old").unwrap();
    f.runtime.rotate().unwrap();
    let old = f.runtime.capture_history_lease().unwrap();
    let retirement = prepared_advance_retirement(&mut f.runtime, "before-new-capture");
    let new = f.runtime.capture_history_lease().unwrap();
    assert_eq!(retirement.reclaim().unwrap().pending_files, 4);
    drop(old);
    let report = retirement.reclaim().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (2, 2, 0)
    );
    assert_eq!(new.head(), 1);
    assert_eq!(f.runtime.append(b"new").unwrap(), 2);
}

#[test]
fn history_lease_overlapping_snapshots_survive_append_rotation_and_out_of_order_drop() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"one").unwrap();
    f.runtime.rotate().unwrap();
    let a = f.runtime.capture_history_lease().unwrap();
    f.runtime.append(b"two").unwrap();
    f.runtime.rotate().unwrap();
    let b = f.runtime.capture_history_lease().unwrap();
    assert_eq!((a.head(), b.head()), (1, 2));
    let retirement = prepared_advance_retirement(&mut f.runtime, "overlapping-pins");
    assert_eq!(retirement.reclaim().unwrap().pending_files, 6);
    drop(a);
    assert_eq!(retirement.reclaim().unwrap().pending_files, 6);
    assert_eq!(f.runtime.append(b"three").unwrap(), 3);
    drop(b);
    let report = retirement.reclaim().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (3, 3, 0)
    );
    assert_eq!(f.runtime.head(), 3);
    assert!(!f.runtime.is_fenced());
}

#[test]
fn history_lease_generic_reclaim_removes_unrelated_objects_outside_selected_interval() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"selected").unwrap();
    f.runtime.rotate().unwrap();
    let lease = f.runtime.capture_history_lease().unwrap();
    let directory = f.root.path().join("wal");
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    drop(
        segments
            .create_current(seed(50), &Hooks::default())
            .unwrap(),
    );
    drop(
        segments
            .create_current(seed(60), &Hooks::default())
            .unwrap(),
    );
    let _retirement = prepared_advance_retirement(&mut f.runtime, "range-not-all-files");
    let report = f.runtime.reconcile_unreferenced_segments().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (2, 2, 4)
    );
    for id in [50, 60] {
        assert!(!files::encrypted_segment_path(&directory, id).exists());
    }
    assert!(files::encrypted_segment_path(&directory, 1).exists());
    drop(lease);
    let report = f.runtime.reconcile_unreferenced_segments().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (2, 2, 0)
    );
}

#[test]
fn history_lease_reclaim_faults_and_unwind_never_hold_or_poison_registry_lock() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        f.runtime.append(b"retained through fault").unwrap();
        f.runtime.rotate().unwrap();
        let lease = f.runtime.capture_history_lease().unwrap();
        let retirement = prepared_advance_retirement(&mut f.runtime, "pin-fault");
        f.runtime
            .fault_controller()
            .arm(FaultPoint::V4ExactReclaimBeforeDirectorySync, 1, action)
            .unwrap();
        let result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| retirement.reclaim()));
        match action {
            FaultAction::Error => {
                let report = result.unwrap().unwrap();
                assert_eq!(report.pending_files, 4);
                assert!(report.directory_sync_pending);
            }
            FaultAction::Panic => assert!(result.is_err()),
            _ => unreachable!(),
        }
        let another = f.runtime.capture_history_lease().unwrap();
        assert_eq!(retirement.reclaim().unwrap().pending_files, 4);
        assert_eq!(f.runtime.append(b"after fault").unwrap(), 2);
        drop(lease);
        drop(another);
        assert_eq!(retirement.reclaim().unwrap().pending_files, 0);
    }
}

#[test]
fn history_lease_cancellation_and_unwind_release_pin_but_keep_actual_registry_charge() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"retained until unwind").unwrap();
    f.runtime.rotate().unwrap();
    let baseline = f.memory.snapshot().memory.used;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lease = f.runtime.capture_history_lease().unwrap();
        panic!("actual lease caller unwind");
    }));
    assert!(result.is_err());
    assert!(f.memory.snapshot().memory.used > baseline);
    let retirement = prepared_advance_retirement(&mut f.runtime, "released-by-unwind");
    let report = retirement.reclaim().unwrap();
    assert_eq!(
        (
            report.deleted_segments,
            report.deleted_witnesses,
            report.pending_files
        ),
        (2, 2, 0)
    );
    let memory = f.memory.clone();
    drop(retirement);
    drop(retained.0.take().unwrap());
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn history_lease_first_capture_pressure_has_zero_provider_namespace_and_retained_charge() {
    let needed = {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        let before = f.memory.snapshot().memory.used;
        let _lease = f.runtime.capture_history_lease().unwrap();
        f.memory.snapshot().memory.used - before
    };
    for short in [true, false] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        let before = f.memory.snapshot().memory.used;
        let held = f
            .memory
            .reserve_adapter_decode(
                f.config.recovery_memory_hard_bytes - before - needed + usize::from(short),
            )
            .unwrap();
        let admitted = f.memory.snapshot().memory.used;
        let files = f.files();
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        let result = f.runtime.capture_history_lease();
        if short {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(f.memory.snapshot().memory.used, admitted);
        } else {
            let lease = result.unwrap();
            assert_eq!(
                f.memory.snapshot().memory.used,
                f.config.recovery_memory_hard_bytes
            );
            drop(lease);
        }
        assert_eq!(f.files(), files);
        assert!(!f.runtime.is_fenced());
        drop(held);
        f.provider.forbid_calls.store(false, Ordering::SeqCst);
        assert_eq!(f.runtime.append(b"normal retry").unwrap(), 1);
    }
}

#[test]
fn history_lease_actual_reclaim_decrypt_pause_allows_new_capture_and_ordinary_append() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"old prefix").unwrap();
    f.runtime.rotate().unwrap();
    let original = f.runtime.capture_history_lease().unwrap();
    let retirement = prepared_advance_retirement(&mut f.runtime, "concurrent-reclaim-pin");
    let provider = f.provider.clone();
    provider.arm_next_decrypt();
    let runtime = &mut f.runtime;
    let (early, report, new) = std::thread::scope(|scope| {
        let _release = ReleasePrefixProvider(provider.clone());
        let reclaim = scope.spawn(move || retirement.reclaim());
        provider.wait_until_entered();
        let (done, receiver) = std::sync::mpsc::channel();
        let foreground = scope.spawn(move || {
            let lease = runtime.capture_history_lease().unwrap();
            let head = runtime
                .append_without_rotation(b"independent foreground")
                .unwrap();
            done.send(head).unwrap();
            lease
        });
        let early = receiver.recv_timeout(std::time::Duration::from_secs(5));
        provider.release();
        let report = reclaim.join().unwrap().unwrap();
        let new = foreground.join().unwrap();
        (early, report, new)
    });
    assert_eq!(early.unwrap(), 2);
    assert_eq!(report.pending_files, 4);
    assert_eq!((original.head(), new.head(), f.runtime.head()), (1, 1, 2));
    assert!(!f.runtime.is_fenced());
}

#[test]
fn history_lease_actual_reclaim_provider_denial_preserves_pins_and_original_retry() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"provider failure").unwrap();
    f.runtime.rotate().unwrap();
    let lease = f.runtime.capture_history_lease().unwrap();
    let retirement = prepared_advance_retirement(&mut f.runtime, "provider-failure-pin");
    let before = f.files();
    f.provider.deny_decrypt_at.store(
        f.provider.decrypts.load(Ordering::SeqCst) + 1,
        Ordering::SeqCst,
    );
    assert!(retirement.reclaim().is_err());
    assert_eq!(f.files(), before);
    assert!(!f.runtime.is_fenced());
    f.provider.deny_decrypt_at.store(0, Ordering::SeqCst);
    assert_eq!(retirement.reclaim().unwrap().pending_files, 4);
    drop(lease);
    assert_eq!(retirement.reclaim().unwrap().pending_files, 0);
}
