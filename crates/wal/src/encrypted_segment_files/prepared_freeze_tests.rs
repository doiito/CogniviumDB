#[test]
fn prepared_freeze_is_zero_write_at_boundary_and_rotates_nonempty_current() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    let directory = root.path().join("wal");
    let initial_kms = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    let initial_entries = std::fs::read_dir(&directory).unwrap().count();
    let initial_head = std::fs::read(directory.join("MANIFEST.head")).unwrap();
    assert!(runtime.capture_prepared_freeze().unwrap().is_none());
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        initial_kms
    );
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        initial_entries
    );
    assert_eq!(
        std::fs::read(directory.join("MANIFEST.head")).unwrap(),
        initial_head
    );

    assert_eq!(runtime.append(b"freeze-first").unwrap(), 1);
    let request = runtime.capture_prepared_freeze().unwrap().unwrap();
    let debug = format!("{request:?}");
    assert!(!debug.contains(KEY));
    assert!(!debug.contains(root.path().to_string_lossy().as_ref()));
    let entries_before_prepare = std::fs::read_dir(&directory).unwrap().count();
    let head_before_prepare = std::fs::read(directory.join("MANIFEST.head")).unwrap();
    let generates_before_prepare = provider.generates.load(Ordering::SeqCst);
    let prepared = request.prepare().unwrap();
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before_prepare + 4
    );
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        entries_before_prepare
    );
    assert_eq!(
        std::fs::read(directory.join("MANIFEST.head")).unwrap(),
        head_before_prepare
    );
    let generates_before_publish = provider.generates.load(Ordering::SeqCst);
    runtime.publish_prepared_freeze(prepared).unwrap();
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before_publish
    );
    assert!(runtime.capture_prepared_freeze().unwrap().is_none());
    assert!(runtime.retention_anchor().is_none());
    assert!(runtime.retention_anchor_epoch().is_none());
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(
            crate::EncryptedWalRetentionPlanMode::Advance,
        )
        .unwrap();
    assert_eq!(plan.frozen_head(), 1);
    drop(plan);
    assert_eq!(runtime.append(b"freeze-second").unwrap(), 2);

    drop(runtime);
    let config = WalConfig::default();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let mut records = Vec::new();
    let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
        |frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(reopened.head(), 2);
    assert_eq!(
        records,
        [
            (1, b"freeze-first".to_vec()),
            (2, b"freeze-second".to_vec())
        ]
    );
}

#[test]
fn expired_prepared_freeze_has_zero_kms_or_namespace_side_effects() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"expired-freeze").unwrap(), 1);
    let request = runtime.capture_prepared_freeze().unwrap().unwrap();
    let directory = root.path().join("wal");
    let entries_before = std::fs::read_dir(&directory).unwrap().count();
    let kms_before = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );

    let error = request
        .prepare_until(Deadline::after(std::time::Duration::ZERO))
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), entries_before);
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst),
        ),
        kms_before
    );
    assert_eq!(runtime.append(b"expired-freeze-live").unwrap(), 2);
}

#[test]
fn late_freeze_kms_generate_does_not_renew_deadline() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"late-kms-freeze").unwrap(), 1);
    let request = runtime.capture_prepared_freeze().unwrap().unwrap();
    let directory = root.path().join("wal");
    let entries_before = std::fs::read_dir(&directory).unwrap().count();
    let generates_before = provider.generates.load(Ordering::SeqCst);
    provider.arm_next();
    let prepare_thread = std::thread::spawn(move || {
        request.prepare_until(Deadline::after(std::time::Duration::from_millis(100)))
    });
    provider.wait_until_entered();
    std::thread::sleep(std::time::Duration::from_millis(150));
    provider.release();

    let error = prepare_thread.join().unwrap().unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before + 1
    );
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), entries_before);
    assert_eq!(runtime.append(b"late-kms-freeze-live").unwrap(), 2);
}

#[test]
fn freeze_c3_expiry_preserves_writer_and_installed_current_drops_deadline() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, Arc::new(provider)),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"freeze-c3-parent").unwrap(), 1);
    let expired = runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    let error = runtime
        .publish_prepared_freeze_until(
            expired,
            Deadline::after(std::time::Duration::ZERO),
        )
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(runtime.append(b"freeze-c3-still-live").unwrap(), 2);

    let prepared = runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    let deadline = Deadline::after(std::time::Duration::from_secs(2));
    runtime
        .publish_prepared_freeze_until(prepared, deadline)
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2_100));
    assert_eq!(runtime.append(b"freeze-c3-new-current").unwrap(), 3);
}

#[test]
fn prepared_freeze_kms_gate_releases_runtime_and_append_makes_cas_stale() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"freeze-gate-first").unwrap(), 1);
    let request = runtime.capture_prepared_freeze().unwrap().unwrap();
    let generates_before = provider.generates.load(Ordering::SeqCst);
    provider.arm_next();
    let prepare_thread = std::thread::spawn(move || request.prepare());
    provider.wait_until_entered();
    assert_eq!(runtime.append(b"freeze-gate-second").unwrap(), 2);
    provider.release();
    let prepared = prepare_thread.join().unwrap().unwrap();
    assert_eq!(
        provider.generates.load(Ordering::SeqCst),
        generates_before + 4
    );
    let error = runtime.publish_prepared_freeze(prepared).unwrap_err();
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert!(error.retryable);
    assert_eq!(runtime.append(b"freeze-gate-third").unwrap(), 3);
}

#[test]
fn prepared_freeze_each_kms_failure_leaves_no_files_and_writer_live() {
    for fail_offset in 1..=4 {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"freeze-kms-first").unwrap(), 1);
        let request = runtime.capture_prepared_freeze().unwrap().unwrap();
        let directory = root.path().join("wal");
        let entries_before = std::fs::read_dir(&directory).unwrap().count();
        let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
        provider.fail_generate_offset(fail_offset);
        assert!(request.prepare().is_err(), "offset {fail_offset}");
        assert_eq!(
            std::fs::read_dir(&directory).unwrap().count(),
            entries_before,
            "offset {fail_offset}"
        );
        assert_eq!(
            std::fs::read(directory.join("MANIFEST.head")).unwrap(),
            head_before,
            "offset {fail_offset}"
        );
        assert_eq!(
            runtime.append(b"freeze-kms-second").unwrap(),
            2,
            "offset {fail_offset}"
        );
    }
}

#[test]
fn prepared_freeze_rejects_rotation_orphan_and_cross_owner_before_current_take() {
    for drift in ["rotation", "orphan"] {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"freeze-stale-first").unwrap(), 1);
        let prepared = runtime
            .capture_prepared_freeze()
            .unwrap()
            .unwrap()
            .prepare()
            .unwrap();
        let directory = root.path().join("wal");
        if drift == "rotation" {
            runtime.rotate().unwrap();
        } else {
            std::fs::write(directory.join("WAL-999999.enc"), b"orphan").unwrap();
        }
        let head_before = std::fs::read(directory.join("MANIFEST.head")).unwrap();
        let entries_before = std::fs::read_dir(&directory).unwrap().count();
        let error = runtime.publish_prepared_freeze(prepared).unwrap_err();
        assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE", "{drift}");
        assert!(error.retryable, "{drift}");
        assert_eq!(
            std::fs::read(directory.join("MANIFEST.head")).unwrap(),
            head_before,
            "{drift}"
        );
        assert_eq!(
            std::fs::read_dir(&directory).unwrap().count(),
            entries_before,
            "{drift}"
        );
        assert!(runtime.append(b"freeze-stale-live").is_ok(), "{drift}");
    }

    let (first_root, config, governor, memory, first_provider) = fixture();
    write_runtime_root(first_root.path());
    let mut first = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        first_root.path(),
        runtime_resources(config, governor, memory, Arc::new(first_provider)),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(first.append(b"freeze-owner-first").unwrap(), 1);
    let prepared = first
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    let (second_root, config, governor, memory, second_provider) = fixture();
    write_runtime_root(second_root.path());
    let mut second = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        second_root.path(),
        runtime_resources(config, governor, memory, Arc::new(second_provider)),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(second.append(b"freeze-owner-second").unwrap(), 1);
    let error = second.publish_prepared_freeze(prepared).unwrap_err();
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert!(error.retryable);
    assert_eq!(second.append(b"freeze-owner-live").unwrap(), 2);
}

#[test]
fn prepared_freeze_faults_reopen_only_complete_old_or_new_rotation() {
    for point in [
        FaultPoint::V4SegmentFileSynced,
        FaultPoint::V4WitnessFileSynced,
        FaultPoint::V4SlotFileSynced,
        FaultPoint::V4HeadReplaced,
    ] {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let hooks = Hooks::default();
        let controller = hooks.controller.clone();
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            hooks,
        )
        .unwrap();
        assert_eq!(runtime.append(b"freeze-fault-record").unwrap(), 1);
        let prepared = runtime
            .capture_prepared_freeze()
            .unwrap()
            .unwrap()
            .prepare()
            .unwrap();
        let generates_before_publish = provider.generates.load(Ordering::SeqCst);
        controller.arm(point, 1, FaultAction::Error).unwrap();
        assert_eq!(
            runtime.publish_prepared_freeze(prepared).unwrap_err().code,
            "INJECTED_IO_ERROR",
            "{point:?}"
        );
        assert_eq!(
            provider.generates.load(Ordering::SeqCst),
            generates_before_publish,
            "{point:?}"
        );
        assert_eq!(
            runtime.append(b"freeze-must-reopen").unwrap_err().code,
            "RECOVERY_REQUIRED",
            "{point:?}"
        );
        drop(runtime);

        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let (_, selected) = EncryptedManifestFiles::reopen(
            &root.path().join("wal"),
            &config,
            &governor,
            &memory,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        assert_eq!(
            selected.generation,
            if point == FaultPoint::V4HeadReplaced {
                2
            } else {
                1
            },
            "{point:?}"
        );
        let mut records = Vec::new();
        let (reopened, _) = crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                records.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records, [(1, b"freeze-fault-record".to_vec())]);
        assert!(reopened.retention_anchor().is_none());
        assert!(reopened.retention_anchor_epoch().is_none());
        assert!(reopened.capture_prepared_freeze().unwrap().is_none());
    }
}

#[test]
fn replacement_capacity_remains_reserved_until_witness_directory_sync() {
    for point in [
        FaultPoint::V4SegmentCreated,
        FaultPoint::V4WitnessDirectorySynced,
    ] {
        let (root, config, governor, memory, provider) = fixture();
        let files = EncryptedSegmentFiles::new(
            &root.path().join("wal"),
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let prepared = files.prepare_current(seed(1)).unwrap();
        let competitor = governor.clone();
        let planned = competitor.snapshot().unwrap().capacity;
        assert!(planned.last_required_bytes > 0);
        assert_eq!(planned.reserved_bytes, 0);
        let hooks = Hooks::default();
        std::thread::scope(|scope| {
            let pause = hooks.controller.arm_releasable_pause(point, 1).unwrap();
            let worker = scope.spawn(|| files.create_current_with_prepared(prepared, &hooks));
            assert!(
                pause
                    .wait_until_entered(std::time::Duration::from_secs(30))
                    .unwrap()
            );
            let during = competitor.snapshot().unwrap().capacity;
            let excess = during.last_available_bytes
                - config.capacity_emergency_reserve_bytes
                - planned.last_required_bytes
                + 1;
            let attempt = competitor.reserve_capacity(
                during.last_available_bytes,
                excess,
                config.capacity_emergency_reserve_bytes,
            );
            pause.release();
            let _writer = worker.join().unwrap().unwrap();
            let error = attempt.expect_err("another owner reused reserved replacement capacity");
            assert_eq!(error.code, "DEVICE_CAPACITY", "{point:?}");
            assert_eq!(
                during.reserved_bytes, planned.last_required_bytes,
                "{point:?}"
            );
            assert_eq!(competitor.snapshot().unwrap().capacity.reserved_bytes, 0);
            let _retry = competitor
                .reserve_capacity(
                    during.last_available_bytes,
                    excess,
                    config.capacity_emergency_reserve_bytes,
                )
                .unwrap();
        });
        assert_eq!(competitor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }
}

#[test]
fn replacement_capacity_is_refunded_after_each_physical_fault() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for point in [
        FaultPoint::V4SegmentCreated,
        FaultPoint::V4SegmentFileSynced,
        FaultPoint::V4SegmentDirectorySynced,
        FaultPoint::V4WitnessCreated,
        FaultPoint::V4WitnessFileSynced,
        FaultPoint::V4WitnessDirectorySynced,
    ] {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let (root, config, governor, memory, provider) = fixture();
            let files = EncryptedSegmentFiles::new(
                &root.path().join("wal"),
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let hooks = Hooks::default();
            hooks.controller.arm(point, 1, action).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| files.create_current(seed(1), &hooks)));
            assert!(hooks.controller.was_triggered());
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err()),
                FaultAction::Panic => assert!(result.is_err()),
                FaultAction::Exit => unreachable!(),
            }
            assert_eq!(
                governor.snapshot().unwrap().capacity.reserved_bytes,
                0,
                "{point:?}/{action:?}"
            );
        }
    }
}
