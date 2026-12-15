fn prepared_advance_retirement(
    runtime: &mut crate::encrypted_runtime::EncryptedWalRuntime,
    name: &str,
) -> crate::EncryptedWalRetirement {
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Advance)
        .unwrap();
    let anchor = planned_anchor(plan.frozen_head(), name);
    let prepared = runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap()
}

#[test]
fn exact_retirement_survives_foreground_append_rotation_and_is_idempotent() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"retired-prefix").unwrap(), 1);
    runtime.rotate().unwrap();

    let retirement = prepared_advance_retirement(&mut runtime, "exact-retirement");
    let debug = format!("{retirement:?}");
    assert!(debug.contains("objects: 2"));
    assert!(!debug.contains(KEY));
    assert!(!debug.contains(root.path().to_string_lossy().as_ref()));

    assert_eq!(runtime.append(b"preserved-suffix").unwrap(), 2);
    runtime.rotate().unwrap();
    let directory = root.path().join("wal");
    for id in 1..=4 {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    let unrelated_high_water = files::encrypted_segment_path(&directory, 999_999);
    std::fs::copy(
        files::encrypted_segment_path(&directory, 1),
        &unrelated_high_water,
    )
    .unwrap();

    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 2);
    assert_eq!(report.deleted_witnesses, 2);
    assert_eq!(report.pending_files, 0);
    assert!(!report.directory_sync_pending);
    for id in 1..=2 {
        assert!(!files::encrypted_segment_path(&directory, id).exists());
        assert!(!files::encrypted_witness_path(&directory, id).exists());
    }
    for id in 3..=4 {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    assert!(unrelated_high_water.exists());

    let retry = retirement.reclaim().unwrap();
    assert_eq!(retry, crate::EncryptedReclaimReport::default());
    let mut records = Vec::new();
    runtime
        .visit_authenticated_records(|frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(records, [(2, b"preserved-suffix".to_vec())]);
}

#[test]
fn expired_retirement_deletes_nothing_and_capability_remains_reusable() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, Arc::new(provider)),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"expired-retirement").unwrap(), 1);
    runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut runtime, "expired-retirement");
    let directory = root.path().join("wal");
    let retired_paths = [
        files::encrypted_segment_path(&directory, 1),
        files::encrypted_witness_path(&directory, 1),
        files::encrypted_segment_path(&directory, 2),
        files::encrypted_witness_path(&directory, 2),
    ];
    assert!(retired_paths.iter().all(|path| path.exists()));

    let error = retirement
        .reclaim_until(Deadline::after(std::time::Duration::ZERO))
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert!(retired_paths.iter().all(|path| path.exists()));

    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 2);
    assert_eq!(report.deleted_witnesses, 2);
    assert!(retired_paths.iter().all(|path| !path.exists()));
}

#[test]
fn refresh_retirement_does_not_collect_preserved_current_or_older_orphans() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"initial-history").unwrap(), 1);
    runtime
        .advance_retention(planned_anchor(1, "initial-history"))
        .unwrap();
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap();
    assert_eq!(runtime.append(b"same-current-suffix").unwrap(), 2);
    let anchor = planned_anchor(1, "refreshed-history");
    let prepared = runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let retirement = runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap();
    let directory = root.path().join("wal");
    let before = std::fs::read_dir(&directory).unwrap().count();

    let report = retirement.reclaim().unwrap();
    assert_eq!(report, crate::EncryptedReclaimReport::default());
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), before);
    for id in 1..=3 {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    let mut records = Vec::new();
    runtime
        .visit_authenticated_records(|frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(records, [(2, b"same-current-suffix".to_vec())]);
}

#[test]
fn exact_retirement_skips_multiple_prepublication_suffix_rotations() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"frozen-prefix").unwrap(), 1);
    runtime.rotate().unwrap();
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Advance)
        .unwrap();
    assert_eq!(runtime.append(b"first-suffix").unwrap(), 2);
    runtime.rotate().unwrap();
    assert_eq!(runtime.append(b"second-suffix").unwrap(), 3);
    runtime.rotate().unwrap();

    let anchor = planned_anchor(1, "multiple-suffix");
    let prepared = runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let retirement = runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap();
    let directory = root.path().join("wal");
    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 2);
    assert_eq!(report.deleted_witnesses, 2);
    for id in [1, 4] {
        assert!(!files::encrypted_segment_path(&directory, id).exists());
        assert!(!files::encrypted_witness_path(&directory, id).exists());
    }
    for id in [2, 3, 5] {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    let mut records = Vec::new();
    runtime
        .visit_authenticated_records(|frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        records,
        [
            (2, b"first-suffix".to_vec()),
            (3, b"second-suffix".to_vec())
        ]
    );
}

#[test]
fn refresh_without_suffix_retires_only_its_empty_parent_current() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"refresh-base").unwrap(), 1);
    runtime
        .advance_retention(planned_anchor(1, "refresh-base"))
        .unwrap();
    let plan = runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Refresh)
        .unwrap();
    let anchor = planned_anchor(1, "refresh-empty");
    let prepared = runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let retirement = runtime
        .publish_prepared_retention_with_retirement(&plan, &anchor, prepared)
        .unwrap();
    let directory = root.path().join("wal");
    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 1);
    assert_eq!(report.deleted_witnesses, 1);
    assert!(files::encrypted_segment_path(&directory, 1).exists());
    assert!(files::encrypted_witness_path(&directory, 1).exists());
    assert!(!files::encrypted_segment_path(&directory, 2).exists());
    assert!(!files::encrypted_witness_path(&directory, 2).exists());
    assert!(files::encrypted_segment_path(&directory, 3).exists());
    assert!(files::encrypted_witness_path(&directory, 3).exists());
}

#[test]
fn exact_retirement_streams_prefix_beyond_one_namespace_quantum() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    for commit_seq in 1..=65_u64 {
        assert_eq!(runtime.append(b"bounded-prefix").unwrap(), commit_seq);
        runtime.rotate().unwrap();
    }
    let retirement = prepared_advance_retirement(&mut runtime, "bounded-prefix");
    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 66);
    assert_eq!(report.deleted_witnesses, 66);
    assert_eq!(report.pending_files, 0);
    let directory = root.path().join("wal");
    for id in 1..=66 {
        assert!(!files::encrypted_segment_path(&directory, id).exists());
        assert!(!files::encrypted_witness_path(&directory, id).exists());
    }
    assert!(files::encrypted_segment_path(&directory, 67).exists());
    assert!(files::encrypted_witness_path(&directory, 67).exists());
}

#[test]
fn exact_retirement_unknown_member_and_identity_replacement_delete_nothing() {
    for corruption in ["unknown", "replacement"] {
        let (root, config, governor, memory, provider) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(provider);
        let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
        )
        .unwrap();
        assert_eq!(runtime.append(b"validation-prefix").unwrap(), 1);
        runtime.rotate().unwrap();
        let retirement = prepared_advance_retirement(&mut runtime, corruption);
        let directory = root.path().join("wal");
        match corruption {
            "unknown" => std::fs::write(directory.join("operator-note"), b"unknown").unwrap(),
            "replacement" => {
                let path = files::encrypted_segment_path(&directory, 1);
                let mut bytes = std::fs::read(&path).unwrap();
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::write(path, bytes).unwrap();
            }
            _ => unreachable!(),
        }

        assert!(retirement.reclaim().is_err(), "{corruption}");
        for id in 1..=3 {
            assert!(
                files::encrypted_segment_path(&directory, id).exists(),
                "{corruption}/{id}"
            );
            assert!(
                files::encrypted_witness_path(&directory, id).exists(),
                "{corruption}/{id}"
            );
        }
        assert_eq!(runtime.append(b"writer-stays-live").unwrap(), 2);
    }
}

#[test]
fn exact_retirement_partial_fault_is_retryable_without_fencing_writer() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let hooks = Hooks::default();
    let controller = hooks.controller.clone();
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        hooks,
    )
    .unwrap();
    assert_eq!(runtime.append(b"partial-prefix").unwrap(), 1);
    runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut runtime, "partial-retry");
    controller
        .arm(FaultPoint::V4ReclaimDeleted, 1, FaultAction::Error)
        .unwrap();
    let error = retirement.reclaim().unwrap_err();
    assert_eq!(error.code, "INJECTED_IO_ERROR");
    assert!(controller.was_triggered());
    assert_eq!(runtime.append(b"writer-after-partial").unwrap(), 2);

    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments + report.deleted_witnesses, 3);
    assert_eq!(report.pending_files, 0);
    let directory = root.path().join("wal");
    for id in 1..=2 {
        assert!(!files::encrypted_segment_path(&directory, id).exists());
        assert!(!files::encrypted_witness_path(&directory, id).exists());
    }
    assert!(files::encrypted_segment_path(&directory, 3).exists());
    assert!(files::encrypted_witness_path(&directory, 3).exists());
    assert_eq!(retirement.reclaim().unwrap(), crate::EncryptedReclaimReport::default());
}

#[test]
fn exact_retirement_retries_directory_sync_after_all_files_are_gone() {
    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let hooks = Hooks::default();
    let controller = hooks.controller.clone();
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        hooks,
    )
    .unwrap();
    assert_eq!(runtime.append(b"sync-pending-prefix").unwrap(), 1);
    runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut runtime, "sync-pending-retry");
    controller
        .arm(
            FaultPoint::V4ExactReclaimBeforeDirectorySync,
            1,
            FaultAction::Error,
        )
        .unwrap();
    let pending = retirement.reclaim().unwrap();
    assert_eq!(pending.deleted_segments, 2);
    assert_eq!(pending.deleted_witnesses, 2);
    assert!(pending.directory_sync_pending);

    controller
        .arm(
            FaultPoint::V4ReclaimDirectorySynced,
            1,
            FaultAction::Error,
        )
        .unwrap();
    assert_eq!(retirement.reclaim().unwrap_err().code, "INJECTED_IO_ERROR");
    assert!(controller.was_triggered());
    assert_eq!(runtime.append(b"writer-after-sync-retry").unwrap(), 2);
    assert_eq!(retirement.reclaim().unwrap(), crate::EncryptedReclaimReport::default());
}

#[test]
#[cfg(unix)]
fn exact_retirement_root_and_symlink_drift_delete_nothing() {
    use std::os::unix::fs::symlink;

    let (root, config, governor, memory, provider) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(provider);
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    assert_eq!(runtime.append(b"drift-prefix").unwrap(), 1);
    runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut runtime, "drift");
    let directory = root.path().join("wal");
    let database_identity = root.path().join("DATABASE_ID");
    let original_identity = std::fs::read(&database_identity).unwrap();
    let mut changed_identity = original_identity.clone();
    *changed_identity.last_mut().unwrap() ^= 1;
    std::fs::write(&database_identity, changed_identity).unwrap();
    assert_eq!(retirement.reclaim().unwrap_err().code, "INCOMPATIBLE_FORMAT");
    std::fs::write(&database_identity, original_identity).unwrap();

    let unknown = directory.join("operator-link");
    symlink(files::encrypted_segment_path(&directory, 1), &unknown).unwrap();
    assert!(retirement.reclaim().is_err());
    for id in 1..=3 {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    std::fs::remove_file(unknown).unwrap();
    let report = retirement.reclaim().unwrap();
    assert_eq!(report.deleted_segments, 2);
    assert_eq!(report.deleted_witnesses, 2);
}

#[cfg(unix)]
const EXACT_RETIREMENT_WORKER: &str =
    "encrypted_segment_files::tests::process_exact_retirement_worker";
#[cfg(unix)]
const EXACT_RETIREMENT_POINTS: [FaultPoint; 4] = [
    FaultPoint::V4ReclaimBeforeDelete,
    FaultPoint::V4ReclaimDeleted,
    FaultPoint::V4ExactReclaimBeforeDirectorySync,
    FaultPoint::V4ReclaimDirectorySynced,
];

#[test]
#[cfg(unix)]
fn process_exact_retirement_fault_matrix() {
    for (index, point) in EXACT_RETIREMENT_POINTS.iter().enumerate() {
        for mode in ["error", "panic", "exit", "term", "kill"] {
            let (root, _, _, _, _) = fixture();
            let canonical_root = root.path().canonicalize().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(EXACT_RETIREMENT_WORKER)
                .arg("--test-threads=1")
                .env("COGNIVIUM_V4_EXACT_RETIREMENT_ROOT", &canonical_root)
                .env("COGNIVIUM_V4_EXACT_RETIREMENT_POINT", index.to_string())
                .env(
                    "COGNIVIUM_V4_EXACT_RETIREMENT_MODE",
                    if matches!(mode, "term" | "kill") {
                        "pause"
                    } else {
                        mode
                    },
                );
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = match mode {
                "term" | "kill" => {
                    wait_for_pause_marker(
                        &mut child,
                        &canonical_root.join("exact-retirement-pause"),
                    )
                    .unwrap_or_else(|error| {
                        panic!("exact retirement pause at {point:?}/{mode}: {error}")
                    });
                    signal_and_wait(
                        &mut child,
                        if mode == "term" {
                            ChildSignal::Terminate
                        } else {
                            ChildSignal::Kill
                        },
                    )
                    .unwrap()
                }
                _ => child.wait().unwrap(),
            };
            match mode {
                "error" => assert_eq!(status.code(), Some(88), "{point:?}/{mode}"),
                "panic" => assert_eq!(status.code(), Some(87), "{point:?}/{mode}"),
                "exit" => assert_eq!(status.code(), Some(86), "{point:?}/{mode}"),
                "term" => assert_eq!(status.signal(), Some(15), "{point:?}/{mode}"),
                "kill" => assert_eq!(status.signal(), Some(9), "{point:?}/{mode}"),
                _ => unreachable!(),
            }

            let config = WalConfig::default();
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
            let provider = Arc::new(FakeProvider::default());
            let (mut reopened, _) =
                crate::encrypted_runtime::EncryptedWalRuntime::open_existing(
                    &canonical_root,
                    runtime_resources(config, governor, memory, provider),
                    Hooks::default(),
                    |_| Ok(()),
                )
                .unwrap();
            assert_eq!(reopened.head(), 1, "{point:?}/{mode}");
            assert_eq!(
                reopened.retention_anchor().map(|anchor| anchor.commit_seq),
                Some(1),
                "{point:?}/{mode}"
            );
            assert_eq!(
                reopened.append(b"after-process-retirement").unwrap(),
                2,
                "{point:?}/{mode}"
            );
        }
    }
}

#[test]
#[cfg(unix)]
fn process_exact_retirement_worker() {
    let Some(root) = std::env::var_os("COGNIVIUM_V4_EXACT_RETIREMENT_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let index: usize = std::env::var("COGNIVIUM_V4_EXACT_RETIREMENT_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let mode = std::env::var("COGNIVIUM_V4_EXACT_RETIREMENT_MODE").unwrap();
    write_runtime_root(&root);
    let config = WalConfig::default();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let provider = Arc::new(FakeProvider::default());
    let mut runtime = crate::encrypted_runtime::EncryptedWalRuntime::initialize_empty(
        &root,
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
    )
    .unwrap();
    runtime.append(b"process-retirement-prefix").unwrap();
    runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut runtime, "process-retirement");
    let controller = runtime.fault_controller();
    let point = EXACT_RETIREMENT_POINTS[index];
    match mode.as_str() {
        "error" => controller.arm(point, 1, FaultAction::Error).unwrap(),
        "panic" => controller.arm(point, 1, FaultAction::Panic).unwrap(),
        "exit" => controller.arm(point, 1, FaultAction::Exit).unwrap(),
        "pause" => controller
            .arm_pause(
                point,
                1,
                root.join("exact-retirement-pause"),
                b"paused".to_vec(),
            )
            .unwrap(),
        _ => panic!("unknown exact retirement fault mode"),
    }
    if mode == "panic" {
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| retirement.reclaim()));
        assert!(result.is_err());
        assert!(controller.was_triggered());
        std::process::exit(87);
    }
    let result = retirement.reclaim();
    if mode == "error" {
        if point == FaultPoint::V4ExactReclaimBeforeDirectorySync {
            assert!(result.unwrap().directory_sync_pending);
        } else {
            assert_eq!(result.unwrap_err().code, "INJECTED_IO_ERROR");
        }
        assert!(controller.was_triggered());
        std::process::exit(88);
    }
    result.unwrap();
    panic!("exact retirement process fault did not trigger");
}
