// Writable recovery of a structurally incomplete final witness frame.

#[test]
fn writable_restart_repairs_only_final_partial_witness_frame() {
    for partial in [1, encrypted_witness::FRAME_BYTES / 2, encrypted_witness::FRAME_BYTES - 1] {
        let (root, config, governor, memory, provider) = fixture();
        let directory = root.path().join("wal");
        let mut manifests = EncryptedManifestFiles::initialize(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let segments = EncryptedSegmentFiles::new(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let original = manifest(current.identity().clone());
        current
            .activate(&manifests.publish(&original, &Hooks::default()).unwrap())
            .unwrap();
        current.append(1, b"witnessed", &Hooks::default()).unwrap();
        current.append(2, b"uncertain", &Hooks::default()).unwrap();
        drop(current);
        let witness_path = files::encrypted_witness_path(&directory, 1);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&witness_path)
            .unwrap();
        let physical = file.metadata().unwrap().len()
            - encrypted_witness::FRAME_BYTES as u64
            + partial as u64;
        file.set_len(physical).unwrap();
        file.sync_all().unwrap();
        assert!(segments.recover_current(&original).is_err());
        assert!(segments
            .visit_recovered(&original, &mut |_| Ok(()))
            .is_err());
        let mut visited = Vec::new();
        let staged = segments
            .visit_recovered_writable(&original, &mut |frame| {
                visited.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(visited, [1, 2]);
        assert_eq!(staged.witnessed_head, 1);
        assert_eq!(staged.physical_witness_bytes, physical);
        assert_eq!(staged.complete_witness_bytes, physical - partial as u64);
        let (replacement, next, coverage) = segments
            .restart_writable(&original, &mut manifests, staged, &Hooks::default())
            .unwrap();
        assert_eq!(coverage.witnessed_head, 1);
        assert_eq!(coverage.recovered_head, 2);
        assert_eq!(next.unresolved_commits.len(), 1);
        assert_eq!(next.unresolved_commits[0].first_commit_seq, 2);
        assert_eq!(next.unresolved_commits[0].last_commit_seq, 2);
        assert_ne!(next.current.object_id, original.current.object_id);
        assert_eq!(
            std::fs::metadata(&witness_path).unwrap().len(),
            staged.complete_witness_bytes
        );
        drop(replacement);
        drop(manifests);
        let (_, reopened) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(reopened, next);
        assert_eq!(segments.recover_current(&reopened).unwrap().frames.len(), 0);
        assert_eq!(memory.snapshot().memory.used, 0);

        write_runtime_root(root.path());
        let provider = std::sync::Arc::new(provider);
        let mut visited_again = Vec::new();
        let (runtime, coverage) =
            crate::encrypted_runtime::EncryptedWalRuntime::open_existing_with_resources(
                root.path(),
                runtime_resources(config, governor, memory, provider),
                |frame| {
                    visited_again.push(frame.commit_seq);
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(coverage.recovered_head, 2);
        assert_eq!(visited_again, [1, 2]);
        assert_eq!(runtime.unresolved_commits().len(), 1);
        assert_eq!(runtime.unresolved_commits()[0].segment_id, 1);
        assert_eq!(runtime.unresolved_commits()[0].first_commit_seq, 2);
        assert_eq!(runtime.unresolved_commits()[0].last_commit_seq, 2);
    }
}

#[test]
fn witness_tail_repair_rejects_initial_cut_tag_corruption_and_stale_stage() {
    let (root, config, governor, memory, provider) = fixture();
    let directory = root.path().join("wal");
    let mut manifests = EncryptedManifestFiles::initialize(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
    let original = manifest(current.identity().clone());
    current
        .activate(&manifests.publish(&original, &Hooks::default()).unwrap())
        .unwrap();
    current.append(1, b"confirmed", &Hooks::default()).unwrap();
    current.append(2, b"unconfirmed", &Hooks::default()).unwrap();
    drop(current);
    let path = files::encrypted_witness_path(&directory, 1);
    let original_bytes = std::fs::read(&path).unwrap();
    let header_bytes = crate::encrypted_io::header_slice(&original_bytes)
        .unwrap()
        .len();
    std::fs::write(
        &path,
        &original_bytes[..header_bytes + encrypted_witness::FRAME_BYTES - 1],
    )
    .unwrap();
    assert!(segments
        .visit_recovered_writable(&original, &mut |_| Ok(()))
        .is_err());
    let mut corrupted = original_bytes.clone();
    corrupted[header_bytes + encrypted_witness::FRAME_BYTES - 1] ^= 1;
    std::fs::write(&path, &corrupted).unwrap();
    assert!(segments
        .visit_recovered_writable(&original, &mut |_| Ok(()))
        .is_err());
    let partial_len = original_bytes.len() - encrypted_witness::FRAME_BYTES + 17;
    std::fs::write(&path, &original_bytes[..partial_len]).unwrap();
    let staged = segments
        .visit_recovered_writable(&original, &mut |_| Ok(()))
        .unwrap();
    let mut changed = std::fs::read(&path).unwrap();
    *changed.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &changed).unwrap();
    assert!(segments
        .restart_writable(&original, &mut manifests, staged, &Hooks::default())
        .is_err());
    assert_eq!(std::fs::read(&path).unwrap(), changed);
}

#[test]
fn writable_restart_reconciles_partial_wal_and_witness_tails_together() {
    let (root, config, governor, memory, provider) = fixture();
    let directory = root.path().join("wal");
    let mut manifests = EncryptedManifestFiles::initialize(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
    let original = manifest(current.identity().clone());
    current
        .activate(&manifests.publish(&original, &Hooks::default()).unwrap())
        .unwrap();
    for seq in 1..=3 {
        current.append(seq, &[seq as u8], &Hooks::default()).unwrap();
    }
    drop(current);
    let witness_path = files::encrypted_witness_path(&directory, 1);
    let witness_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&witness_path)
        .unwrap();
    witness_file
        .set_len(witness_file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64 + 11)
        .unwrap();
    witness_file.sync_all().unwrap();
    let segment_path = files::encrypted_segment_path(&directory, 1);
    let segment_file = std::fs::OpenOptions::new()
        .write(true)
        .open(&segment_path)
        .unwrap();
    segment_file
        .set_len(segment_file.metadata().unwrap().len() - 1)
        .unwrap();
    segment_file.sync_all().unwrap();
    let staged = segments
        .visit_recovered_writable(&original, &mut |_| Ok(()))
        .unwrap();
    assert_eq!(staged.witnessed_head, 2);
    assert_eq!(staged.next_commit_seq, 3);
    let (replacement, next, coverage) = segments
        .restart_writable(&original, &mut manifests, staged, &Hooks::default())
        .unwrap();
    assert_eq!((coverage.witnessed_head, coverage.recovered_head), (2, 2));
    assert!(next.unresolved_commits.is_empty());
    assert_eq!(std::fs::metadata(segment_path).unwrap().len(), staged.current_bytes);
    assert_eq!(
        std::fs::metadata(witness_path).unwrap().len(),
        staged.complete_witness_bytes
    );
    drop(replacement);
    assert!(segments.recover_current(&next).unwrap().frames.is_empty());
}

#[cfg(unix)]
const WITNESS_REPAIR_WORKER: &str = "encrypted_segment_files::tests::process_witness_repair_worker";
#[cfg(unix)]
const WITNESS_REPAIR_POINTS: [FaultPoint; 19] = [
    FaultPoint::V4RestartSegmentSynced,
    FaultPoint::V4WitnessTailBeforeTruncate,
    FaultPoint::V4WitnessTailTruncated,
    FaultPoint::V4WitnessTailFileSynced,
    FaultPoint::V4RestartWitnessSynced,
    FaultPoint::V4RestartDirectorySynced,
    FaultPoint::V4SegmentCreated,
    FaultPoint::V4SegmentFileSynced,
    FaultPoint::V4SegmentDirectorySynced,
    FaultPoint::V4WitnessCreated,
    FaultPoint::V4WitnessFileSynced,
    FaultPoint::V4WitnessDirectorySynced,
    FaultPoint::V4SlotFileSynced,
    FaultPoint::V4SlotReplaced,
    FaultPoint::V4SlotDirectorySynced,
    FaultPoint::V4HeadFileSynced,
    FaultPoint::V4HeadReplaced,
    FaultPoint::V4HeadDirectorySynced,
    FaultPoint::V4BeforeMemoryInstall,
];

#[test]
#[cfg(unix)]
fn process_witness_repair_fault_matrix() {
    for (index, point) in WITNESS_REPAIR_POINTS.iter().enumerate() {
        for mode in ["error", "panic", "exit", "term", "kill"] {
            let (root, config, governor, memory, provider) = fixture();
            let canonical_root = root.path().canonicalize().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(WITNESS_REPAIR_WORKER)
                .arg("--test-threads=1")
                .env("COGNIVIUM_V4_WITNESS_REPAIR_ROOT", &canonical_root)
                .env("COGNIVIUM_V4_WITNESS_REPAIR_POINT", index.to_string())
                .env(
                    "COGNIVIUM_V4_WITNESS_REPAIR_MODE",
                    if matches!(mode, "term" | "kill") {
                        "pause"
                    } else {
                        mode
                    },
                );
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = match mode {
                "term" | "kill" => {
                    wait_for_pause_marker(&mut child, &canonical_root.join("witness-pause"))
                        .unwrap_or_else(|error| {
                            panic!("witness repair pause at {point:?}/{mode}: {error}")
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
            let directory = root.path().join("wal");
            let (mut manifests, published) = EncryptedManifestFiles::reopen(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            let segments = EncryptedSegmentFiles::new(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            if published.generation == 1 {
                let staged = segments
                    .visit_recovered_writable(&published, &mut |_| Ok(()))
                    .unwrap();
                assert_eq!(staged.witnessed_head, 1, "{point:?}/{mode}");
                assert_eq!(staged.next_commit_seq, 3, "{point:?}/{mode}");
                let (replacement, next, coverage) = segments
                    .restart_writable(&published, &mut manifests, staged, &Hooks::default())
                    .unwrap();
                assert_eq!((coverage.witnessed_head, coverage.recovered_head), (1, 2));
                assert_eq!(next.unresolved_commits.len(), 1);
                drop(replacement);
            } else {
                assert_eq!(published.generation, 2, "{point:?}/{mode}");
                assert_eq!(published.unresolved_commits.len(), 1);
                assert!(segments.recover_current(&published).unwrap().frames.is_empty());
            }
        }
    }
}

#[test]
#[cfg(unix)]
fn process_witness_repair_worker() {
    let Some(root) = std::env::var_os("COGNIVIUM_V4_WITNESS_REPAIR_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let index: usize = std::env::var("COGNIVIUM_V4_WITNESS_REPAIR_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let mode = std::env::var("COGNIVIUM_V4_WITNESS_REPAIR_MODE").unwrap();
    let point = WITNESS_REPAIR_POINTS[index];
    let directory = root.join("wal");
    let config = WalConfig::default();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let provider = FakeProvider::default();
    let mut manifests = EncryptedManifestFiles::initialize(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let segments = EncryptedSegmentFiles::new(
        &directory,
        &config,
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    let mut current = segments.create_current(seed(1), &Hooks::default()).unwrap();
    let original = manifest(current.identity().clone());
    current
        .activate(&manifests.publish(&original, &Hooks::default()).unwrap())
        .unwrap();
    current.append(1, b"confirmed", &Hooks::default()).unwrap();
    current.append(2, b"uncertain", &Hooks::default()).unwrap();
    drop(current);
    let path = files::encrypted_witness_path(&directory, 1);
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64 + 17)
        .unwrap();
    file.sync_all().unwrap();
    let staged = segments
        .visit_recovered_writable(&original, &mut |_| Ok(()))
        .unwrap();
    let hooks = Hooks::default();
    match mode.as_str() {
        "error" => hooks.controller.arm(point, 1, FaultAction::Error).unwrap(),
        "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
        "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
        "pause" => hooks
            .controller
            .arm_pause(point, 1, root.join("witness-pause"), b"paused".to_vec())
            .unwrap(),
        _ => panic!("unknown witness repair fault mode"),
    }
    if mode == "panic" {
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            segments.restart_writable(&original, &mut manifests, staged, &hooks)
        }));
        assert!(result.is_err());
        assert!(hooks.controller.was_triggered());
        std::process::exit(87);
    }
    let result = segments.restart_writable(&original, &mut manifests, staged, &hooks);
    if mode == "error" {
        assert_eq!(result.err().unwrap().code, "INJECTED_IO_ERROR");
        assert!(hooks.controller.was_triggered());
        std::process::exit(88);
    }
    result.unwrap();
    panic!("witness repair process fault did not trigger");
}
