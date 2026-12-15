#[test]
fn reclaim_removes_only_unreferenced_lower_ids_and_temporaries() {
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
    let published = manifest(current.identity().clone());
    let receipt = manifests.publish(&published, &Hooks::default()).unwrap();
    current.activate(&receipt).unwrap();
    drop(current);
    drop(segments.create_current(seed(2), &Hooks::default()).unwrap());
    drop(segments.create_current(seed(3), &Hooks::default()).unwrap());
    let temporary = directory.join(format!(".MANIFEST.head.tmp-{}", "a".repeat(32)));
    std::fs::write(&temporary, b"unpublished").unwrap();

    let report = segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .unwrap();
    assert_eq!(report.deleted_segments, 1);
    assert_eq!(report.deleted_witnesses, 1);
    assert_eq!(report.deleted_temporaries, 1);
    assert_eq!(report.pending_files, 0);
    assert!(!report.directory_sync_pending);
    assert!(!files::encrypted_segment_path(&directory, 2).exists());
    assert!(!files::encrypted_witness_path(&directory, 2).exists());
    assert!(!temporary.exists());
    for id in [1, 3] {
        assert!(files::encrypted_segment_path(&directory, id).exists());
        assert!(files::encrypted_witness_path(&directory, id).exists());
    }
    assert_eq!(
        segments
            .create_current(seed(3), &Hooks::default())
            .err()
            .unwrap()
            .code,
        "WAL_CORRUPT"
    );
    drop(segments.create_current(seed(4), &Hooks::default()).unwrap());
    let repeated = segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .unwrap();
    assert_eq!(repeated.deleted_segments, 1);
    assert_eq!(repeated.deleted_witnesses, 1);
    assert!(files::encrypted_segment_path(&directory, 4).exists());
}

#[test]
fn reclaim_rejects_unknown_namespace_and_untrusted_manifest_before_deletion() {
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
    let current = segments.create_current(seed(1), &Hooks::default()).unwrap();
    let published = manifest(current.identity().clone());
    manifests.publish(&published, &Hooks::default()).unwrap();
    drop(current);
    drop(segments.create_current(seed(2), &Hooks::default()).unwrap());
    drop(segments.create_current(seed(3), &Hooks::default()).unwrap());
    let candidate = files::encrypted_segment_path(&directory, 2);
    let mut forged = published.clone();
    forged.current.object_id = [99; 16];
    assert!(segments
        .reconcile_unreferenced(&forged, &manifests, &Hooks::default())
        .is_err());
    assert!(candidate.exists());
    let unknown = directory.join("MANIFEST-2.enc");
    std::fs::write(&unknown, b"unknown").unwrap();
    assert!(segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .is_err());
    assert!(candidate.exists());
    std::fs::remove_file(&unknown).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&candidate, &unknown).unwrap();
        assert!(segments
            .reconcile_unreferenced(&published, &manifests, &Hooks::default())
            .is_err());
        assert!(candidate.exists());
        std::fs::remove_file(&unknown).unwrap();
    }
    let witness = files::encrypted_witness_path(&directory, 1);
    let original = std::fs::read(&witness).unwrap();
    std::fs::write(&witness, &original[..original.len() - 1]).unwrap();
    assert!(segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .is_err());
    assert!(candidate.exists());
    std::fs::write(&witness, &original).unwrap();
    std::fs::remove_file(directory.join("MANIFEST.head")).unwrap();
    assert!(segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .is_err());
    assert!(candidate.exists());
}

#[test]
fn reclaim_keeps_sealed_and_unresolved_commit_evidence() {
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
    let initial = manifest(current.identity().clone());
    let receipt = manifests.publish(&initial, &Hooks::default()).unwrap();
    current.activate(&receipt).unwrap();
    current.append(1, b"retained", &Hooks::default()).unwrap();
    current.append(2, b"uncertain", &Hooks::default()).unwrap();
    drop(current);
    let witness = files::encrypted_witness_path(&directory, 1);
    let file = std::fs::OpenOptions::new().write(true).open(witness).unwrap();
    file.set_len(file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64)
        .unwrap();
    file.sync_all().unwrap();
    let summary = segments
        .visit_recovered(&initial, &mut |_| Ok(()))
        .unwrap();
    let (replacement, published, _) = segments
        .restart_writable(&initial, &mut manifests, summary, &Hooks::default())
        .unwrap();
    drop(replacement);
    assert_eq!(published.sealed.len(), 1);
    assert_eq!(published.unresolved_commits.len(), 1);
    assert_eq!(published.unresolved_commits[0].segment_id, 1);
    assert_eq!(published.unresolved_commits[0].first_commit_seq, 2);
    assert_eq!(published.unresolved_commits[0].last_commit_seq, 2);
    let report = segments
        .reconcile_unreferenced(&published, &manifests, &Hooks::default())
        .unwrap();
    assert_eq!(report.deleted_segments, 0);
    assert!(files::encrypted_segment_path(&directory, 1).exists());
    assert!(files::encrypted_witness_path(&directory, 1).exists());
}

#[cfg(unix)]
const RECLAIM_WORKER: &str = "encrypted_segment_files::tests::process_reclaim_worker";
#[cfg(unix)]
const RECLAIM_POINTS: [FaultPoint; 3] = [
    FaultPoint::V4ReclaimBeforeDelete,
    FaultPoint::V4ReclaimDeleted,
    FaultPoint::V4ReclaimDirectorySynced,
];

#[test]
#[cfg(unix)]
fn process_reclaim_fault_matrix() {
    for (index, point) in RECLAIM_POINTS.iter().enumerate() {
        for mode in ["error", "panic", "exit", "term", "kill"] {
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
            let current = segments.create_current(seed(1), &Hooks::default()).unwrap();
            manifests
                .publish(&manifest(current.identity().clone()), &Hooks::default())
                .unwrap();
            drop(current);
            drop(manifests);
            drop(segments.create_current(seed(2), &Hooks::default()).unwrap());
            drop(segments.create_current(seed(3), &Hooks::default()).unwrap());
            let canonical_root = root.path().canonicalize().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(RECLAIM_WORKER)
                .arg("--test-threads=1")
                .env("COGNIVIUM_V4_RECLAIM_ROOT", &canonical_root)
                .env("COGNIVIUM_V4_RECLAIM_POINT", index.to_string())
                .env(
                    "COGNIVIUM_V4_RECLAIM_MODE",
                    if matches!(mode, "term" | "kill") {
                        "pause"
                    } else {
                        mode
                    },
                );
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = match mode {
                "term" | "kill" => {
                    wait_for_pause_marker(&mut child, &canonical_root.join("reclaim-pause"))
                        .unwrap_or_else(|error| {
                            panic!("reclaim pause at {point:?}/{mode}: {error}")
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
            let (manifests, published) = EncryptedManifestFiles::reopen(
                &directory,
                &config,
                &governor,
                &memory,
                &provider,
                trusted_root(),
            )
            .unwrap();
            assert_eq!(segments.recover_current(&published).unwrap().frames.len(), 0);
            segments
                .reconcile_unreferenced(&published, &manifests, &Hooks::default())
                .unwrap();
            assert!(!files::encrypted_segment_path(&directory, 2).exists());
            assert!(!files::encrypted_witness_path(&directory, 2).exists());
            assert!(files::encrypted_segment_path(&directory, 3).exists());
            assert!(files::encrypted_witness_path(&directory, 3).exists());
            assert!(segments.create_current(seed(3), &Hooks::default()).is_err());
        }
    }
}

#[test]
#[cfg(unix)]
fn process_reclaim_worker() {
    let Some(root) = std::env::var_os("COGNIVIUM_V4_RECLAIM_ROOT") else {
        return;
    };
    let root = PathBuf::from(root);
    let index: usize = std::env::var("COGNIVIUM_V4_RECLAIM_POINT")
        .unwrap()
        .parse()
        .unwrap();
    let mode = std::env::var("COGNIVIUM_V4_RECLAIM_MODE").unwrap();
    let directory = root.join("wal");
    let config = WalConfig::default();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let provider = FakeProvider::default();
    let (manifests, published) = EncryptedManifestFiles::reopen(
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
    let hooks = Hooks::default();
    let point = RECLAIM_POINTS[index];
    match mode.as_str() {
        "error" => hooks.controller.arm(point, 1, FaultAction::Error).unwrap(),
        "panic" => hooks.controller.arm(point, 1, FaultAction::Panic).unwrap(),
        "exit" => hooks.controller.arm(point, 1, FaultAction::Exit).unwrap(),
        "pause" => hooks
            .controller
            .arm_pause(point, 1, root.join("reclaim-pause"), b"paused".to_vec())
            .unwrap(),
        _ => panic!("unknown reclaim fault mode"),
    }
    if mode == "panic" {
        let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
            segments.reconcile_unreferenced(&published, &manifests, &hooks)
        }));
        assert!(result.is_err());
        assert!(hooks.controller.was_triggered());
        std::process::exit(87);
    }
    let result = segments.reconcile_unreferenced(&published, &manifests, &hooks);
    if mode == "error" {
        assert_eq!(result.err().unwrap().code, "INJECTED_IO_ERROR");
        assert!(hooks.controller.was_triggered());
        std::process::exit(88);
    }
    result.unwrap();
    panic!("reclaim process fault did not trigger");
}
