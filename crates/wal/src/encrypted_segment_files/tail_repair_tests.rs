// Focused v4 torn-tail recovery and process-fault checks.

#[cfg(unix)]
const REPAIR_POINTS: [FaultPoint; 19] = [
    FaultPoint::V4TailBeforeTruncate,
    FaultPoint::V4TailTruncated,
    FaultPoint::V4TailFileSynced,
    FaultPoint::V4RestartSegmentSynced,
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
fn writable_restart_repairs_only_incomplete_tail_after_witness() {
    for case in ["empty", "witnessed", "extra"] {
        let (root, config, governor, memory, provider) = fixture();
        let root = RetainedControlConsumerRoot(Some(root));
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
        let mut old = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let first = manifest(old.identity().clone());
        old.activate(&manifests.publish(&first, &Hooks::default()).unwrap())
            .unwrap();
        let count = match case {
            "empty" => 1,
            "witnessed" => 2,
            _ => 3,
        };
        for seq in 1..=count {
            old.append(seq, &[seq as u8], &Hooks::default()).unwrap();
        }
        drop(old);
        drop(manifests);
        let witness_path = files::encrypted_witness_path(&directory, 1);
        let witness_file = std::fs::OpenOptions::new()
            .write(true)
            .open(witness_path)
            .unwrap();
        let removed_frames = if case == "extra" { 2 } else { 1 };
        witness_file
            .set_len(
                witness_file.metadata().unwrap().len()
                    - removed_frames * encrypted_witness::FRAME_BYTES as u64,
            )
            .unwrap();
        witness_file.sync_all().unwrap();
        let segment_path = files::encrypted_segment_path(&directory, 1);
        let segment_file = std::fs::OpenOptions::new()
            .write(true)
            .open(&segment_path)
            .unwrap();
        let physical = segment_file.metadata().unwrap().len() - 1;
        segment_file.set_len(physical).unwrap();
        segment_file.sync_all().unwrap();
        drop(segment_file);
        let (mut manifests, reopened) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            &provider,
            trusted_root(),
        )
        .unwrap();
        assert_eq!(
            segments.recover_current(&reopened).err().unwrap().code,
            "WAL_ENCRYPTED_INCOMPLETE_RECORD"
        );
        assert!(
            segments
                .visit_recovered(&reopened, &mut |_| Ok(()))
                .is_err()
        );
        let mut visited = Vec::new();
        let staged = segments
            .visit_recovered_writable(&reopened, &mut |frame| {
                visited.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        let complete = match case {
            "empty" => 0,
            "witnessed" => 1,
            _ => 2,
        };
        assert_eq!(visited, (1..=complete).collect::<Vec<_>>());
        assert_eq!(staged.physical_current_bytes, physical);
        assert!(staged.current_bytes < physical);
        let (mut replacement, next, coverage) = segments
            .restart_writable(&reopened, &mut manifests, staged, &Hooks::default())
            .unwrap();
        assert_eq!(
            coverage.discarded_partial_bytes,
            physical - staged.current_bytes
        );
        assert_eq!(
            std::fs::metadata(&segment_path).unwrap().len(),
            staged.current_bytes
        );
        assert_eq!(next.current.id, 2);
        assert_eq!(next.current.first_commit_seq, complete + 1);
        assert_eq!(next.sealed.len(), usize::from(complete > 0));
        assert_eq!(next.unresolved_commits.len(), usize::from(case == "extra"));
        replacement
            .append(complete + 1, b"new", &Hooks::default())
            .unwrap();
        assert_eq!(segments.recover_current(&next).unwrap().frames.len(), 1);
        assert_eq!(
            memory.snapshot().memory.used,
            crate::encrypted_manifest_files::resident_control_charge_bytes()
        );
        drop(replacement);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}

#[test]
fn writable_staging_rejects_committed_cut_and_unwitnessed_authentication_failure() {
    for tamper in [false, true] {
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
        let mut old = segments.create_current(seed(1), &Hooks::default()).unwrap();
        let first = manifest(old.identity().clone());
        old.activate(&manifests.publish(&first, &Hooks::default()).unwrap())
            .unwrap();
        old.append(1, b"confirmed", &Hooks::default()).unwrap();
        if tamper {
            old.append(2, b"unwitnessed", &Hooks::default()).unwrap();
        }
        drop(old);
        drop(manifests);
        if tamper {
            let path = files::encrypted_witness_path(&directory, 1);
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            file.set_len(file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64)
                .unwrap();
            file.sync_all().unwrap();
        }
        let path = files::encrypted_segment_path(&directory, 1);
        let mut bytes = std::fs::read(&path).unwrap();
        if tamper {
            *bytes.last_mut().unwrap() ^= 1;
        } else {
            bytes.pop();
        }
        std::fs::write(&path, &bytes).unwrap();
        let before = std::fs::read(&path).unwrap();
        let result = segments.visit_recovered_writable(&first, &mut |_| Ok(()));
        assert_eq!(result.err().unwrap().code, "WAL_CORRUPT");
        assert_eq!(std::fs::read(path).unwrap(), before);
        assert_eq!(memory.snapshot().memory.used, 0);
    }
}

#[test]
#[cfg(unix)]
fn process_repair_fault_matrix() {
    for (index, point) in REPAIR_POINTS.iter().enumerate() {
        for mode in ["error", "panic", "exit", "term", "kill"] {
            let (root, config, governor, memory, provider) = fixture();
            let canonical_root = root.path().canonicalize().unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg("--exact")
                .arg(RESTART_WORKER)
                .arg("--test-threads=1")
                .env("COGNIVIUM_V4_RESTART_PROCESS_ROOT", &canonical_root)
                .env("COGNIVIUM_V4_RESTART_PROCESS_POINT", index.to_string())
                .env("COGNIVIUM_V4_RESTART_REPAIR", "1")
                .env(
                    "COGNIVIUM_V4_RESTART_PROCESS_MODE",
                    if matches!(mode, "term" | "kill") {
                        "pause"
                    } else {
                        mode
                    },
                );
            let mut child = ChildGuard::start(&mut command).unwrap();
            let status = match mode {
                "term" | "kill" => {
                    wait_for_pause_marker(&mut child, &canonical_root.join("restart-pause"))
                        .unwrap_or_else(|error| {
                            panic!("repair pause at {point:?}/{mode}: {error}")
                        });
                    let signal = if mode == "term" {
                        ChildSignal::Terminate
                    } else {
                        ChildSignal::Kill
                    };
                    signal_and_wait(&mut child, signal).unwrap()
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
            let (_, published) = EncryptedManifestFiles::reopen(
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
            if index < 16 {
                assert_eq!(published.generation, 1, "{point:?}/{mode}");
                assert!(published.unresolved_commits.is_empty());
                let staged = segments
                    .visit_recovered_writable(&published, &mut |_| Ok(()))
                    .unwrap();
                assert_eq!((staged.witnessed_head, staged.next_commit_seq), (1, 3));
                let strict = segments.recover_current(&published);
                if index <= 1 && strict.is_err() {
                    assert_eq!(
                        strict.err().unwrap().code,
                        "WAL_ENCRYPTED_INCOMPLETE_RECORD"
                    );
                } else {
                    assert_eq!(strict.unwrap().frames.len(), 2);
                }
                if index >= 6 {
                    assert!(segments.create_current(seed(2), &Hooks::default()).is_err());
                } else {
                    assert!(!files::encrypted_segment_path(&directory, 2).exists());
                }
            } else {
                assert_eq!(published.generation, 2, "{point:?}/{mode}");
                assert_eq!(published.sealed.len(), 1);
                assert_eq!(
                    published.unresolved_commits,
                    [UnresolvedCommitRange {
                        segment_id: 1,
                        first_commit_seq: 2,
                        last_commit_seq: 2,
                    }]
                );
                assert!(
                    segments
                        .recover_current(&published)
                        .unwrap()
                        .frames
                        .is_empty()
                );
            }
        }
    }
}
