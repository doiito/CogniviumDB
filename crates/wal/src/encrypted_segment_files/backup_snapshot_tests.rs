#[test]
fn captured_inventory_random_access_and_original_input_lengths_are_real() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    for data in [b"first".as_slice(), b"second".as_slice()] {
        f.runtime.append(data).unwrap();
        f.runtime.rotate().unwrap();
    }
    f.runtime.append(b"captured current").unwrap();
    let snapshot = f.runtime.capture_backup_snapshot().unwrap().authenticate(|_| Ok(())).unwrap();
    let expected: Vec<_> = snapshot.files().map(|file| (file.name(), file.bytes(), file.digest())).collect();
    assert!(expected.len() >= 8);
    for (index, expected) in expected.iter().enumerate().rev() {
        let file = snapshot.files().nth(index).unwrap();
        assert_eq!((file.name(), file.bytes(), file.digest()), *expected);
        if let Some(input) = file.pinned_source() { assert_eq!(input.physical_len().unwrap(), file.bytes()); }
    }
    let mut exhausted = snapshot.files();
    assert!(exhausted.nth(usize::MAX).is_none());
    assert_eq!(exhausted.len(), 0);
    assert!(exhausted.next().is_none());
    f.runtime.append(b"later current suffix").unwrap();
    let mut grew = 0;
    for file in snapshot.files() {
        if file.is_prefix() {
            assert!(file.pinned_source().unwrap().physical_len().unwrap() > file.bytes());
            grew += 1;
        }
    }
    assert_eq!(grew, 2);
}

#[test]
fn backup_snapshot_legacy_view_rejects_tampered_selected_sealed_witness() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"sealed backup witness").unwrap();
    f.runtime.rotate().unwrap();
    let path = files::encrypted_witness_path(&f.root.path().join("wal"), 1);
    let original = std::fs::read(&path).unwrap();
    let evidence = RetainedControlConsumerRoot(Some(tempfile::tempdir().unwrap()));
    std::fs::write(evidence.path().join(path.file_name().unwrap()), &original).unwrap();
    let mut modified = original;
    *modified.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &modified).unwrap();
    let result = f.runtime.backup_view();
    eprintln!("sealed-witness backup_view accepted={}", result.is_ok());
    assert_eq!(result.unwrap_err().code, "WAL_CORRUPT");
}

fn unresolved_backup_snapshot_fixture() -> RetainedStreamFixture {
    let (root, config, governor, memory, _) = fixture();
    let mut root = RetainedControlConsumerRoot(Some(root));
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let resources = || {
        runtime_resources(
            config.clone(),
            governor.clone(),
            memory.clone(),
            provider.clone(),
        )
    };
    let mut runtime =
        crate::EncryptedWalRuntime::initialize_empty(root.path(), resources(), Hooks::default())
            .unwrap();
    runtime.append(b"witnessed").unwrap();
    let witness = files::encrypted_witness_path(&root.path().join("wal"), 1);
    let bytes = std::fs::metadata(&witness).unwrap().len();
    runtime.append(b"durable acknowledgement unknown").unwrap();
    drop(runtime);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(witness)
        .unwrap();
    file.set_len(bytes).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let (runtime, _) = crate::EncryptedWalRuntime::open_existing(
        root.path(),
        resources(),
        Hooks::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(runtime.unresolved_commits().len(), 1);
    RetainedStreamFixture(Some(AppendPreflightFixture {
        root: root.0.take().unwrap(),
        runtime,
        provider,
        memory,
        config,
        governor,
    }))
}

#[test]
fn backup_snapshot_unresolved_original_legacy_view_preserves_exact_uncertainty() {
    let mut retained = unresolved_backup_snapshot_fixture();
    let f = retained.0.as_mut().unwrap();
    assert_eq!(f.runtime.backup_view().unwrap().head(), 2);
    assert_eq!(f.runtime.unresolved_commits()[0].first_commit_seq, 2);
}

#[test]
fn backup_snapshot_unresolved_owned_snapshot_restores_exact_uncertainty() {
    let mut retained = unresolved_backup_snapshot_fixture();
    let f = retained.0.as_mut().unwrap();
    let expected = f.runtime.unresolved_commits().to_vec();
    let snapshot = f.runtime.capture_backup_snapshot().unwrap();
    let mut records = Vec::new();
    let snapshot = snapshot
        .authenticate(|frame| {
            records.push(frame.commit_seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(records, vec![1, 2]);
    assert_eq!(snapshot.unresolved_commits(), expected);
    let target = RetainedControlConsumerRoot(Some(tempfile::tempdir().unwrap()));
    write_runtime_root(target.path());
    snapshot_copy_inputs(
        &snapshot,
        &f.root.path().join("wal"),
        &target.path().join("wal"),
    );
    let (reopened, _) = crate::EncryptedWalRuntime::open_existing(
        target.path(),
        runtime_resources(
            f.config.clone(),
            f.governor.clone(),
            f.memory.clone(),
            f.provider.clone(),
        ),
        Hooks::default(),
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(reopened.head(), 2);
    assert_eq!(reopened.unresolved_commits(), expected);
}

#[test]
fn backup_snapshot_valid_mac_short_witness_requires_exact_control_uncertainty() {
    for uncertain in [false, true] {
        let mut retained = if uncertain {
            unresolved_backup_snapshot_fixture()
        } else {
            RetainedStreamFixture::new()
        };
        let f = retained.0.as_mut().unwrap();
        if !uncertain {
            f.runtime.append(b"one").unwrap();
            f.runtime.append(b"two").unwrap();
            f.runtime.rotate().unwrap();
        }
        let snapshot = f.runtime.capture_backup_snapshot().unwrap();
        let path = files::encrypted_witness_path(&f.root.path().join("wal"), 1);
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_len(file.metadata().unwrap().len() - encrypted_witness::FRAME_BYTES as u64)
            .unwrap();
        file.sync_all().unwrap();
        drop(file);
        let mut rows = 0;
        assert_eq!(
            snapshot
                .authenticate(|_| {
                    rows += 1;
                    Ok(())
                })
                .unwrap_err()
                .code,
            "WAL_CORRUPT"
        );
        assert_eq!(rows, 0);
        assert_eq!(f.runtime.backup_view().unwrap_err().code, "WAL_CORRUPT");
        assert!(!f.runtime.is_fenced());
    }
}

struct SnapshotCopyInput<'a> {
    source: &'a dyn cognivium_common::positioned_io::PositionedRead,
    offset: u64,
}
impl Read for SnapshotCopyInput<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = self.source.read_at(out, self.offset)?;
        self.offset += count as u64;
        Ok(count)
    }
}

fn snapshot_copy_inputs(
    snapshot: &crate::AuthenticatedEncryptedWalBackupSnapshot,
    directory: &Path,
    destination: &Path,
) {
    std::fs::create_dir(destination).unwrap();
    for file in snapshot.files() {
        let name = file.name().to_string();
        let input;
        let source: &dyn cognivium_common::positioned_io::PositionedRead =
            if let Some(source) = file.pinned_source() {
                source
            } else {
                input = File::open(directory.join(&name)).unwrap();
                &input
            };
        let mut read = cognivium_resource_governor::stream_io::GovernedReader::new(
            SnapshotCopyInput { source, offset: 0 },
            snapshot.source_io().clone(),
            IoContext::bulk(),
        );
        let mut write = cognivium_resource_governor::stream_io::GovernedWriter::new(
            File::create(destination.join(&name)).unwrap(),
            snapshot.source_io().clone(),
            IoContext::bulk(),
        );
        assert_eq!(std::io::copy(&mut read, &mut write).unwrap(), file.bytes());
        drop(write);
        let copied = std::fs::read(destination.join(name)).unwrap();
        assert_eq!(*blake3::hash(&copied).as_bytes(), file.digest());
    }
}

#[test]
fn backup_snapshot_complete_same_head_survives_append_rotation_retention_and_restores() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    for value in [b"one".as_slice(), b"two"] {
        f.runtime.append(value).unwrap();
        f.runtime.rotate().unwrap();
    }
    f.runtime.append(b"three").unwrap();
    let captured = f.runtime.capture_backup_snapshot().unwrap();
    assert_eq!(captured.head(), 3);
    f.runtime.append(b"four").unwrap();
    f.runtime.rotate().unwrap();
    let retirement = prepared_advance_retirement(&mut f.runtime, "complete-wal-snapshot");
    assert_eq!(retirement.reclaim().unwrap().pending_files, 6);
    let mut rows = Vec::new();
    let snapshot = captured
        .authenticate(|frame| {
            rows.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rows,
        [
            (1, b"one".to_vec()),
            (2, b"two".to_vec()),
            (3, b"three".to_vec())
        ]
    );
    assert_eq!(
        (
            snapshot.head(),
            snapshot.retained_after(),
            snapshot.generation()
        ),
        (3, 0, 3)
    );
    assert_eq!(snapshot.files().len(), 8);
    // These references must borrow the snapshot, not temporary iterator rows.
    let inputs: Vec<_> = snapshot
        .files()
        .filter_map(|file| file.pinned_source())
        .collect();
    assert_eq!(inputs.len(), 4);
    drop(inputs);
    assert_eq!(
        snapshot
            .files()
            .filter(|f| f.pinned_source().is_some())
            .count(),
        4
    );
    assert_eq!(snapshot.files().filter(|f| f.is_prefix()).count(), 2);
    let target = RetainedControlConsumerRoot(Some(tempfile::tempdir().unwrap()));
    write_runtime_root(target.path());
    snapshot_copy_inputs(
        &snapshot,
        &f.root.path().join("wal"),
        &target.path().join("wal"),
    );
    let mut restored = Vec::new();
    let (runtime, _) = crate::EncryptedWalRuntime::open_existing(
        target.path(),
        runtime_resources(
            f.config.clone(),
            f.governor.clone(),
            f.memory.clone(),
            f.provider.clone(),
        ),
        Hooks::default(),
        |frame| {
            restored.push((frame.commit_seq, frame.payload));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(runtime.head(), 3);
    assert_eq!(restored, rows);
    assert_eq!(f.runtime.head(), 4);
    drop(snapshot);
    assert_eq!(retirement.reclaim().unwrap().pending_files, 0);
}

#[test]
fn backup_snapshot_empty_and_retained_prefix_have_exact_physical_inventory() {
    for retained_prefix in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        if retained_prefix {
            f.runtime.append(b"prefix").unwrap();
            f.runtime.rotate().unwrap();
            prepared_advance_retirement(&mut f.runtime, "retained-snapshot")
                .reclaim()
                .unwrap();
            f.runtime.append(b"suffix").unwrap();
        }
        let snapshot = f.runtime.capture_backup_snapshot().unwrap();
        let mut rows = Vec::new();
        let snapshot = snapshot
            .authenticate(|frame| {
                rows.push(frame.commit_seq);
                Ok(())
            })
            .unwrap();
        assert_eq!(snapshot.retained_after(), u64::from(retained_prefix));
        assert_eq!(snapshot.head(), if retained_prefix { 2 } else { 0 });
        assert_eq!(rows, if retained_prefix { vec![2] } else { vec![] });
        let mut files = snapshot.files();
        assert_eq!(files.len(), 4);
        for n in (0..4).rev() {
            assert!(files.next().is_some());
            assert_eq!(files.len(), n);
        }
        assert!(files.next().is_none());
        assert!(files.next().is_none());
    }
}

#[test]
fn backup_snapshot_capture_is_provider_namespace_and_original_io_free() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    drop(f.runtime.capture_history_lease().unwrap());
    let baseline = f.memory.snapshot().memory.used;
    let before = f.files();
    let parent = cognivium_common::SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let captured = scope.run(|| f.runtime.capture_backup_snapshot()).unwrap();
    assert_eq!(
        scope.receipt().unwrap(),
        cognivium_resource_governor::DeviceIoOperationReceipt::default()
    );
    assert_eq!(f.files(), before);
    drop(captured);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
    drop(scope);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn backup_snapshot_selected_sealed_witness_missing_short_extra_or_corrupt_never_exposes_inventory()
{
    for mode in 0..4 {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        f.runtime.append(b"sealed").unwrap();
        f.runtime.rotate().unwrap();
        let snapshot = f.runtime.capture_backup_snapshot().unwrap();
        let path = files::encrypted_witness_path(&f.root.path().join("wal"), 1);
        let original = std::fs::read(&path).unwrap();
        match mode {
            0 => std::fs::remove_file(&path).unwrap(),
            1 => std::fs::write(&path, &original[..1]).unwrap(),
            2 => {
                let mut bytes = original;
                bytes.push(0);
                std::fs::write(&path, bytes).unwrap();
            }
            _ => {
                let mut bytes = original;
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::write(&path, bytes).unwrap();
            }
        }
        let mut visited = 0;
        assert!(
            snapshot
                .authenticate(|_| {
                    visited += 1;
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(visited, 0);
        assert!(!f.runtime.is_fenced());
    }
}

#[test]
fn backup_snapshot_selected_segment_corruption_invalidates_provisional_visitor_output() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    for _ in 0..2 {
        f.runtime.append(b"sealed").unwrap();
        f.runtime.rotate().unwrap();
    }
    let snapshot = f.runtime.capture_backup_snapshot().unwrap();
    let path = files::encrypted_segment_path(&f.root.path().join("wal"), 2);
    let mut bytes = std::fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes).unwrap();
    let mut rows = Vec::new();
    assert!(
        snapshot
            .authenticate(|f| {
                rows.push(f.commit_seq);
                Ok(())
            })
            .is_err()
    );
    assert_eq!(rows, vec![1]);
    assert!(!f.runtime.is_fenced());
}

#[test]
fn backup_snapshot_original_control_and_current_inputs_ignore_replaced_visible_paths() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"sealed").unwrap();
    f.runtime.rotate().unwrap();
    f.runtime.append(b"current").unwrap();
    let snapshot = f.runtime.capture_backup_snapshot().unwrap();
    let directory = f.root.path().join("wal");
    let mut paths = vec![
        directory.join("MANIFEST.head"),
        directory.join("MANIFEST-1.enc"),
    ];
    paths.extend([
        files::encrypted_segment_path(&directory, 2),
        files::encrypted_witness_path(&directory, 2),
    ]);
    for path in paths {
        std::fs::remove_file(&path).unwrap();
        std::fs::write(path, b"foreign visible input").unwrap();
    }
    let mut rows = Vec::new();
    let snapshot = snapshot
        .authenticate(|f| {
            rows.push(f.commit_seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, vec![1, 2]);
    assert_eq!(snapshot.head(), 2);
    for input in snapshot.files().filter(|f| f.pinned_source().is_some()) {
        let mut bytes = vec![0; input.bytes() as usize];
        cognivium_common::positioned_io::read_exact_at(
            input.pinned_source().unwrap(),
            0,
            &mut bytes,
        )
        .unwrap();
        assert_eq!(*blake3::hash(&bytes).as_bytes(), input.digest());
    }
}

#[test]
fn backup_snapshot_actual_control_decrypt_pause_allows_foreground_append() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"original").unwrap();
    let snapshot = f.runtime.capture_backup_snapshot().unwrap();
    let provider = f.provider.clone();
    provider.arm_next_decrypt();
    let runtime = &mut f.runtime;
    let (early, snapshot, rows) = std::thread::scope(|scope| {
        let _release = ReleasePrefixProvider(provider.clone());
        let auth = scope.spawn(move || {
            let mut rows = Vec::new();
            let s = snapshot.authenticate(|f| {
                rows.push(f.commit_seq);
                Ok(())
            });
            (s, rows)
        });
        provider.wait_until_entered();
        let (done, receiver) = std::sync::mpsc::channel();
        let foreground = scope.spawn(move || {
            let head = runtime.append_without_rotation(b"later").unwrap();
            done.send(head).unwrap();
        });
        let early = receiver.recv_timeout(std::time::Duration::from_secs(5));
        provider.release();
        foreground.join().unwrap();
        let (snapshot, rows) = auth.join().unwrap();
        (early, snapshot, rows)
    });
    assert_eq!(early.unwrap(), 2);
    assert_eq!(snapshot.unwrap().head(), 1);
    assert_eq!(rows, vec![1]);
}

#[test]
fn backup_snapshot_visitor_error_unwind_and_drop_release_history_for_reclaim() {
    for unwind in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        f.runtime.append(b"selected").unwrap();
        f.runtime.rotate().unwrap();
        let snapshot = f.runtime.capture_backup_snapshot().unwrap();
        let retirement = prepared_advance_retirement(&mut f.runtime, "snapshot-visitor-failure");
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            snapshot.authenticate(|_| {
                if unwind {
                    panic!("actual snapshot visitor unwind");
                }
                Err(cognivium_common::StableError::new(
                    "VISITOR_FAILED",
                    "selected visitor rejected",
                ))
            })
        }));
        if unwind {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().unwrap_err().code, "VISITOR_FAILED");
        }
        assert_eq!(retirement.reclaim().unwrap().pending_files, 0);
        assert!(!f.runtime.is_fenced());
        assert_eq!(f.runtime.append(b"normal retry").unwrap(), 2);
    }
}

#[test]
fn backup_snapshot_independent_databases_have_independent_inventory_and_pins() {
    let mut a = RetainedStreamFixture::new();
    let mut b = RetainedStreamFixture::new();
    let a = a.0.as_mut().unwrap();
    let b = b.0.as_mut().unwrap();
    a.runtime.append(b"database a").unwrap();
    a.runtime.rotate().unwrap();
    b.runtime.append(b"database b").unwrap();
    b.runtime.rotate().unwrap();
    let snapshot = a.runtime.capture_backup_snapshot().unwrap();
    let ar = prepared_advance_retirement(&mut a.runtime, "a-snapshot");
    let br = prepared_advance_retirement(&mut b.runtime, "b-no-snapshot");
    assert_eq!(ar.reclaim().unwrap().pending_files, 4);
    assert_eq!(br.reclaim().unwrap().pending_files, 0);
    let mut rows = Vec::new();
    let snapshot = snapshot
        .authenticate(|f| {
            rows.push(f.payload);
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, vec![b"database a".to_vec()]);
    drop(snapshot);
    assert_eq!(ar.reclaim().unwrap().pending_files, 0);
}

#[test]
fn backup_snapshot_capture_exact_and_one_byte_short_preserve_original_parent_and_files() {
    let needed = {
        let mut r = RetainedStreamFixture::new();
        let f = r.0.as_mut().unwrap();
        let used = f.memory.snapshot().memory.used;
        let _s = f.runtime.capture_backup_snapshot().unwrap();
        f.memory.snapshot().memory.used - used
    };
    for short in [true, false] {
        let mut r = RetainedStreamFixture::new();
        let f = r.0.as_mut().unwrap();
        let used = f.memory.snapshot().memory.used;
        let held = f
            .memory
            .reserve_adapter_decode(
                f.config.recovery_memory_hard_bytes - used - needed + usize::from(short),
            )
            .unwrap();
        let before = f.memory.snapshot().memory.used;
        let files = f.files();
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        let result = f.runtime.capture_backup_snapshot();
        if short {
            assert_eq!(result.unwrap_err().code, "MEMORY_BUDGET_EXCEEDED");
            assert_eq!(f.memory.snapshot().memory.used, before);
        } else {
            let s = result.unwrap();
            assert_eq!(
                f.memory.snapshot().memory.used,
                f.config.recovery_memory_hard_bytes
            );
            drop(s);
        }
        assert_eq!(f.files(), files);
        assert!(!f.runtime.is_fenced());
        drop(held);
    }
}

#[test]
fn backup_snapshot_expired_original_unobserved_endpoint_survives_capture_and_thread_transfer() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let deadline = Deadline::after(std::time::Duration::from_secs(1));
    let snapshot = f
        .governor
        .run_with_write_deadline(Some(deadline), || f.runtime.capture_backup_snapshot())
        .unwrap();
    std::thread::sleep(deadline.remaining());
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let error = std::thread::spawn(move || snapshot.authenticate(|_| Ok(())))
        .join()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst), calls);
    assert!(!f.runtime.is_fenced());
}

#[test]
fn backup_snapshot_authentication_and_copy_preserve_one_original_cumulative_account() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append(b"sealed").unwrap();
    f.runtime.rotate().unwrap();
    f.runtime.append(b"current").unwrap();
    let parent = cognivium_common::SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_operation(
            &parent,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 16 * 1024 * 1024,
                maximum_metadata_operations: 128,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let snapshot = scope
        .run(|| {
            f.runtime
                .capture_backup_snapshot()?
                .authenticate(|_| Ok(()))
        })
        .unwrap();
    let before = scope.receipt().unwrap();
    assert!(before.admitted_data_bytes > 0);
    let target = RetainedControlConsumerRoot(Some(tempfile::tempdir().unwrap()));
    snapshot_copy_inputs(
        &snapshot,
        &f.root.path().join("wal"),
        &target.path().join("copied"),
    );
    let after = scope.receipt().unwrap();
    assert!(after.admitted_data_bytes > before.admitted_data_bytes);
    scope.seal().unwrap();
    let file = snapshot.files().next().unwrap();
    let mut reader = cognivium_resource_governor::stream_io::GovernedReader::new(
        SnapshotCopyInput {
            source: file.pinned_source().unwrap(),
            offset: 0,
        },
        snapshot.source_io().clone(),
        IoContext::bulk(),
    );
    assert!(reader.read(&mut [0; 1]).is_err());
    assert_eq!(scope.receipt().unwrap(), after);
    drop(reader);
    drop(snapshot);
    drop(scope);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn backup_snapshot_actual_provider_error_and_panic_refund_all_temporary_owners() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    drop(f.runtime.capture_history_lease().unwrap());
    let baseline = f.memory.snapshot().memory.used;
    let files = f.files();
    for panic in [false, true] {
        let snapshot = f.runtime.capture_backup_snapshot().unwrap();
        if panic {
            f.provider.forbid_calls.store(true, Ordering::SeqCst);
        } else {
            f.provider.deny_decrypt_at.store(
                f.provider.decrypts.load(Ordering::SeqCst) + 1,
                Ordering::SeqCst,
            );
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            snapshot.authenticate(|_| Ok(()))
        }));
        if panic {
            assert!(result.is_err());
        } else {
            assert_eq!(result.unwrap().unwrap_err().code, "KEY_ACCESS_DENIED");
        }
        f.provider.forbid_calls.store(false, Ordering::SeqCst);
        f.provider.deny_decrypt_at.store(0, Ordering::SeqCst);
        assert_eq!(f.memory.snapshot().memory.used, baseline);
        assert_eq!(f.files(), files);
        assert!(!f.runtime.is_fenced());
        drop(f.runtime.capture_history_lease().unwrap());
    }
}
