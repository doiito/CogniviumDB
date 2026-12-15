// The original writer descriptors must support offset-independent reads.
#[test]
fn resident_current_original_handles_are_readable_without_changing_writer_offsets() {
    use std::io::Seek;
    use std::os::unix::fs::FileExt;

    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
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
    let mut current = segments
        .create_current(
            SegmentSeed {
                id: 2,
                generation: 2,
                first_commit_seq: 1,
            },
            &Hooks::default(),
        )
        .unwrap();
    for file in [&mut current.file, &mut current.witness_file] {
        let offset = file.stream_position().unwrap();
        assert!(offset > 0);
        let mut byte = [0_u8; 1];
        assert_eq!(file.read_at(&mut byte, 0).unwrap(), 1);
        assert_eq!(file.stream_position().unwrap(), offset);
    }
}

#[test]
fn resident_prefix_capture_is_provider_free_and_reading_keeps_live_writer_cursor() {
    use cognivium_common::positioned_io::PositionedRead;
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"first").unwrap();
    let files = f.files();
    let before = f.memory.snapshot().memory.used;
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let captured = f.runtime.capture_current_prefix().unwrap();
    assert_eq!(captured.head(), 1);
    assert_eq!(f.files(), files);
    assert!(f.memory.snapshot().memory.used > before);
    assert!(!format!("{captured:?}").contains(KEY));
    f.runtime.append_without_rotation(b"second").unwrap();
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let mut frames = Vec::new();
    let authenticated = captured
        .authenticate(|frame| {
            frames.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(frames, [(1, b"first".to_vec())]);
    assert_eq!(authenticated.head(), 1);
    let mut bytes = vec![0_u8; authenticated.segment_bytes() as usize + 1];
    assert_eq!(
        authenticated
            .segment_source()
            .read_at(&mut bytes, 0)
            .unwrap(),
        bytes.len() - 1
    );
    assert_eq!(
        *blake3::hash(&bytes[..bytes.len() - 1]).as_bytes(),
        authenticated.segment_digest()
    );
    assert_eq!(
        authenticated
            .segment_source()
            .read_at(&mut bytes, authenticated.segment_bytes())
            .unwrap(),
        0
    );
    assert_eq!(
        authenticated
            .witness_source()
            .read_at(&mut bytes, u64::MAX)
            .unwrap(),
        0
    );
    let mut witness_bytes = vec![0_u8; authenticated.witness_bytes() as usize];
    assert_eq!(
        authenticated
            .witness_source()
            .read_at(&mut witness_bytes, 0)
            .unwrap(),
        witness_bytes.len()
    );
    assert_eq!(
        *blake3::hash(&witness_bytes).as_bytes(),
        authenticated.witness_digest()
    );
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    f.runtime.append_without_rotation(b"third").unwrap();
    assert_eq!(f.runtime.head(), 3);
    drop(authenticated);
    assert_eq!(f.memory.snapshot().memory.used, before);
    let f = retained.0.take().unwrap();
    assert_eq!(
        f.records(),
        [
            (1, b"first".to_vec()),
            (2, b"second".to_vec()),
            (3, b"third".to_vec())
        ]
    );
}

#[test]
fn resident_prefix_survives_rotation_and_authenticates_only_the_captured_commit() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"first").unwrap();
    let captured = f.runtime.capture_current_prefix().unwrap();
    f.runtime.append_without_rotation(b"second").unwrap();
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    f.runtime.publish_authenticated_freeze(ready).unwrap();
    let mut records = Vec::new();
    let authenticated = captured
        .authenticate(|frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(authenticated.head(), 1);
    assert_eq!(records, [(1, b"first".to_vec())]);
    assert_eq!(f.runtime.head(), 2);
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    f.runtime.append_without_rotation(b"third").unwrap();
    drop(authenticated);
    let f = retained.0.take().unwrap();
    assert_eq!(
        f.records(),
        [
            (1, b"first".to_vec()),
            (2, b"second".to_vec()),
            (3, b"third".to_vec())
        ]
    );
}

#[test]
fn resident_prefix_original_inputs_survive_both_path_replacement_and_unlink() {
    for remove in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        f.runtime.append_without_rotation(b"original").unwrap();
        let identity = stream_identity(f);
        let captured = f.runtime.capture_current_prefix().unwrap();
        let directory = f.root.path().join("wal");
        for path in [
            files::encrypted_segment_path(&directory, identity.id),
            files::encrypted_witness_path(&directory, identity.id),
        ] {
            if remove {
                std::fs::remove_file(path).unwrap();
            } else {
                let replacement = path.with_extension("replacement");
                std::fs::write(&replacement, b"foreign replacement").unwrap();
                std::fs::rename(replacement, path).unwrap();
            }
        }
        let mut records = Vec::new();
        let authenticated = captured
            .authenticate(|frame| {
                records.push((frame.commit_seq, frame.payload));
                Ok(())
            })
            .unwrap();
        assert_eq!(records, [(1, b"original".to_vec())]);
        assert_eq!(authenticated.head(), 1);
    }
}

#[test]
fn resident_prefix_empty_current_and_parent_exact_one_short_preserve_owners() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let before = f.memory.snapshot().memory.used;
    let captured = f.runtime.capture_current_prefix().unwrap();
    let charge = f.memory.snapshot().memory.used - before;
    let empty = captured
        .authenticate(|_| panic!("empty current has no record"))
        .unwrap();
    assert_eq!(empty.head(), 0);
    drop(empty);
    assert_eq!(f.memory.snapshot().memory.used, before);
    let available = f.memory.snapshot().memory.limit - before;
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let files = f.files();
    let pressure = f.memory.reserve_adapter_decode(available - charge).unwrap();
    let exact = f.runtime.capture_current_prefix().unwrap();
    assert_eq!(
        f.memory.snapshot().memory.used,
        f.memory.snapshot().memory.limit
    );
    drop(exact);
    drop(pressure);
    let pressure = f
        .memory
        .reserve_adapter_decode(available - charge + 1)
        .unwrap();
    let used = f.memory.snapshot().memory.used;
    assert_eq!(
        f.runtime.capture_current_prefix().unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), files);
    assert!(!f.runtime.is_fenced());
    drop(pressure);
    assert_eq!(f.memory.snapshot().memory.used, before);
}

#[test]
fn resident_prefix_captures_original_readonly_io_account_without_namespace_operations() {
    use cognivium_common::SharedMemoryBudget;
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let observer_memory = SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1,
            },
            Deadline::after(std::time::Duration::from_secs(5)),
        )
        .unwrap();
    let captured = scope.run(|| f.runtime.capture_current_prefix()).unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    let authenticated = std::thread::spawn(move || captured.authenticate(|_| Ok(())))
        .join()
        .unwrap()
        .unwrap();
    let receipt = scope.receipt().unwrap();
    assert_eq!(
        receipt.completed_read_bytes,
        authenticated.segment_bytes() + authenticated.witness_bytes()
    );
    assert_eq!(receipt.metadata_operations, 0);
    assert_eq!(receipt.completed_write_bytes, 0);
    drop(authenticated);
    drop(scope);
    assert_eq!(observer_memory.usage().used, 0);
}

#[test]
fn resident_prefix_original_byte_refusal_and_provider_error_unwind_refund_capture() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let baseline = f.memory.snapshot().memory.used;
    let observer_memory = cognivium_common::SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(std::time::Duration::from_secs(5)),
        )
        .unwrap();
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let captured = scope.run(|| f.runtime.capture_current_prefix()).unwrap();
    assert_eq!(
        captured.authenticate(|_| Ok(())).unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst), calls);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    drop(scope);
    for panic_provider in [false, true] {
        let captured = f.runtime.capture_current_prefix().unwrap();
        if panic_provider {
            f.provider.forbid_calls.store(true, Ordering::SeqCst);
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(
                    || captured.authenticate(|_| Ok(()))
                ))
                .is_err()
            );
            f.provider.forbid_calls.store(false, Ordering::SeqCst);
        } else {
            f.provider.deny_decrypt_at.store(
                f.provider.decrypts.load(Ordering::SeqCst) + 1,
                Ordering::SeqCst,
            );
            assert_eq!(
                captured.authenticate(|_| Ok(())).unwrap_err().code,
                "KEY_ACCESS_DENIED"
            );
        }
        assert_eq!(f.memory.snapshot().memory.used, baseline);
        assert!(!f.runtime.is_fenced());
    }
}

#[test]
fn resident_prefix_rejects_truncated_or_modified_original_inodes() {
    use std::os::unix::fs::FileExt;
    for witness in [false, true] {
        for truncate in [false, true] {
            let mut retained = RetainedStreamFixture::new();
            let f = retained.0.as_mut().unwrap();
            f.runtime.append_without_rotation(b"original").unwrap();
            let identity = stream_identity(f);
            let before = f.memory.snapshot().memory.used;
            let captured = f.runtime.capture_current_prefix().unwrap();
            let directory = f.root.path().join("wal");
            let path = if witness {
                files::encrypted_witness_path(&directory, identity.id)
            } else {
                files::encrypted_segment_path(&directory, identity.id)
            };
            let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
            if truncate {
                file.set_len(1).unwrap();
            } else {
                file.write_at(&[0xFF], 0).unwrap();
            }
            assert!(
                captured
                    .authenticate(|_| panic!("damaged input must not deliver a record"))
                    .is_err()
            );
            assert_eq!(f.memory.snapshot().memory.used, before);
        }
    }
}

#[test]
fn resident_prefix_runtime_fence_refuses_new_capture_and_keeps_old_commit_valid() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let before = f.memory.snapshot().memory.used;
    let old = f.runtime.capture_current_prefix().unwrap();
    f.runtime
        .fault_controller()
        .arm(FaultPoint::V4RecordBeforeInstall, 1, FaultAction::Error)
        .unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        f.runtime
            .append_without_rotation(b"uncertain")
            .unwrap_err()
            .code,
        "INJECTED_IO_ERROR"
    );
    assert!(f.runtime.is_fenced());
    let used = f.memory.snapshot().memory.used;
    assert_eq!(
        f.runtime.capture_current_prefix().unwrap_err().code,
        "RECOVERY_REQUIRED"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let authenticated = old
        .authenticate(|_| panic!("old H0 must not include uncertain H1"))
        .unwrap();
    assert_eq!(authenticated.head(), 0);
    drop(authenticated);
    assert_eq!(f.memory.snapshot().memory.used, before);
}

struct ReleasePrefixProvider(Arc<GatedProvider>);
impl Drop for ReleasePrefixProvider {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[test]
fn resident_prefix_real_decrypt_pause_allows_an_independent_append_at_next_commit() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"captured").unwrap();
    let captured = f.runtime.capture_current_prefix().unwrap();
    let provider = f.provider.clone();
    provider.arm_next_decrypt();
    let runtime = &mut f.runtime;
    let (early, write, authenticated, records) = std::thread::scope(|scope| {
        let _release = ReleasePrefixProvider(provider.clone());
        let reader = scope.spawn(move || {
            let mut records = Vec::new();
            let authenticated = captured.authenticate(|frame| {
                records.push((frame.commit_seq, frame.payload));
                Ok(())
            });
            (authenticated, records)
        });
        provider.wait_until_entered();
        let (tx, rx) = std::sync::mpsc::channel();
        let writer = scope.spawn(move || {
            let result = runtime.append_without_rotation(b"independent");
            tx.send(result.clone()).unwrap();
            result
        });
        let early = rx.recv_timeout(std::time::Duration::from_secs(5));
        provider.release();
        let write = writer.join().unwrap();
        let (authenticated, records) = reader.join().unwrap();
        (early, write, authenticated, records)
    });
    assert_eq!(early.unwrap().unwrap(), 2);
    assert_eq!(write.unwrap(), 2);
    assert_eq!(f.runtime.head(), 2);
    assert_eq!(authenticated.unwrap().head(), 1);
    assert_eq!(records, [(1, b"captured".to_vec())]);
}

#[test]
fn resident_prefix_unobserved_original_deadline_survives_scope_and_stops_next_key() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"original").unwrap();
    let before = f.memory.snapshot().memory.used;
    let deadline = Deadline::after(std::time::Duration::from_secs(2));
    let captured = f
        .governor
        .run_with_write_deadline(Some(deadline), || f.runtime.capture_current_prefix())
        .unwrap();
    f.provider.arm_next_decrypt();
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let error = std::thread::scope(|scope| {
        let _release = ReleasePrefixProvider(f.provider.clone());
        let worker = scope.spawn(move || captured.authenticate(|_| Ok(())));
        f.provider.wait_until_entered();
        while deadline.check().is_ok() {
            std::thread::yield_now();
        }
        f.provider.release();
        worker.join().unwrap().unwrap_err()
    });
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst) - calls, 1);
    assert_eq!(f.memory.snapshot().memory.used, before);
    assert!(!f.runtime.is_fenced());
}
