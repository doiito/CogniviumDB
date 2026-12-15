// Real Control publication versions, original operation accounts and owners.
fn control_source_bytes(
    input: &impl cognivium_common::positioned_io::PositionedRead,
    bytes: u64,
) -> Vec<u8> {
    let mut output = vec![0_u8; bytes as usize];
    cognivium_common::positioned_io::read_exact_at(input, 0, &mut output).unwrap();
    output
}

#[test]
fn control_version_capture_is_provider_free_and_survives_reused_slots_at_original_head() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    f.runtime.append_without_rotation(b"captured").unwrap();
    let original_files = f.files();
    let baseline = f.memory.snapshot().memory.used;
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let current = f.runtime.capture_current_prefix().unwrap();
    let control = f.runtime.capture_control_version().unwrap();
    assert_eq!(f.files(), original_files);
    assert_eq!(control.generation(), 1);
    assert!(!format!("{control:?}").contains(KEY));
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    for _ in 0..2 {
        f.runtime.append_without_rotation(b"later").unwrap();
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
    }
    let authenticated = control.authenticate().unwrap();
    assert_eq!(authenticated.generation(), 1);
    assert_eq!(authenticated.published_head(), 0);
    assert_eq!(authenticated.slot_name(), "MANIFEST-0.enc");
    for (actual, expected, digest) in [
        (
            control_source_bytes(authenticated.head_source(), authenticated.head_bytes()),
            &original_files["MANIFEST.head"],
            authenticated.head_digest(),
        ),
        (
            control_source_bytes(authenticated.slot_source(), authenticated.slot_bytes()),
            &original_files["MANIFEST-0.enc"],
            authenticated.slot_digest(),
        ),
    ] {
        assert_eq!(&actual, expected);
        assert_eq!(*blake3::hash(&actual).as_bytes(), digest);
    }
    let mut records = Vec::new();
    let original_current = current
        .authenticate(|frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        })
        .unwrap();
    assert_eq!(original_current.head(), 1);
    assert_eq!(records, [(1, b"captured".to_vec())]);
    assert_eq!(f.runtime.head(), 3);
    drop(original_current);
    drop(authenticated);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
}

#[test]
fn control_version_ignores_replaced_or_unlinked_visible_head_and_slot_paths() {
    for unlink in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        let original = f.files();
        let control = f.runtime.capture_control_version().unwrap();
        for name in ["MANIFEST.head", "MANIFEST-0.enc"] {
            let path = f.root.path().join("wal").join(name);
            if unlink {
                std::fs::remove_file(path).unwrap();
            } else {
                let replacement = path.with_extension("replacement");
                std::fs::write(&replacement, b"foreign visible replacement").unwrap();
                std::fs::rename(replacement, path).unwrap();
            }
        }
        let authenticated = control.authenticate().unwrap();
        assert_eq!(authenticated.generation(), 1);
        assert_eq!(
            control_source_bytes(authenticated.head_source(), authenticated.head_bytes()),
            original["MANIFEST.head"]
        );
        assert_eq!(
            control_source_bytes(authenticated.slot_source(), authenticated.slot_bytes()),
            original["MANIFEST-0.enc"]
        );
    }
}

#[test]
fn control_version_rejects_complete_file_extra_eof_short_input_and_modified_original_inode() {
    use std::os::unix::fs::FileExt;
    for name in ["MANIFEST.head", "MANIFEST-0.enc"] {
        for mutation in 0..3 {
            let mut retained = RetainedStreamFixture::new();
            let f = retained.0.as_mut().unwrap();
            let before = f.memory.snapshot().memory.used;
            let control = f.runtime.capture_control_version().unwrap();
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(f.root.path().join("wal").join(name))
                .unwrap();
            match mutation {
                0 => {
                    let bytes = file.metadata().unwrap().len();
                    file.write_at(&[0xAB], bytes).unwrap();
                }
                1 => file.set_len(1).unwrap(),
                _ => {
                    file.write_at(&[0xFF], 0).unwrap();
                }
            }
            let error = control.authenticate().unwrap_err();
            assert_eq!(
                error.code,
                if mutation == 1 {
                    "IO_ERROR"
                } else {
                    "WAL_CORRUPT"
                },
                "{name}/{mutation}"
            );
            assert_eq!(f.memory.snapshot().memory.used, before);
        }
    }
}

#[test]
fn control_version_capture_parent_exact_and_one_short_preserve_live_publication() {
    let (root, mut config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    config.segment_bytes = 1024;
    let provider = Arc::new(GatedProvider::default());
    let mut resources = runtime_resources(
        config.clone(),
        governor.clone(),
        memory.clone(),
        provider.clone(),
    );
    resources.root.historical_key_ids = (0..16).map(|n| format!("historical-key-{n}")).collect();
    let runtime =
        crate::EncryptedWalRuntime::initialize_empty(root.path(), resources, Hooks::default())
            .unwrap();
    let mut retained = RetainedStreamFixture(Some(AppendPreflightFixture {
        root,
        config,
        governor,
        memory,
        provider,
        runtime,
    }));
    let f = retained.0.as_mut().unwrap();
    let baseline = f.memory.snapshot().memory.used;
    let captured = f.runtime.capture_control_version().unwrap();
    let charge = f.memory.snapshot().memory.used - baseline;
    drop(captured);
    let available = f.memory.snapshot().memory.limit - baseline;
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let files = f.files();
    let pressure = f.memory.reserve_adapter_decode(available - charge).unwrap();
    let exact = f.runtime.capture_control_version().unwrap();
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
        f.runtime.capture_control_version().unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), files);
    assert!(!f.runtime.is_fenced());
    drop(pressure);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let authenticated = f
        .runtime
        .capture_control_version()
        .unwrap()
        .authenticate()
        .unwrap();
    assert_eq!(authenticated.generation(), 1);
    drop(authenticated);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
}

#[test]
fn control_version_retains_readonly_account_original_reads_seek_and_followup_budget() {
    use cognivium_resource_governor::stream_io::GovernedReader;
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let original = f.files();
    let expected = (original["MANIFEST.head"].len()
        + original["MANIFEST-0.enc"].len()
        + crate::encrypted_io::header_slice(&original["MANIFEST-0.enc"])
            .unwrap()
            .len()) as u64;
    let observer_memory = cognivium_common::SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &observer_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: expected + 3,
                maximum_metadata_operations: 1,
            },
            Deadline::after(std::time::Duration::from_secs(5)),
        )
        .unwrap();
    let captured = scope.run(|| f.runtime.capture_control_version()).unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 0);
    let authenticated = std::thread::spawn(move || captured.authenticate())
        .join()
        .unwrap()
        .unwrap();
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, expected);
    assert_eq!(scope.receipt().unwrap().metadata_operations, 1);
    assert_eq!(scope.receipt().unwrap().completed_write_bytes, 0);
    assert_eq!(
        authenticated
            .source_io()
            .capture_required_write_operation()
            .unwrap_err()
            .code,
        "IO_OPERATION_READ_ONLY"
    );
    let mut followup = GovernedReader::new(
        std::io::Cursor::new(b"xy"),
        authenticated.source_io().clone(),
        IoContext::maintenance(),
    );
    let mut byte = [0_u8; 1];
    followup.read_exact(&mut byte).unwrap();
    let error = followup.read_exact(&mut byte).unwrap_err();
    assert_eq!(crate::model::io_error(error).code, "IO_OPERATION_LIMIT");
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, expected + 1);
    scope.seal().unwrap();
    assert_eq!(
        authenticated
            .source_io()
            .capture_required_operation()
            .unwrap_err()
            .code,
        "IO_OPERATION_SEALED"
    );
    drop(followup);
    drop(authenticated);
    drop(scope);
    assert_eq!(observer_memory.usage().used, 0);
}

#[test]
fn control_version_original_one_byte_read_refusal_precedes_key_and_refunds_capture() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let before = f.memory.snapshot().memory.used;
    let calls = f.provider.decrypts.load(Ordering::SeqCst);
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let scope = f
        .governor
        .observe_scoped_read_operation(
            &memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(std::time::Duration::from_secs(5)),
        )
        .unwrap();
    let captured = scope.run(|| f.runtime.capture_control_version()).unwrap();
    assert_eq!(
        captured.authenticate().unwrap_err().code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(f.provider.decrypts.load(Ordering::SeqCst), calls);
    assert_eq!(f.memory.snapshot().memory.used, before);
    assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
}

#[test]
fn control_version_new_capture_refuses_runtime_fence_and_old_publication_remains_valid() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let baseline = f.memory.snapshot().memory.used;
    let captured = f.runtime.capture_control_version().unwrap();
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
    let used = f.memory.snapshot().memory.used;
    assert_eq!(
        f.runtime.capture_control_version().unwrap_err().code,
        "RECOVERY_REQUIRED"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let authenticated = captured.authenticate().unwrap();
    assert_eq!(authenticated.generation(), 1);
    assert_eq!(authenticated.published_head(), 0);
    drop(authenticated);
    assert_eq!(f.memory.snapshot().memory.used, baseline);
}

#[test]
fn control_version_provider_error_and_panic_refund_metadata_without_fencing_writer() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let before = f.memory.snapshot().memory.used;
    for panic in [false, true] {
        let captured = f.runtime.capture_control_version().unwrap();
        if panic {
            f.provider.forbid_calls.store(true, Ordering::SeqCst);
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| captured.authenticate()))
                    .is_err()
            );
            f.provider.forbid_calls.store(false, Ordering::SeqCst);
        } else {
            f.provider.deny_decrypt_at.store(
                f.provider.decrypts.load(Ordering::SeqCst) + 1,
                Ordering::SeqCst,
            );
            assert_eq!(
                captured.authenticate().unwrap_err().code,
                "KEY_ACCESS_DENIED"
            );
        }
        assert_eq!(f.memory.snapshot().memory.used, before);
        assert!(!f.runtime.is_fenced());
    }
}

#[test]
fn control_version_real_head_decrypt_allows_append_and_keeps_original_optional_deadline() {
    for expire in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        f.runtime.append_without_rotation(b"captured").unwrap();
        let endpoint = expire.then(|| Deadline::after(std::time::Duration::from_secs(2)));
        let captured = f
            .governor
            .run_with_write_deadline(endpoint, || f.runtime.capture_control_version())
            .unwrap();
        let provider = f.provider.clone();
        provider.arm_next_decrypt();
        let calls = provider.decrypts.load(Ordering::SeqCst);
        let runtime = &mut f.runtime;
        let (early, write, read) = std::thread::scope(|scope| {
            let _release = ReleasePrefixProvider(provider.clone());
            let reader = scope.spawn(move || captured.authenticate());
            provider.wait_until_entered();
            let (tx, rx) = std::sync::mpsc::channel();
            let writer = scope.spawn(move || {
                let r = runtime.append_without_rotation(b"independent");
                tx.send(r.clone()).unwrap();
                r
            });
            let early = rx.recv_timeout(std::time::Duration::from_secs(5));
            if let Some(deadline) = endpoint {
                while deadline.check().is_ok() {
                    std::thread::yield_now();
                }
            }
            provider.release();
            (early, writer.join().unwrap(), reader.join().unwrap())
        });
        assert_eq!(early.unwrap().unwrap(), 2);
        assert_eq!(write.unwrap(), 2);
        assert_eq!(f.runtime.head(), 2);
        if expire {
            assert_eq!(read.unwrap_err().code, "IO_ADMISSION_TIMEOUT");
            assert_eq!(provider.decrypts.load(Ordering::SeqCst) - calls, 1);
        } else {
            let ready = read.unwrap();
            assert_eq!(ready.generation(), 1);
            assert_eq!(ready.published_head(), 0);
        }
        assert!(!f.runtime.is_fenced());
    }
}
