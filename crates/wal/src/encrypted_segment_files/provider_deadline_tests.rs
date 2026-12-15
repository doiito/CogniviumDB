// A late provider must not start a second key under an expired original scope.
fn original_control_provider_pause_refuses_next_key(observed: bool, later_explicit: bool) {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let directory = f.root.path().join("wal");
    let later = Deadline::after(std::time::Duration::from_secs(30));
    let (owner, manifest) = if later_explicit {
        EncryptedManifestFiles::reopen_until(
            &directory,
            &f.config,
            &f.governor,
            &f.memory,
            f.provider.as_ref(),
            trusted_root(),
            later,
        )
    } else {
        EncryptedManifestFiles::reopen(
            &directory,
            &f.config,
            &f.governor,
            &f.memory,
            f.provider.as_ref(),
            trusted_root(),
        )
    }
    .unwrap();
    let before = f.files();
    let used = f.memory.snapshot().memory.used;
    let original = Deadline::after(std::time::Duration::from_secs(2));
    let observer_memory = cognivium_common::SharedMemoryBudget::new(4096);
    let operation = observed.then(|| {
        f.governor
            .observe_scoped_operation(
                &observer_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: 64,
                },
                original,
            )
            .unwrap()
    });
    let provider = f.provider.clone();
    provider.arm_next();
    let calls = provider.generates.load(Ordering::SeqCst);
    let governor = &f.governor;
    let result = std::thread::scope(|scope| {
        let _release = ReleasePrefixProvider(provider.clone());
        let worker = scope.spawn(move || {
            if let Some(operation) = operation {
                operation.run(|| owner.prepare_next_publication(&manifest, [0xB7; 16]))
            } else {
                governor.run_with_write_deadline(Some(original), || {
                    owner.prepare_next_publication(&manifest, [0xB7; 16])
                })
            }
        });
        provider.wait_until_entered();
        while original.check().is_ok() {
            std::thread::yield_now();
        }
        provider.release();
        worker.join().unwrap()
    });
    let error = result.err();
    let count = provider.generates.load(Ordering::SeqCst) - calls;
    eprintln!(
        "original_control_provider_deadline observed={observed} later_explicit={later_explicit} generate_calls={count} result={:?}",
        error.as_ref().map(|e| e.code.as_str())
    );
    assert_eq!(f.files(), before);
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(observer_memory.usage().used, 0);
    assert_eq!(f.runtime.head(), 0);
    assert!(!f.runtime.is_fenced());
    assert_eq!(
        count, 1,
        "original expired operation must stop the next Control key"
    );
    let error = error.expect("original expiry cannot produce prepared keys");
    assert_eq!(
        error.code,
        if observed {
            "IO_OPERATION_DEADLINE"
        } else {
            "IO_ADMISSION_TIMEOUT"
        }
    );
}

#[test]
fn provider_deadline_unobserved_original_scope_stops_next_control_key_with_explicit_none() {
    original_control_provider_pause_refuses_next_key(false, false);
}

#[test]
fn provider_deadline_observed_original_scope_stops_next_control_key_with_explicit_none() {
    original_control_provider_pause_refuses_next_key(true, false);
}

#[test]
fn provider_deadline_original_scope_precedes_a_later_explicit_control_endpoint() {
    original_control_provider_pause_refuses_next_key(false, true);
}

#[test]
fn provider_deadline_double_none_keeps_original_two_keys_without_minting_an_account() {
    let mut retained = RetainedStreamFixture::new();
    let f = retained.0.as_mut().unwrap();
    let (owner, manifest) = EncryptedManifestFiles::reopen(
        &f.root.path().join("wal"),
        &f.config,
        &f.governor,
        &f.memory,
        f.provider.as_ref(),
        trusted_root(),
    )
    .unwrap();
    let files = f.files();
    let used = f.memory.snapshot().memory.used;
    let calls = f.provider.generates.load(Ordering::SeqCst);
    let prepared = f
        .governor
        .run_with_write_deadline(None, || {
            owner.prepare_next_publication(&manifest, [0xB8; 16])
        })
        .unwrap();
    assert_eq!(f.provider.generates.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(
        f.governor.capture_required_operation().unwrap_err().code,
        "IO_OPERATION_REQUIRED"
    );
    drop(prepared);
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), files);
}

#[test]
fn provider_deadline_live_scope_preserves_provider_error_and_unwind_with_exact_refund() {
    for panic in [false, true] {
        let mut retained = RetainedStreamFixture::new();
        let f = retained.0.as_mut().unwrap();
        let (owner, manifest) = EncryptedManifestFiles::reopen(
            &f.root.path().join("wal"),
            &f.config,
            &f.governor,
            &f.memory,
            f.provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        let before = f.files();
        let used = f.memory.snapshot().memory.used;
        if panic {
            f.provider.forbid_calls.store(true, Ordering::SeqCst);
        } else {
            f.provider.fail_generate_offset(1);
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.governor.run_with_write_deadline(
                Some(Deadline::after(std::time::Duration::from_secs(30))),
                || owner.prepare_next_publication(&manifest, [0xB9; 16]),
            )
        }));
        if panic {
            assert!(result.is_err());
            f.provider.forbid_calls.store(false, Ordering::SeqCst);
        } else {
            assert_eq!(
                result.unwrap().unwrap_err().code,
                "KEY_PROVIDER_UNAVAILABLE"
            );
        }
        assert_eq!(f.memory.snapshot().memory.used, used);
        assert_eq!(f.files(), before);
        assert!(!f.runtime.is_fenced());
    }
}
