#[test]
fn authenticated_freeze_legacy_witness_mismatch_rejects_before_segment_key() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = GatedProvider::default();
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
    let expected = manifest(current.identity().clone());
    let receipt = manifests.publish(&expected, &Hooks::default()).unwrap();
    current.activate(&receipt).unwrap();
    current
        .append(1, b"legacy-order", &Hooks::default())
        .unwrap();
    let prepared_current = segments.prepare_next_current(2, 2).unwrap();
    let prepared_manifest = manifests
        .prepare_next_publication(&expected, prepared_current.object_id())
        .unwrap();
    current.witness.commit_seq = 99;
    let before = provider.decrypts.load(Ordering::SeqCst);
    let error = segments
        .rotate_current_prepared(
            current,
            &expected,
            &mut manifests,
            ReplacementTransition::Rotate,
            (prepared_current, prepared_manifest),
            &Hooks::default(),
        )
        .err()
        .expect("legacy witness mismatch must reject rotation");
    assert_eq!(error.code, "WAL_CORRUPT");
    assert!(error.message.contains("witness writer state"));
    assert_eq!(
        provider.decrypts.load(Ordering::SeqCst),
        before + 1,
        "the original witness mismatch must reject before segment KMS authentication"
    );
}

#[test]
fn authenticated_freeze_append_after_ready_rejects_cas_before_local_source_publication() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    runtime.append(b"auth-ready-first").unwrap();
    let ready = authenticate_freeze(
        &runtime,
        Deadline::after(std::time::Duration::from_secs(30)),
    );
    runtime.append(b"auth-ready-concurrent").unwrap();
    let head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    provider.forbid_calls.store(true, Ordering::SeqCst);
    let error = runtime
        .publish_authenticated_freeze_until(
            ready,
            Deadline::after(std::time::Duration::from_secs(30)),
        )
        .unwrap_err();
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert!(error.retryable);
    assert_eq!(
        std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
        head
    );
    assert_eq!(runtime.append(b"auth-ready-live").unwrap(), 3);
    provider.forbid_calls.store(false, Ordering::SeqCst);
}

fn authenticate_freeze(
    runtime: &crate::EncryptedWalRuntime,
    deadline: Deadline,
) -> crate::AuthenticatedEncryptedWalFreeze {
    runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare_until(deadline)
        .unwrap()
        .authenticate_parent_until(deadline)
        .unwrap()
}

#[test]
fn authenticated_freeze_publication_calls_no_provider_and_recovers_exact_records() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let account = memory.clone();
    let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    runtime.append(b"authenticated-first").unwrap();
    let before_memory = account.snapshot().memory.used;
    let prepared = runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    let before_auth = provider.decrypts.load(Ordering::SeqCst);
    let ready = prepared
        .authenticate_parent_until(Deadline::after(std::time::Duration::from_secs(30)))
        .unwrap();
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), before_auth + 4);
    assert!(account.snapshot().memory.used > before_memory);
    let debug = format!("{ready:?}");
    assert!(!debug.contains(KEY) && !debug.contains(root.path().to_str().unwrap()));
    let calls = (
        provider.generates.load(Ordering::SeqCst),
        provider.decrypts.load(Ordering::SeqCst),
    );
    provider.forbid_calls.store(true, Ordering::SeqCst);
    runtime
        .publish_authenticated_freeze_until(
            ready,
            Deadline::after(std::time::Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        (
            provider.generates.load(Ordering::SeqCst),
            provider.decrypts.load(Ordering::SeqCst)
        ),
        calls
    );
    assert_eq!(account.snapshot().memory.used, before_memory);
    assert_eq!(runtime.append(b"authenticated-second").unwrap(), 2);
    assert!(runtime.retention_anchor().is_none());
    assert!(runtime.retention_anchor_epoch().is_none());
    provider.forbid_calls.store(false, Ordering::SeqCst);
    drop(runtime);
    let config = WalConfig::default();
    let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
    let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let mut records = Vec::new();
    let (reopened, _) = crate::EncryptedWalRuntime::open_existing(
        root.path(),
        runtime_resources(config, governor, memory, provider),
        Hooks::default(),
        |frame| {
            records.push((frame.commit_seq, frame.payload));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        records,
        [
            (1, b"authenticated-first".to_vec()),
            (2, b"authenticated-second".to_vec())
        ]
    );
    assert_eq!(reopened.head(), 2);
}

#[test]
fn authenticated_freeze_last_decrypt_is_off_runtime_and_old_cas_cannot_publish() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    runtime.append(b"auth-cas-first").unwrap();
    let prepared = runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    provider.arm_next_decrypt();
    let authenticate = std::thread::spawn(move || {
        prepared.authenticate_parent_until(Deadline::after(std::time::Duration::from_secs(30)))
    });
    provider.wait_until_entered();
    assert_eq!(runtime.append(b"auth-cas-concurrent").unwrap(), 2);
    provider.release();
    let error = authenticate.join().unwrap().unwrap_err();
    let head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert!(error.retryable);
    assert_eq!(
        std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
        head
    );
    assert_eq!(runtime.append(b"auth-cas-live").unwrap(), 3);
    provider.forbid_calls.store(false, Ordering::SeqCst);
}

#[test]
fn authenticated_freeze_each_final_key_denial_leaves_writer_and_namespace_unchanged() {
    for offset in 1..=4 {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        runtime.append(b"auth-deny-first").unwrap();
        let prepared = runtime
            .capture_prepared_freeze()
            .unwrap()
            .unwrap()
            .prepare()
            .unwrap();
        let head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
        let entries = std::fs::read_dir(root.path().join("wal")).unwrap().count();
        provider.deny_decrypt_at.store(
            provider.decrypts.load(Ordering::SeqCst) + offset,
            Ordering::SeqCst,
        );
        let error = prepared
            .authenticate_parent_until(Deadline::after(std::time::Duration::from_secs(30)))
            .unwrap_err();
        assert_eq!(error.code, "KEY_ACCESS_DENIED", "offset {offset}");
        assert_eq!(
            std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap(),
            head
        );
        assert_eq!(
            std::fs::read_dir(root.path().join("wal")).unwrap().count(),
            entries
        );
        assert_eq!(runtime.append(b"auth-deny-live").unwrap(), 2);
    }
}

#[test]
fn authenticated_freeze_original_deadline_cannot_be_renewed_at_authentication_or_publication() {
    for expire_after_auth in [false, true] {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            Hooks::default(),
        )
        .unwrap();
        runtime.append(b"auth-deadline-first").unwrap();
        let deadline = Deadline::after(std::time::Duration::from_secs(2));
        let prepared = runtime
            .capture_prepared_freeze()
            .unwrap()
            .unwrap()
            .prepare_until(deadline)
            .unwrap();
        let later = Deadline::after(std::time::Duration::from_secs(30));
        let ready = if expire_after_auth {
            Some(prepared.authenticate_parent_until(later).unwrap())
        } else {
            std::thread::sleep(deadline.remaining() + std::time::Duration::from_millis(10));
            let calls = (
                provider.generates.load(Ordering::SeqCst),
                provider.decrypts.load(Ordering::SeqCst),
            );
            assert_eq!(
                prepared.authenticate_parent_until(later).unwrap_err().code,
                "IO_ADMISSION_TIMEOUT"
            );
            assert_eq!(
                (
                    provider.generates.load(Ordering::SeqCst),
                    provider.decrypts.load(Ordering::SeqCst)
                ),
                calls
            );
            None
        };
        if let Some(ready) = ready {
            std::thread::sleep(deadline.remaining() + std::time::Duration::from_millis(10));
            provider.forbid_calls.store(true, Ordering::SeqCst);
            assert_eq!(
                runtime
                    .publish_authenticated_freeze_until(ready, later)
                    .unwrap_err()
                    .code,
                "IO_ADMISSION_TIMEOUT"
            );
            provider.forbid_calls.store(false, Ordering::SeqCst);
        }
        assert_eq!(runtime.append(b"auth-deadline-live").unwrap(), 2);
    }
}

#[test]
fn authenticated_freeze_owner_drop_unwind_and_parent_budget_are_refunded() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let account = memory.clone();
    let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    runtime.append(b"auth-memory").unwrap();
    let baseline = account.snapshot().memory.used;
    let ready = authenticate_freeze(
        &runtime,
        Deadline::after(std::time::Duration::from_secs(30)),
    );
    assert!(account.snapshot().memory.used > baseline);
    drop(ready);
    assert_eq!(account.snapshot().memory.used, baseline);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ready = authenticate_freeze(
                &runtime,
                Deadline::after(std::time::Duration::from_secs(30)),
            );
            panic!("cancel authenticated rotation");
        }))
        .is_err()
    );
    assert_eq!(account.snapshot().memory.used, baseline);
    let prepared = runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap();
    let usage = account.snapshot().memory;
    let held = account
        .reserve_adapter_decode(usage.limit - usage.used)
        .unwrap();
    let calls = provider.decrypts.load(Ordering::SeqCst);
    assert_eq!(
        prepared
            .authenticate_parent_until(Deadline::after(std::time::Duration::from_secs(30)))
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(provider.decrypts.load(Ordering::SeqCst), calls);
    drop(held);
    assert_eq!(account.snapshot().memory.used, baseline);
    assert_eq!(runtime.append(b"auth-memory-live").unwrap(), 2);
}

#[test]
fn authenticated_freeze_changed_pointer_slot_or_namespace_rejects_before_writer_take() {
    for target in [
        "pointer",
        "slot",
        "truncated",
        "orphan",
        "symlink",
        "resealed",
        "witness",
        "segment",
    ] {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(
                config.clone(),
                governor.clone(),
                memory.clone(),
                provider.clone(),
            ),
            Hooks::default(),
        )
        .unwrap();
        runtime.append(b"auth-tamper").unwrap();
        let directory = root.path().join("wal");
        let (owner, model) = EncryptedManifestFiles::reopen(
            &directory,
            &config,
            &governor,
            &memory,
            provider.as_ref(),
            trusted_root(),
        )
        .unwrap();
        let slot = owner.selected_slot_path().unwrap();
        let ready = authenticate_freeze(
            &runtime,
            Deadline::after(std::time::Duration::from_secs(30)),
        );
        let pointer = directory.join("MANIFEST.head");
        let changed = match target {
            "slot" => slot,
            "witness" => files::encrypted_witness_path(&directory, model.current.id),
            "segment" => files::encrypted_segment_path(&directory, model.current.id),
            _ => pointer.clone(),
        };
        let original = std::fs::read(&changed).unwrap();
        let mut damaged = original.clone();
        match target {
            "truncated" => {
                damaged.pop();
            }
            "orphan" => {
                std::fs::write(directory.join("WAL-999999.enc"), b"orphan").unwrap();
            }
            "symlink" => {
                let saved = root.path().join("saved-pointer");
                std::fs::write(&saved, &original).unwrap();
                std::fs::remove_file(&pointer).unwrap();
                std::os::unix::fs::symlink(saved, &pointer).unwrap();
            }
            "resealed" => {
                let expected =
                    crate::encrypted_manifest_head::head_identity(DATABASE, DOMAIN).unwrap();
                let header = crate::encrypted_io::header_slice(&original).unwrap();
                let opener = cognivium_envelope_crypto::new_opener_for(
                    provider.as_ref(),
                    KEY,
                    expected,
                    header,
                )
                .unwrap();
                let decoded = crate::encrypted_manifest_head::open_head_from(
                    &opener,
                    DATABASE,
                    DOMAIN,
                    &mut original.as_slice(),
                    original.len(),
                    config.max_manifest_bytes,
                )
                .unwrap();
                let sealer =
                    cognivium_envelope_crypto::new_sealer_for(provider.as_ref(), KEY, expected)
                        .unwrap();
                damaged.clear();
                crate::encrypted_manifest_head::seal_head_to(
                    sealer,
                    DATABASE,
                    DOMAIN,
                    &decoded,
                    config.max_manifest_bytes,
                    &mut damaged,
                )
                .unwrap();
                assert_ne!(damaged, original);
            }
            _ => {
                let last = damaged.len() - 1;
                damaged[last] ^= 1;
            }
        }
        if !matches!(target, "orphan" | "symlink") {
            std::fs::write(&changed, &damaged).unwrap();
        }
        provider.forbid_calls.store(true, Ordering::SeqCst);
        assert!(
            runtime
                .publish_authenticated_freeze_until(
                    ready,
                    Deadline::after(std::time::Duration::from_secs(30))
                )
                .is_err(),
            "{target}"
        );
        assert!(!runtime.is_fenced(), "{target}");
        if target == "orphan" {
            std::fs::remove_file(directory.join("WAL-999999.enc")).unwrap();
        }
        if target == "symlink" {
            std::fs::remove_file(&pointer).unwrap();
        }
        std::fs::write(&changed, &original).unwrap();
        assert_eq!(runtime.append(b"auth-tamper-live").unwrap(), 2);
        provider.forbid_calls.store(false, Ordering::SeqCst);
    }
}

#[test]
fn authenticated_freeze_foreign_owner_rejects_without_provider_or_namespace_access() {
    let (root, config, governor, memory, _) = fixture();
    write_runtime_root(root.path());
    let provider = Arc::new(GatedProvider::default());
    let mut first = crate::EncryptedWalRuntime::initialize_empty(
        root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    first.append(b"auth-owner-first").unwrap();
    let ready = authenticate_freeze(&first, Deadline::after(std::time::Duration::from_secs(30)));
    let (second_root, config, governor, memory, _) = fixture();
    write_runtime_root(second_root.path());
    let mut second = crate::EncryptedWalRuntime::initialize_empty(
        second_root.path(),
        runtime_resources(config, governor, memory, provider.clone()),
        Hooks::default(),
    )
    .unwrap();
    second.append(b"auth-owner-second").unwrap();
    provider.forbid_calls.store(true, Ordering::SeqCst);
    let error = second
        .publish_authenticated_freeze_until(
            ready,
            Deadline::after(std::time::Duration::from_secs(30)),
        )
        .unwrap_err();
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert!(error.retryable);
    assert_eq!(second.append(b"auth-owner-live").unwrap(), 2);
    provider.forbid_calls.store(false, Ordering::SeqCst);
}

#[test]
fn authenticated_freeze_original_publication_faults_recover_only_complete_parent_or_successor() {
    for (point, stage) in [
        (FaultPoint::V4SegmentCreated, "segment.create"),
        (FaultPoint::V4SegmentFileSynced, "segment.sync"),
        (FaultPoint::V4SegmentDirectorySynced, "segment.directory_sync"),
        (FaultPoint::V4WitnessCreated, "witness.create"),
        (FaultPoint::V4WitnessFileSynced, "witness.sync"),
        (FaultPoint::V4WitnessDirectorySynced, "witness.directory_sync"),
        (FaultPoint::V4SlotFileSynced, "control.slot.sync"),
        (FaultPoint::V4SlotReplaced, "control.slot.replace"),
        (FaultPoint::V4SlotDirectorySynced, "control.slot.directory_sync"),
        (FaultPoint::V4HeadFileSynced, "control.head.sync"),
        (FaultPoint::V4HeadReplaced, "control.head.replace"),
        (FaultPoint::V4HeadDirectorySynced, "control.head.directory_sync"),
        (FaultPoint::V4BeforeMemoryInstall, "control.install"),
    ] {
        let (root, config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        let provider = Arc::new(GatedProvider::default());
        let hooks = Hooks::default();
        let controller = hooks.controller.clone();
        let mut runtime = crate::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(config, governor, memory, provider.clone()),
            hooks,
        )
        .unwrap();
        runtime.append(b"auth-fault-durable").unwrap();
        let ready = authenticate_freeze(
            &runtime,
            Deadline::after(std::time::Duration::from_secs(30)),
        );
        controller.arm(point, 1, FaultAction::Error).unwrap();
        provider.forbid_calls.store(true, Ordering::SeqCst);
        let error = runtime
            .publish_authenticated_freeze_until(
                ready,
                Deadline::after(std::time::Duration::from_secs(30)),
            )
            .unwrap_err();
        assert_eq!(error.code, "INJECTED_IO_ERROR");
        assert!(!error.retryable);
        assert!(error.message.contains(&format!("stage={stage}:")), "{point:?}: {error:?}");
        assert!(error.message.contains(&format!("injected I/O error at {point:?}")), "{error:?}");
        assert!(runtime.is_fenced());
        provider.forbid_calls.store(false, Ordering::SeqCst);
        drop(runtime);
        let config = WalConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
        let mut records = Vec::new();
        let (reopened, _) = crate::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |frame| {
                records.push((frame.commit_seq, frame.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records, [(1, b"auth-fault-durable".to_vec())], "{point:?}");
        assert_eq!(reopened.head(), 1);
        assert!(reopened.capture_prepared_freeze().unwrap().is_none());
    }
}
