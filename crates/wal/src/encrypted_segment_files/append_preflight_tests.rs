struct AppendPreflightFixture {
    root: tempfile::TempDir,
    runtime: crate::EncryptedWalRuntime,
    provider: Arc<GatedProvider>,
    memory: WalRecoveryMemory,
    config: WalConfig,
    governor: DeviceIoGovernor,
}

impl AppendPreflightFixture {
    fn new(hooks: Hooks) -> Self {
        let (root, mut config, governor, memory, _) = fixture();
        write_runtime_root(root.path());
        config.segment_bytes = 1024;
        let provider = Arc::new(GatedProvider::default());
        let runtime = crate::EncryptedWalRuntime::initialize_empty(
            root.path(),
            runtime_resources(
                config.clone(),
                governor.clone(),
                memory.clone(),
                provider.clone(),
            ),
            hooks,
        )
        .unwrap();
        Self {
            root,
            runtime,
            provider,
            memory,
            config,
            governor,
        }
    }

    fn fill(&mut self) {
        assert_eq!(
            self.runtime.append_without_rotation(&[0xA5; 1024]).unwrap(),
            1
        );
    }

    fn reserve_all_but(&self, remaining: u64) -> cognivium_resource_governor::DeviceCapacityPermit {
        let free =
            cognivium_resource_governor::filesystem_available_bytes(self.root.path()).unwrap();
        let emergency = self.config.capacity_emergency_reserve_bytes;
        self.governor
            .reserve_capacity(free, free - emergency - remaining, emergency)
            .unwrap()
    }

    fn files(&self) -> std::collections::BTreeMap<String, Vec<u8>> {
        std::fs::read_dir(self.root.path().join("wal"))
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (
                    entry.file_name().into_string().unwrap(),
                    std::fs::read(entry.path()).unwrap(),
                )
            })
            .collect()
    }

    fn records(self) -> Vec<(u64, Vec<u8>)> {
        let Self {
            root,
            runtime,
            provider,
            memory,
            config,
            governor,
        } = self;
        provider.forbid_calls.store(false, Ordering::SeqCst);
        drop(runtime);
        let mut records = Vec::new();
        let (reopened, _) = crate::EncryptedWalRuntime::open_existing(
            root.path(),
            runtime_resources(config, governor, memory, provider),
            Hooks::default(),
            |record| {
                records.push((record.commit_seq, record.payload));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(reopened.head(), records.last().map_or(0, |record| record.0));
        records
    }
}

#[test]
fn append_preflight_ready_and_full_capture_have_no_provider_or_file_side_effects() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert!(f.runtime.capture_append_rotation(7).unwrap().is_none());
    assert_eq!(f.files(), before);
    f.fill();
    let before = f.files();
    let used = f.memory.snapshot().memory.used;
    for _ in 0..2 {
        let request = f.runtime.capture_append_rotation(7).unwrap().unwrap();
        assert!(!format!("{request:?}").contains(KEY));
        drop(request);
    }
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
}

#[test]
fn append_preflight_no_implicit_rotation_preserves_full_writer_and_namespace() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    for _ in 0..2 {
        assert_eq!(
            f.runtime.append_without_rotation(b"next").unwrap_err().code,
            "WAL_ROTATION_REQUIRED"
        );
    }
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.files(), before);
}

#[test]
fn append_preflight_invalid_payload_refuses_before_key_preparation_even_when_full() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    for full in [false, true] {
        if full {
            f.fill();
        }
        let before = f.files();
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        for bytes in [64 * 1024 * 1024 + 1, usize::MAX] {
            assert_eq!(
                f.runtime.capture_append_rotation(bytes).unwrap_err().code,
                "WAL_BACKPRESSURE"
            );
        }
        assert_eq!(f.files(), before);
        assert!(!f.runtime.is_fenced());
    }
}

#[test]
fn append_preflight_authenticated_rotation_then_local_append_recovers_exact_records() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let ready = f
        .runtime
        .capture_append_rotation(4)
        .unwrap()
        .unwrap()
        .prepare_until(deadline)
        .unwrap()
        .authenticate_parent_until(deadline)
        .unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    f.runtime
        .publish_authenticated_freeze_until(ready, deadline)
        .unwrap();
    assert_eq!(f.runtime.head(), 1);
    assert!(f.runtime.capture_append_rotation(4).unwrap().is_none());
    assert_eq!(f.runtime.append_without_rotation(b"next").unwrap(), 2);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, b"next".to_vec())]);
}

#[test]
fn append_preflight_explicit_and_legacy_rotations_recover_same_history() {
    let mut legacy = AppendPreflightFixture::new(Hooks::default());
    let mut explicit = AppendPreflightFixture::new(Hooks::default());
    for sequence in 1..=3 {
        let payload = vec![sequence as u8; 1024];
        assert_eq!(legacy.runtime.append(&payload).unwrap(), sequence);
        if let Some(request) = explicit
            .runtime
            .capture_append_rotation(payload.len())
            .unwrap()
        {
            let deadline = Deadline::after(std::time::Duration::from_secs(30));
            let ready = request
                .prepare_until(deadline)
                .unwrap()
                .authenticate_parent_until(deadline)
                .unwrap();
            explicit.provider.forbid_calls.store(true, Ordering::SeqCst);
            explicit
                .runtime
                .publish_authenticated_freeze_until(ready, deadline)
                .unwrap();
        } else {
            explicit.provider.forbid_calls.store(true, Ordering::SeqCst);
        }
        assert_eq!(
            explicit.runtime.append_without_rotation(&payload).unwrap(),
            sequence
        );
        explicit
            .provider
            .forbid_calls
            .store(false, Ordering::SeqCst);
    }
    let records = explicit.records();
    assert_eq!(records.len(), 3);
    assert_eq!(legacy.records(), records);
}

#[test]
fn append_preflight_ready_capture_cannot_cross_an_actual_competing_rotation() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let ready = f
        .runtime
        .capture_append_rotation(4)
        .unwrap()
        .unwrap()
        .prepare_until(deadline)
        .unwrap()
        .authenticate_parent_until(deadline)
        .unwrap();
    assert_eq!(f.runtime.append(b"concurrent").unwrap(), 2);
    let before = f.files();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        f.runtime
            .publish_authenticated_freeze_until(ready, deadline)
            .unwrap_err()
            .code,
        "ENCRYPTED_WAL_FREEZE_STALE"
    );
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.append_without_rotation(b"still-live").unwrap(), 3);
    assert_eq!(
        f.records(),
        [
            (1, vec![0xA5; 1024]),
            (2, b"concurrent".to_vec()),
            (3, b"still-live".to_vec())
        ]
    );
}

#[test]
fn append_preflight_original_deadline_and_drop_refund_without_consuming_writer() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let before = f.files();
    let used = f.memory.snapshot().memory.used;
    let request = f.runtime.capture_append_rotation(4).unwrap().unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        request
            .prepare_until(Deadline::after(std::time::Duration::ZERO))
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let ready = f
        .runtime
        .capture_append_rotation(4)
        .unwrap()
        .unwrap()
        .prepare_until(deadline)
        .unwrap()
        .authenticate_parent_until(deadline)
        .unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    assert_eq!(
        f.runtime
            .publish_authenticated_freeze_until(ready, Deadline::after(std::time::Duration::ZERO))
            .unwrap_err()
            .code,
        "IO_ADMISSION_TIMEOUT"
    );
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(f.files(), before);
    assert!(!f.runtime.is_fenced());
    drop(f.runtime.capture_append_rotation(4).unwrap().unwrap());
    assert_eq!(f.memory.snapshot().memory.used, used);
}

#[test]
fn append_preflight_local_io_uncertainty_keeps_original_fence_and_authenticated_recovery() {
    for point in [
        FaultPoint::V4RecordWritten,
        FaultPoint::V4RecordFileSynced,
        FaultPoint::V4WitnessFrameWritten,
        FaultPoint::V4WitnessFrameSynced,
        FaultPoint::V4RecordBeforeInstall,
    ] {
        let hooks = Hooks::default();
        let mut f = AppendPreflightFixture::new(hooks.clone());
        hooks.controller.arm(point, 1, FaultAction::Error).unwrap();
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        assert_eq!(
            f.runtime
                .append_without_rotation(b"uncertain")
                .unwrap_err()
                .code,
            "INJECTED_IO_ERROR"
        );
        assert_eq!(f.runtime.head(), 0);
        assert!(f.runtime.is_fenced());
        assert_eq!(
            f.runtime.capture_append_rotation(1).unwrap_err().code,
            "RECOVERY_REQUIRED"
        );
        assert_eq!(
            f.runtime
                .append_without_rotation(b"retry")
                .unwrap_err()
                .code,
            "RECOVERY_REQUIRED"
        );
        let records = f.records();
        assert!(
            records.is_empty() || records == [(1, b"uncertain".to_vec())],
            "point={point:?}"
        );
    }
}

#[test]
fn append_preflight_preserves_original_threshold_error_order_and_checked_counters() {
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
    current.config.segment_bytes = current.bytes;
    assert_eq!(
        current.plan_append(2, 1).err().unwrap().code,
        "RECOVERY_REQUIRED"
    );
    // Activation is proven by the original manifest receipt, never a test flag.
    let receipt = manifests
        .publish(&manifest(current.identity().clone()), &Hooks::default())
        .unwrap();
    current.activate(&receipt).unwrap();
    assert_eq!(current.plan_append(2, 1).err().unwrap().code, "WAL_CORRUPT");
    assert_eq!(
        current.plan_append(1, 1).err().unwrap().code,
        "WAL_ROTATION_REQUIRED"
    );
    current.config.segment_bytes = config.segment_bytes;
    let witness_bytes = current.witness_bytes;
    current.witness_bytes = config.segment_bytes - encrypted_witness::FRAME_BYTES as u64;
    assert!(current.plan_append(1, 1).is_ok());
    current.witness_bytes += 1;
    assert_eq!(
        current.plan_append(1, 1).err().unwrap().code,
        "WAL_ROTATION_REQUIRED"
    );
    current.witness_bytes = u64::MAX;
    assert_eq!(
        current.plan_append(1, 1).err().unwrap().code,
        "WAL_BACKPRESSURE"
    );
    current.witness_bytes = witness_bytes;
    let frame_count = current.frame_count;
    current.frame_count = u64::MAX;
    assert_eq!(
        current.plan_append(1, 1).err().unwrap().code,
        "WAL_BACKPRESSURE"
    );
    current.frame_count = frame_count;
    current.next_commit_seq = u64::MAX;
    assert_eq!(
        current.plan_append(u64::MAX, 1).err().unwrap().code,
        "WAL_BACKPRESSURE"
    );
    current.next_commit_seq = 1;
    // The original target is checked before appending, not a new maximum record cap.
    current.config.segment_bytes = current
        .bytes
        .max(current.witness_bytes + encrypted_witness::FRAME_BYTES as u64)
        + 1;
    current.append(1, &[7; 1024], &Hooks::default()).unwrap();
    assert_eq!(
        current.plan_append(2, 1).err().unwrap().code,
        "WAL_ROTATION_REQUIRED"
    );
}

#[test]
fn replacement_capacity_lost_after_authentication_preserves_writer_and_exact_retry() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let before = f.files();
    let used = f.memory.snapshot().memory.used;
    let payload = b"next";
    let ready = f
        .runtime
        .capture_append_rotation(payload.len())
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);

    // Occupy the shared ledger without racing host free-space fluctuations.
    let external = f.governor.reserve_capacity(u64::MAX, u64::MAX, 0).unwrap();
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let error = f.runtime.publish_authenticated_freeze(ready).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert_eq!(f.files(), before);
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.head(), 1);
    assert_eq!(f.memory.snapshot().memory.used, used);
    assert_eq!(
        f.governor.snapshot().unwrap().capacity.reserved_bytes,
        u64::MAX
    );

    drop(external);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    assert_eq!(f.runtime.append(payload).unwrap(), 2);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, payload.to_vec())]);
}

#[test]
fn admitted_rotation_keeps_control_capacity_when_another_owner_takes_the_balance() {
    let hooks = Hooks::default();
    let mut f = AppendPreflightFixture::new(hooks.clone());
    f.fill();
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    let pause = hooks
        .controller
        .arm_releasable_pause(FaultPoint::V4SegmentCreated, 1)
        .unwrap();
    let competitor = f.governor.clone();
    let emergency = f.config.capacity_emergency_reserve_bytes;
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| f.runtime.publish_authenticated_freeze(ready));
        assert!(
            pause
                .wait_until_entered(std::time::Duration::from_secs(30))
                .unwrap()
        );
        let ledger = competitor.snapshot().unwrap().capacity;
        assert!(ledger.reserved_bytes > 0);
        // Use the same statvfs observation as the writer. Reserving the balance
        // exercises shared accounting without actually filling the filesystem.
        let balance = ledger.last_available_bytes - emergency - ledger.reserved_bytes;
        let other = competitor.reserve_capacity(ledger.last_available_bytes, balance, emergency);
        pause.release();
        let _other = other.unwrap();
        writer
            .join()
            .unwrap()
            .expect("admitted rotation lost capacity before Control publication");
    });
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(
        f.runtime
            .append_without_rotation(b"after-rotation")
            .unwrap(),
        2
    );
    assert_eq!(
        f.records(),
        [(1, vec![0xA5; 1024]), (2, b"after-rotation".to_vec())]
    );
}

#[test]
fn replacement_control_shortage_preserves_files_and_live_writer() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let before = f.files();
    let ready = f
        .runtime
        .capture_prepared_freeze()
        .unwrap()
        .unwrap()
        .prepare()
        .unwrap()
        .authenticate_parent()
        .unwrap();
    let other = f.reserve_all_but(1024 * 1024);
    let error = f.runtime.publish_authenticated_freeze(ready).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(
        !f.runtime.is_fenced(),
        "capacity rejection fenced the live writer"
    );
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.head(), 1);
    drop(other);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.runtime.append(b"after-release").unwrap(), 2);
    assert_eq!(
        f.records(),
        [(1, vec![0xA5; 1024]), (2, b"after-release".to_vec())]
    );
}

#[test]
fn prepared_retention_control_shortage_leaves_plan_reusable_and_suffix_intact() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    f.runtime.rotate().unwrap();
    let plan = f
        .runtime
        .prepare_retention_plan_at_sealed_head(crate::EncryptedWalRetentionPlanMode::Advance)
        .unwrap();
    let anchor = planned_anchor(1, "capacity-retry");
    assert_eq!(f.runtime.append(b"suffix").unwrap(), 2);
    let before = f.files();
    let prepared = f
        .runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    let external = f.reserve_all_but(1024 * 1024);
    let error = f
        .runtime
        .publish_prepared_retention(&plan, &anchor, prepared)
        .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable);
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.head(), 2);
    assert_eq!(f.runtime.retention_anchor(), None);
    assert_eq!(f.files(), before);
    drop(external);
    let retry = f
        .runtime
        .capture_retention_publication(&plan, &anchor)
        .unwrap()
        .prepare()
        .unwrap();
    f.runtime
        .publish_prepared_retention(&plan, &anchor, retry)
        .unwrap();
    assert_eq!(f.runtime.retention_anchor(), Some(&anchor));
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(2, b"suffix".to_vec())]);
}

#[test]
fn direct_append_rotation_capacity_denial_preserves_writer_and_exact_retry() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let original = f.files();
    let other = f.reserve_all_but(1024 * 1024);
    let err = f.runtime.append(b"direct-retry").unwrap_err();
    assert_eq!(err.code, "DEVICE_CAPACITY");
    assert!(err.retryable);
    assert!(
        !f.runtime.is_fenced(),
        "pre-publication capacity denial fenced the writer"
    );
    assert_eq!(f.files(), original);
    assert_eq!(f.runtime.head(), 1);
    drop(other);
    assert_eq!(f.runtime.append(b"direct-retry").unwrap(), 2);
    assert_eq!(
        f.records(),
        [(1, vec![0xA5; 1024]), (2, b"direct-retry".to_vec())]
    );
}

#[test]
fn direct_append_reserves_record_and_control_through_rotation() {
    let hooks = Hooks::default();
    let mut f = AppendPreflightFixture::new(hooks.clone());
    f.fill();
    let pause = hooks
        .controller
        .arm_releasable_pause(FaultPoint::V4SegmentCreated, 1)
        .unwrap();
    let competitor = f.governor.clone();
    let emergency = f.config.capacity_emergency_reserve_bytes;
    let manifest_bound = f.config.max_manifest_bytes as u64;
    // Large enough that the released replacement-prefix allowance does not cover this record.
    let payload = vec![0xA3; 2 * 1024 * 1024];
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| f.runtime.append(&payload));
        assert!(
            pause
                .wait_until_entered(std::time::Duration::from_secs(30))
                .unwrap()
        );
        let ledger = competitor.snapshot().unwrap().capacity;
        let balance = ledger.last_available_bytes - emergency - ledger.reserved_bytes;
        let other = competitor.reserve_capacity(ledger.last_available_bytes, balance, emergency);
        pause.release();
        let _other = other.unwrap();
        assert_eq!(writer.join().unwrap().unwrap(), 2);
        assert!(ledger.reserved_bytes >= manifest_bound + payload.len() as u64);
    });
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, payload)]);
}

#[test]
fn direct_retention_shortage_keeps_files_and_anchor_retryable() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let anchor = planned_anchor(1, "native-capacity");
    let original = f.files();
    let other = f.reserve_all_but(1024 * 1024);
    let error = f.runtime.advance_retention(anchor.clone()).unwrap_err();
    assert!(error.retryable);
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.retention_anchor(), None);
    assert_eq!(f.files(), original);
    drop(other);
    f.runtime.advance_retention(anchor.clone()).unwrap();
    assert_eq!(f.runtime.retention_anchor(), Some(&anchor));
    assert_eq!(f.runtime.append(b"suffix").unwrap(), 2);
    assert_eq!(f.records(), [(2, b"suffix".to_vec())]);
}

#[test]
fn direct_rotation_authenticates_old_segment_before_generating_replacement_keys() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let path = f.root.path().join("wal/WAL-000001.enc");
    let mut corrupt = std::fs::read(&path).unwrap();
    *corrupt.last_mut().unwrap() ^= 1;
    std::fs::write(&path, corrupt).unwrap();
    let before = f.files();
    let generates = f.provider.generates.load(Ordering::SeqCst);
    let error = f.runtime.append(b"must reject corrupt parent").unwrap_err();
    assert_ne!(error.code, "DEVICE_CAPACITY");
    assert!(f.runtime.is_fenced());
    assert_eq!(before, f.files());
    assert_eq!(f.provider.generates.load(Ordering::SeqCst), generates);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn direct_append_record_shortage_rejects_before_replacing_any_file() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let before = f.files();
    let payload = vec![0x17; 8 * 1024 * 1024];
    let required =
        append_capacity_bytes(RecordPlan::new(payload.len() as u64, 1).unwrap()).unwrap();
    // Enough for the replacement alone, too little for the original append as well.
    let external = f.reserve_all_but(20 * 1024 * 1024);
    let err = f.runtime.append(&payload).unwrap_err();
    assert_eq!(err.code, "DEVICE_CAPACITY");
    assert!(
        err.message.contains(&format!("requested={required},")),
        "{err:?}"
    );
    assert!(err.retryable && !f.runtime.is_fenced());
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.head(), 1);
    drop(external);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.runtime.append(&payload).unwrap(), 2);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, payload)]);
}

#[test]
fn direct_settlement_capacity_denial_preserves_proof_and_unresolved_history() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    let witness = f.root.path().join("wal/WITNESS-000001.enc");
    let witnessed_prefix = std::fs::metadata(&witness).unwrap().len();
    f.fill();
    drop(f.runtime);
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(witness)
        .unwrap();
    file.set_len(witnessed_prefix).unwrap();
    file.sync_all().unwrap();
    drop(file);
    let (runtime, _) = crate::EncryptedWalRuntime::open_existing(
        f.root.path(),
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
    f.runtime = runtime;
    let before = f.files();
    assert_eq!(f.runtime.unresolved_commits().len(), 1);
    let proof = crate::EncryptedWalSettlementProof {
        covered_range_count: 1,
        covered_head: 1,
        record_count: 1,
        replay_digest: [0x47; 32],
    };
    let external = f.reserve_all_but(1024 * 1024);
    let error = f.runtime.publish_settlement(proof).unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable && !f.runtime.is_fenced());
    assert_eq!(f.runtime.settlement_checkpoint().unwrap(), None);
    assert_eq!(f.runtime.unresolved_commits().len(), 1);
    assert_eq!(f.files(), before);
    drop(external);
    f.runtime.publish_settlement(proof).unwrap();
    assert_eq!(f.runtime.settlement_checkpoint().unwrap(), Some(proof));
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024])]);
}

#[test]
fn direct_planned_retention_capacity_denial_preserves_prefix() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    f.runtime.rotate().unwrap();
    let mode = crate::EncryptedWalRetentionPlanMode::Advance;
    let plan = f
        .runtime
        .prepare_retention_plan_at_sealed_head(mode)
        .unwrap();
    let anchor = planned_anchor(1, "direct-planned-capacity");
    let before = f.files();
    let external = f.reserve_all_but(1024 * 1024);
    let error = f
        .runtime
        .publish_retention_plan(plan, anchor.clone())
        .unwrap_err();
    assert_eq!(error.code, "DEVICE_CAPACITY");
    assert!(error.retryable && !f.runtime.is_fenced());
    assert_eq!(f.runtime.retention_anchor(), None);
    assert_eq!(f.files(), before);
    drop(external);
    let retry = f
        .runtime
        .prepare_retention_plan_at_sealed_head(mode)
        .unwrap();
    f.runtime
        .publish_retention_plan(retry, anchor.clone())
        .unwrap();
    assert_eq!(f.runtime.retention_anchor(), Some(&anchor));
    assert_eq!(f.runtime.append(b"after-plan").unwrap(), 2);
    assert_eq!(f.records(), [(2, b"after-plan".to_vec())]);
}

#[test]
fn direct_physical_segment_failure_fences_and_does_not_request_control_keys() {
    let hooks = Hooks::default();
    let mut f = AppendPreflightFixture::new(hooks.clone());
    f.fill();
    let generations = f.provider.generates.load(Ordering::SeqCst);
    hooks
        .controller
        .arm(FaultPoint::V4SegmentCreated, 1, FaultAction::Error)
        .unwrap();
    let err = f.runtime.append(b"pending").unwrap_err();
    assert_eq!(err.code, "INJECTED_IO_ERROR");
    assert!(f.runtime.is_fenced());
    assert_eq!(f.provider.generates.load(Ordering::SeqCst), generations + 2);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024])]);
}

fn authenticated_append_fixture(
    runtime: &crate::EncryptedWalRuntime,
    payload: &[u8],
    deadline: Option<Deadline>,
) -> crate::AuthenticatedEncryptedWalFreeze {
    let request = runtime
        .capture_append_rotation(payload.len())
        .unwrap()
        .unwrap();
    let prepared = match deadline {
        Some(deadline) => request.prepare_until(deadline),
        None => request.prepare(),
    }
    .unwrap();
    prepared.authenticate_parent().unwrap()
}

#[test]
fn authenticated_append_record_shortage_preserves_old_namespace_and_retry() {
    let mut f = AppendPreflightFixture::new(Hooks::default());
    f.fill();
    let payload = vec![0x5A; 8 * 1024 * 1024];
    let ready = authenticated_append_fixture(&f.runtime, &payload, None);
    let before = f.files();
    let competitor = f.reserve_all_but(20 * 1024 * 1024);
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let err = f
        .runtime
        .rotate_for_authenticated_append(ready, &payload, None)
        .expect_err("combined admission should fail");
    assert_eq!(err.code, "DEVICE_CAPACITY");
    let exact = append_capacity_bytes(RecordPlan::new(payload.len() as u64, 1).unwrap()).unwrap();
    assert!(
        err.message.contains(&format!("requested={exact},")),
        "{err:?}"
    );
    assert_eq!(f.files(), before);
    assert_eq!(f.runtime.head(), 1);
    assert!(!f.runtime.is_fenced());
    drop(competitor);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    f.provider.forbid_calls.store(false, Ordering::SeqCst);
    let ready = authenticated_append_fixture(&f.runtime, &payload, None);
    f.provider.forbid_calls.store(true, Ordering::SeqCst);
    let admitted = f
        .runtime
        .rotate_for_authenticated_append(ready, &payload, None)
        .unwrap();
    assert_eq!(
        f.governor.snapshot().unwrap().capacity.reserved_bytes,
        exact
    );
    assert_eq!(admitted.append().unwrap(), 2);
    assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, payload)]);
}

#[test]
fn authenticated_append_expiry_and_cancellation_refund_original_record() {
    for expire in [false, true] {
        let mut f = AppendPreflightFixture::new(Hooks::default());
        f.fill();
        let payload = b"original after rotation";
        let original = expire.then(|| Deadline::after(std::time::Duration::from_secs(5)));
        let ready = authenticated_append_fixture(&f.runtime, payload, original);
        f.provider.forbid_calls.store(true, Ordering::SeqCst);
        let admitted = f
            .runtime
            .rotate_for_authenticated_append(ready, payload, None)
            .unwrap();
        assert!(f.governor.snapshot().unwrap().capacity.reserved_bytes > 0);
        if let Some(deadline) = original {
            std::thread::sleep(deadline.remaining());
            assert_eq!(admitted.append().unwrap_err().code, "DEADLINE_EXCEEDED");
        } else {
            drop(admitted);
        }
        assert_eq!(f.governor.snapshot().unwrap().capacity.reserved_bytes, 0);
        assert!(!f.runtime.is_fenced());
        assert_eq!(f.runtime.head(), 1);
        assert_eq!(f.runtime.append_without_rotation(payload).unwrap(), 2);
        assert_eq!(f.records(), [(1, vec![0xA5; 1024]), (2, payload.to_vec())]);
    }
}

#[test]
fn authenticated_append_rejects_foreign_parent_before_record_admission() {
    let mut first = AppendPreflightFixture::new(Hooks::default());
    let mut other = AppendPreflightFixture::new(Hooks::default());
    first.fill();
    other.fill();
    let payload = b"original-tenant-private-record";
    let ready = authenticated_append_fixture(&first.runtime, payload, None);
    let before = other.files();
    let occupied = other
        .governor
        .reserve_capacity(u64::MAX, u64::MAX, 0)
        .unwrap();
    let observations = other.governor.snapshot().unwrap().capacity.observations;
    let error = other
        .runtime
        .rotate_for_authenticated_append(ready, payload, None)
        .unwrap_err();
    assert_eq!(error.code, "ENCRYPTED_WAL_FREEZE_STALE");
    assert_eq!(
        other.governor.snapshot().unwrap().capacity.observations,
        observations
    );
    assert_eq!(other.files(), before);
    assert!(!other.runtime.is_fenced());
    drop(occupied);
    let ready = authenticated_append_fixture(&first.runtime, payload, None);
    let record = first
        .runtime
        .rotate_for_authenticated_append(ready, payload, None)
        .unwrap();
    assert_eq!(format!("{record:?}"), "RotatedEncryptedWalAppend { .. }");
    assert_eq!(record.append().unwrap(), 2);
    assert_eq!(
        first.records(),
        [(1, vec![0xA5; 1024]), (2, payload.to_vec())]
    );
    assert_eq!(other.records(), [(1, vec![0xA5; 1024])]);
}

#[test]
fn current_append_capacity_queue_must_expire_before_first_record_write() {
    use cognivium_resource_governor::{IoClass, IoRequest, WorkloadId};
    use std::time::Duration;

    let mut f = AppendPreflightFixture::new(Hooks::default());
    let payload = b"original current record";
    let before = f.files();
    let governor = f.governor.clone();
    let slots = governor.snapshot().unwrap().max_inflight_operations;
    let mut permits = Vec::new();
    for _ in 0..slots {
        permits.push(
            governor
                .acquire(
                    IoRequest::metadata(IoClass::Maintenance, WorkloadId(1)),
                    Deadline::unbounded(),
                )
                .unwrap(),
        );
    }
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    let (queued, result) = std::thread::scope(|scope| {
        let runtime = &mut f.runtime;
        let writer = scope.spawn(move || {
            let deadline = Deadline::after(Duration::from_secs(1));
            send.send(deadline).unwrap();
            runtime.append_without_rotation_until(payload, deadline)
        });
        let deadline = receive.recv().unwrap();
        let queued = loop {
            if governor.snapshot().unwrap().classes[&IoClass::CommitRecovery].queued > 0 {
                break true;
            }
            if deadline.check().is_err() {
                break false;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        std::thread::sleep(deadline.remaining() + Duration::from_millis(10));
        drop(permits);
        (queued, writer.join().unwrap())
    });
    assert!(queued, "the actual record capacity check must have queued");
    assert_eq!(result.unwrap_err().code, "DEADLINE_EXCEEDED");
    assert!(!f.runtime.is_fenced());
    assert_eq!(f.runtime.head(), 0);
    assert_eq!(f.files(), before);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(f.runtime.append_without_rotation(payload).unwrap(), 1);
    assert_eq!(f.records(), [(1, payload.to_vec())]);
}
