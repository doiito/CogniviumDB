// Real original-inode descriptor ownership, without reopening the publication.
struct RetainedControlRoot(Option<tempfile::TempDir>);
impl Drop for RetainedControlRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_control_version_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn resident_control_receipt_retains_both_original_readable_publication_descriptors() {
    use std::os::unix::fs::MetadataExt;
    let (root, config, governor, memory, provider) = setup();
    let retained = RetainedControlRoot(Some(root));
    let root = retained.0.as_ref().unwrap();
    let mut owner = initialize(root, &config, &governor, &memory, &provider);
    let receipt = owner.publish(&manifest(1), &Hooks::default()).unwrap();
    let expected: Vec<_> = ["MANIFEST.head", "MANIFEST-0.enc"]
        .into_iter()
        .map(|name| {
            let s = std::fs::metadata(root.path().join("wal").join(name)).unwrap();
            (s.dev(), s.ino())
        })
        .collect();
    let mut descriptors = 0;
    for entry in std::fs::read_dir("/proc/self/fd").unwrap() {
        let entry = entry.unwrap();
        let Ok(s) = std::fs::metadata(entry.path()) else {
            continue;
        };
        if expected.contains(&(s.dev(), s.ino())) {
            let info =
                std::fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name()))
                    .unwrap();
            let flags = info
                .lines()
                .find_map(|line| line.strip_prefix("flags:\t"))
                .unwrap();
            assert_ne!(
                u32::from_str_radix(flags, 8).unwrap() & 3,
                1,
                "resident source must be readable"
            );
            descriptors += 1;
        }
    }
    assert_eq!(
        descriptors, 2,
        "durable receipt must retain the two original Control inodes"
    );
    std::hint::black_box(&receipt);
}

#[test]
fn resident_control_reused_slots_retain_original_inputs_and_refund_last_owner() {
    use cognivium_common::positioned_io::read_exact_at;
    let (root, config, governor, memory, provider) = setup();
    let retained = RetainedControlRoot(Some(root));
    let root = retained.0.as_ref().unwrap();
    let mut owner = initialize(root, &config, &governor, &memory, &provider);
    let model = manifest(1);
    let receipt = owner.publish(&model, &Hooks::default()).unwrap();
    let pinned = receipt
        .control_version(DATABASE, DOMAIN, &model.current)
        .unwrap();
    let head = std::fs::read(root.path().join("wal/MANIFEST.head")).unwrap();
    let slot = std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap();
    drop(receipt);
    for generation in 2..=4 {
        drop(
            owner
                .publish(&manifest(generation), &Hooks::default())
                .unwrap(),
        );
    }
    assert_ne!(
        std::fs::read(root.path().join("wal/MANIFEST-0.enc")).unwrap(),
        slot
    );
    for (source, expected) in [(pinned.head(), &head), (pinned.manifest(), &slot)] {
        let mut bytes = vec![0_u8; expected.len()];
        read_exact_at(source, 0, &mut bytes).unwrap();
        assert_eq!(&bytes, expected);
        assert_eq!(*blake3::hash(&bytes).as_bytes(), source.digest);
    }
    assert_eq!(
        memory.snapshot().memory.used,
        super::resident_control::resident_control_charge_bytes()
    );
    drop(pinned);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn resident_control_original_parent_exact_one_short_refuses_before_namespace_and_provider() {
    let (root, config, governor, memory, provider) = setup();
    let retained = RetainedControlRoot(Some(root));
    let root = retained.0.as_ref().unwrap();
    let owner = initialize(root, &config, &governor, &memory, &provider);
    let model = manifest(1);
    let charge = super::resident_control::resident_control_charge_bytes();
    let pressure = memory
        .reserve_adapter_decode(config.recovery_memory_hard_bytes - charge)
        .unwrap();
    let pending = super::resident_control::PendingControlVersion::new(&memory).unwrap();
    assert_eq!(
        memory.snapshot().memory.used,
        config.recovery_memory_hard_bytes
    );
    drop(pending);
    drop(pressure);
    let pressure = memory
        .reserve_adapter_decode(config.recovery_memory_hard_bytes - charge + 1)
        .unwrap();
    let before = format!("{:?}", owner.namespace.snapshot());
    let calls = provider.generates.load(Ordering::SeqCst);
    assert_eq!(
        owner.prepare_publication(&model).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(provider.generates.load(Ordering::SeqCst), calls);
    assert_eq!(format!("{:?}", owner.namespace.snapshot()), before);
    drop(pressure);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn resident_control_foreign_prepared_account_refuses_without_namespace_or_owner_leak() {
    let (root, config, governor, memory, provider) = setup();
    let retained = RetainedControlRoot(Some(root));
    let root = retained.0.as_ref().unwrap();
    let owner = initialize(root, &config, &governor, &memory, &provider);
    let model = manifest(1);
    let prepared = owner.prepare_publication(&model).unwrap();
    let foreign_memory = WalRecoveryMemory::standalone(config.recovery_memory_hard_bytes);
    let mut foreign = initialize(root, &config, &governor, &foreign_memory, &provider);
    let before = format!("{:?}", foreign.namespace.snapshot());
    let calls = provider.generates.load(Ordering::SeqCst);
    assert_eq!(
        foreign
            .publish_with_prepared(&model, prepared, &Hooks::default())
            .unwrap_err()
            .code,
        "WAL_CORRUPT"
    );
    assert_eq!(format!("{:?}", foreign.namespace.snapshot()), before);
    assert_eq!(provider.generates.load(Ordering::SeqCst), calls);
    assert_eq!(memory.snapshot().memory.used, 0);
    assert_eq!(foreign_memory.snapshot().memory.used, 0);
}

#[test]
fn resident_control_each_publication_error_and_unwind_refunds_only_the_pending_version() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for point in [
        FaultPoint::V4SlotFileSynced,
        FaultPoint::V4SlotReplaced,
        FaultPoint::V4SlotDirectorySynced,
        FaultPoint::V4HeadFileSynced,
        FaultPoint::V4HeadReplaced,
        FaultPoint::V4HeadDirectorySynced,
        FaultPoint::V4BeforeMemoryInstall,
    ] {
        for unwind in [false, true] {
            let (root, config, governor, memory, provider) = setup();
            let retained = RetainedControlRoot(Some(root));
            let root = retained.0.as_ref().unwrap();
            let mut owner = initialize(root, &config, &governor, &memory, &provider);
            let old = owner.publish(&manifest(1), &Hooks::default()).unwrap();
            let baseline = memory.snapshot().memory.used;
            let hooks = Hooks::default();
            hooks
                .controller
                .arm(
                    point,
                    1,
                    if unwind {
                        FaultAction::Panic
                    } else {
                        FaultAction::Error
                    },
                )
                .unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| owner.publish(&manifest(2), &hooks)));
            if unwind {
                assert!(result.is_err(), "{point:?}");
            } else {
                assert_eq!(
                    result.unwrap().unwrap_err().code,
                    "INJECTED_IO_ERROR",
                    "{point:?}"
                );
            }
            assert!(owner.recovery_status().recovery_required);
            assert_eq!(
                memory.snapshot().memory.used,
                baseline,
                "{point:?}/{unwind}"
            );
            drop(old);
            assert_eq!(memory.snapshot().memory.used, 0);
        }
    }
}
