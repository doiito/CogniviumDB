use super::*;
use std::os::unix::fs::symlink;
#[test]
fn a_cold_read_only_refresh_cannot_claim_durable_confirmation_of_an_unobserved_head() {
    let (root, source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let (view, _observer) = source
        .governor
        .observe_read_operation(
            &memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 256,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let cold =
        DirectorySecurityAnchors::open(config(root.path()), memory, view, &mut work()).unwrap();
    assert!(
        cold.refresh_tenant("tenant-a", &mut work()).is_err(),
        "cold refresh must confirm file/directory durability before publishing its first receipt"
    );
}
#[test]
fn original_read_observer_deadline_cannot_be_renewed_by_a_later_host_budget() {
    let (_root, mut source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let (view, observer) = source
        .governor
        .observe_read_operation(
            &memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 256,
            },
            Deadline::after(Duration::from_millis(10)),
        )
        .unwrap();
    source.governor = view;
    std::thread::sleep(Duration::from_millis(30));
    let mut later = work();
    assert_eq!(
        source.refresh_tenant("tenant-a", &mut later).unwrap_err(),
        AnchorError::DeadlineExceeded
    );
    assert_eq!(observer.receipt().unwrap().metadata_operations, 0);
}
#[test]
fn read_only_original_device_scope_rejects_publication_before_any_namespace_mutation() {
    let (_root, mut source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let (view, observer) = source
        .governor
        .observe_read_operation(
            &memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 4096,
                maximum_metadata_operations: 256,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    source.governor = view;
    let (next, p) = proof(&memory, state(), 4);
    assert!(
        source
            .compare_and_publish("tenant-a", next, &p, &mut work())
            .is_err()
    );
    assert!(
        !tenant_path(&source).join("HEAD.tmp").exists(),
        "read-only scope created a temporary file before refusing the data write"
    );
    let receipt = observer.receipt().unwrap();
    assert_eq!(receipt.completed_write_bytes, 0);
    assert_eq!(receipt.metadata_operations, 0);
}
#[test]
fn symlink_hardlink_mode_and_stable_lock_replacement_fail_closed() {
    for mode in 0..5 {
        let (root, source, _) = setup();
        source
            .bootstrap_tenant("tenant-a", state(), &mut work())
            .unwrap();
        let old = floor(&source);
        let d = tenant_path(&source);
        match mode {
            0 => {
                fs::rename(d.join("HEAD"), root.path().join("outside")).unwrap();
                symlink(root.path().join("outside"), d.join("HEAD")).unwrap();
            }
            1 => {
                fs::hard_link(d.join("HEAD"), root.path().join("outside")).unwrap();
            }
            2 => {
                fs::set_permissions(&d, fs::Permissions::from_mode(0o750)).unwrap();
            }
            3 => {
                fs::rename(d.join("LOCK"), root.path().join("old-lock")).unwrap();
                File::create(d.join("LOCK")).unwrap();
                fs::set_permissions(d.join("LOCK"), fs::Permissions::from_mode(0o600)).unwrap();
            }
            _ => {
                fs::write(d.join("unknown"), b"preserve").unwrap();
            }
        }
        assert!(
            source.refresh_tenant("tenant-a", &mut work()).is_err(),
            "mode{mode}"
        );
        assert!(
            source
                .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
                .is_err()
        );
        if mode == 4 {
            assert_eq!(fs::read(d.join("unknown")).unwrap(), b"preserve");
        }
    }
}
#[test]
fn explicit_partial_bootstrap_resumes_same_seed_but_cannot_choose_another_history() {
    let (_root, source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let d = tenant_path(&source);
    // Model a crash after durable SEED/initial HEAD and before READY. A fresh
    // reader refuses it until an explicit matching bootstrap completes.
    fs::remove_file(d.join("READY")).unwrap();
    fs::remove_file(d.join("HEAD")).unwrap();
    assert!(source.refresh_tenant("tenant-a", &mut work()).is_err());
    let config = source.config.clone();
    let governor = source.governor.clone();
    drop(source);
    let source =
        DirectorySecurityAnchors::open(config, memory.clone(), governor, &mut work()).unwrap();
    let (fork, _) = proof(&memory, state(), 7);
    assert!(
        source
            .bootstrap_tenant("tenant-a", fork, &mut work())
            .is_err()
    );
    assert!(!d.join("HEAD").exists());
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    assert_eq!(
        floor(&source).security.unwrap().digest,
        state().security.digest
    );
}
#[test]
fn memory_and_capacity_refusal_precede_source_mutation_and_deadline_is_not_renewed() {
    let (root, source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let head = fs::read(tenant_path(&source).join("HEAD")).unwrap();
    let (next, p) = proof(&memory, state(), 4);
    let pressure = memory
        .reserve(memory.usage().limit - memory.usage().used)
        .unwrap();
    assert_eq!(
        source
            .compare_and_publish("tenant-a", next, &p, &mut work())
            .unwrap_err(),
        AnchorError::MemoryBudgetExceeded
    );
    drop(pressure);
    let mut config = config(root.path());
    config.emergency_reserve_bytes = u64::MAX;
    let limited = DirectorySecurityAnchors::open(
        config,
        memory.clone(),
        source.governor.clone(),
        &mut work(),
    )
    .unwrap();
    assert!(
        limited
            .compare_and_publish("tenant-a", next, &p, &mut work())
            .is_err()
    );
    assert_eq!(fs::read(tenant_path(&source).join("HEAD")).unwrap(), head);
    assert!(!tenant_path(&source).join("HEAD.tmp").exists());
    let old = floor(&source);
    let slot = source.slot("tenant-a").unwrap();
    let current = slot.snapshot.load_full().unwrap();
    slot.snapshot.store(Some(Arc::new(Snapshot {
        head: current.head,
        expires: Instant::now(),
        _owner: source.memory.reserve(SLOT_BYTES).unwrap(),
    })));
    assert!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    assert!(
        source
            .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
            .is_err()
    );
}
#[test]
fn root_outside_database_normalized_private_identity_and_4096_registration_limit_are_enforced() {
    let (root, source, memory) = setup();
    let mut inside = config(root.path());
    inside.source = root.path().join("db");
    fs::set_permissions(&inside.source, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        DirectorySecurityAnchors::initialize(
            inside,
            memory.clone(),
            source.governor.clone(),
            &mut work()
        )
        .is_err()
    );
    assert!(!root.path().join("db/LOCK").exists());
    let mut alias = config(root.path());
    let path = root.path().join("alias");
    symlink(&alias.source, &path).unwrap();
    alias.source = path;
    assert!(
        DirectorySecurityAnchors::open(alias, memory.clone(), source.governor.clone(), &mut work())
            .is_err()
    );
    // Partial directories consume slots too. Do not generate 4096 policies or
    // change a product bound to test the fixed namespace limit.
    for index in 0..MAXIMUM_TENANTS {
        let path = source.config.source.join(format!("{index:064x}"));
        fs::create_dir(&path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert_eq!(
        source
            .bootstrap_tenant("tenant-a", state(), &mut work())
            .unwrap_err(),
        AnchorError::CapacityExceeded
    );
    assert!(!tenant_path(&source).exists());
}
