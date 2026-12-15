use super::*;
use cognivium_replication_api::{
    ReplicaId, ReplicationAcknowledgement, ReplicationTermTransition, RetentionAdmission,
};

pub(super) fn acknowledgement(
    state: &ReplicationSourceState,
    replica: ReplicaId,
    installed_head: u64,
    last_package_digest: Digest,
    receiver_revision: u64,
) -> ReplicationAcknowledgement {
    ReplicationAcknowledgement {
        replica_id: replica,
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_digest: state.seed.canonical_digest(),
        installed_head,
        last_package_digest,
        receiver_revision,
    }
}

pub(super) fn setup_three_package_reclamation(
    root: &Path,
    provider: Arc<Provider>,
    memory: SharedMemoryBudget,
    hook: Digest,
    storage_config: EncryptedReplicationConfig,
) -> (
    EncryptedPackageStore,
    EncryptedSourceControl,
    Vec<ReplicationBatch>,
) {
    let store = open_store_with_config(root, provider, memory, storage_config);
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook,
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let mut batches = Vec::new();
    for (first, last) in [(11, 12), (13, 14), (15, 16)] {
        let state = control.state().unwrap();
        let (batch, publication, _) = export_package(&store, &state, first, last);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        batches.push(batch);
    }
    let replica = ReplicaId::parse("memory-reclamation-replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let source = control.state().unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &source,
                replica,
                batches[1].last_commit_seq,
                batches[1].package_digest.clone(),
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(source);
    (store, control, batches)
}

#[test]
fn retention_register_acknowledge_and_source_lag_reopen_are_authenticated() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = open_store(root.path(), provider.clone(), memory.clone());
    let hook = Digest::blake3(b"retention-hook");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(
        control.retention_state().unwrap_err().code,
        "REPLICATION_RETENTION_NOT_CONFIGURED"
    );

    let replica_a = ReplicaId::parse("replica-a").unwrap();
    let replica_b = ReplicaId::parse("replica-b").unwrap();
    assert_eq!(
        control
            .register_replica(replica_a.clone(), Deadline::after(Duration::from_secs(30)),)
            .unwrap(),
        RetentionAdmission::Installed
    );
    assert_eq!(
        control
            .register_replica(replica_a.clone(), Deadline::after(Duration::from_secs(30)),)
            .unwrap(),
        RetentionAdmission::AlreadyInstalled
    );
    control
        .register_replica(replica_b.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let initial = control.state().unwrap();
    let seed_digest = initial.seed.canonical_digest();
    control
        .acknowledge_replica(
            acknowledgement(
                &initial,
                replica_a.clone(),
                initial.seed.base_commit_seq,
                seed_digest.clone(),
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &initial,
                replica_b.clone(),
                initial.seed.base_commit_seq,
                seed_digest,
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    assert_eq!(
        control
            .retention_state()
            .unwrap()
            .reclamation_floor()
            .unwrap(),
        Some(initial.seed.base_commit_seq)
    );

    let (batch, publication, _) = export_package(&store, &initial, 11, 12);
    drop(initial);
    control
        .record_published(&publication, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let advanced = control.state().unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &advanced,
                replica_a,
                batch.last_commit_seq,
                batch.package_digest.clone(),
                2,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(advanced);
    drop(control);
    drop(store);

    let reopened_store = open_store(root.path(), provider, memory.clone());
    let reopened = EncryptedSourceControl::open(
        reopened_store.clone(),
        vec![KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let retained = reopened.retention_state().unwrap();
    assert_eq!(retained.replicas.len(), 2);
    assert_eq!(
        retained
            .replicas
            .get(&replica_b)
            .and_then(Option::as_ref)
            .map(|ack| ack.installed_head),
        Some(10)
    );
    assert_eq!(retained.reclamation_floor().unwrap(), Some(10));
    drop(retained);
    drop(reopened);
    drop(reopened_store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn acknowledgement_requires_registered_identity_and_retained_exact_head() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = open_store(root.path(), provider, memory);
    let control = EncryptedSourceControl::initialize(
        store,
        vec![KEY_ID.into()],
        Digest::blake3(b"retention-hook"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let replica = ReplicaId::parse("replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let state = control.state().unwrap();
    let unknown = acknowledgement(
        &state,
        ReplicaId::parse("unknown").unwrap(),
        state.seed.base_commit_seq,
        state.seed.canonical_digest(),
        1,
    );
    assert_eq!(
        control
            .acknowledge_replica(unknown, Deadline::after(Duration::from_secs(30)))
            .unwrap_err()
            .code,
        "REPLICATION_REPLICA_UNKNOWN"
    );
    let missing = acknowledgement(
        &state,
        replica,
        state.seed.base_commit_seq + 1,
        Digest::blake3(b"invented"),
        1,
    );
    assert_eq!(
        control
            .acknowledge_replica(missing, Deadline::after(Duration::from_secs(30)))
            .unwrap_err()
            .code,
        "REPLICATION_ACK_PROOF_MISSING"
    );
}

#[test]
fn term_transition_preserves_membership_and_durably_invalidates_old_acknowledgement() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = open_store(root.path(), provider.clone(), memory.clone());
    let hook = Digest::blake3(b"retention-term-hook");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let replica = ReplicaId::parse("replica-term").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let current = control.state().unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &current,
                replica.clone(),
                current.exported_head,
                current.last_package_digest.clone(),
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let transition = ReplicationTermTransition {
        lineage_id: current.seed.lineage_id.clone(),
        previous_source_id: current.source_id.clone(),
        next_source_id: SourceId::parse("promoted-source").unwrap(),
        previous_term: current.term,
        next_term: current.term + 1,
        installed_head: current.exported_head,
        last_package_digest: current.last_package_digest.clone(),
        seed_digest: current.seed.canonical_digest(),
    };
    drop(current);
    control
        .advance_term(&transition, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let retained = control.retention_state().unwrap();
    assert_eq!(retained.source_id, transition.next_source_id);
    assert_eq!(retained.term, transition.next_term);
    assert_eq!(retained.replicas.get(&replica), Some(&None));
    drop(retained);
    drop(control);
    drop(store);

    let reopened_store = open_store(root.path(), provider, memory.clone());
    let reopened = EncryptedSourceControl::open(
        reopened_store.clone(),
        vec![KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(
        reopened.retention_state().unwrap().replicas.get(&replica),
        Some(&None)
    );
    drop(reopened);
    drop(reopened_store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn one_byte_short_retention_transition_fails_before_kms_or_control_mutation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let root = crate::test_root::FailureRoot::new(root);
    let provider = Arc::new(Provider::default());
    let required = minimum_source_retention_control_memory_bytes(config()).unwrap();
    assert_eq!(
        required,
        resident_memory_bytes(config().max_control_bytes).unwrap() * 2
            + control_scratch_bytes(config().max_control_bytes).unwrap()
            + FRAMED_OBJECT_MEMORY_HARD_BYTES
            + crate::store::root_owner_memory_bytes()
    );
    let memory = SharedMemoryBudget::new(required - 1);
    let store = open_store(root.path(), provider.clone(), memory.clone());
    let control = EncryptedSourceControl::initialize(
        store,
        vec![KEY_ID.into()],
        Digest::blake3(b"retention-memory-hook"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let generates = provider.generates.load(Ordering::Relaxed);
    assert_eq!(
        control
            .register_replica(
                ReplicaId::parse("memory-boundary").unwrap(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    assert!(!root.path().join(RETENTION_FILE).exists());
    assert!(!root.path().join(RETENTION_INITIAL_FILE).exists());
}

#[test]
fn one_byte_short_reclamation_fails_before_kms_or_source_mutation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let preparation_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (preparation_store, preparation_control, _) = setup_three_package_reclamation(
        root.path(),
        Arc::new(Provider::default()),
        preparation_memory.clone(),
        Digest::blake3(b"reclamation-memory-hook"),
        config(),
    );
    drop(preparation_control);
    drop(preparation_store);
    assert_eq!(preparation_memory.usage().used, 0);

    let measurement_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let measurement_store = open_store(
        root.path(),
        Arc::new(Provider::default()),
        measurement_memory.clone(),
    );
    let measurement_control = EncryptedSourceControl::open(
        measurement_store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"reclamation-memory-hook"),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let (used, transition) = {
        let runtime = measurement_control.runtime.lock().unwrap();
        let mut records = Vec::new();
        let mut next = runtime.catalog.tail.as_deref();
        for _ in 0..runtime.catalog.entries {
            let record = next.unwrap();
            records.push(record);
            next = record.previous.as_deref();
        }
        records.reverse();
        let transition = super::super::reclamation::reclamation_record_slots_memory(records.len())
            .unwrap()
            .checked_add(
                super::super::reclamation::namespace_plan_memory_bytes(
                    records.len(),
                    config().max_orphan_entries,
                    config().max_path_bytes,
                )
                .unwrap(),
            )
            .and_then(|bytes| {
                bytes.checked_add(
                    super::super::reclamation::reclamation_candidate_memory(
                        2,
                        config().max_path_bytes,
                    )
                    .unwrap(),
                )
            })
            .and_then(|bytes| {
                bytes.checked_add(
                    super::super::reclamation::catalog_recovery_memory(&records[2..]).unwrap(),
                )
            })
            .and_then(|bytes| {
                bytes.checked_add(resident_memory_bytes(config().max_control_bytes).unwrap() * 2)
            })
            .and_then(|bytes| {
                bytes.checked_add(control_scratch_bytes(config().max_control_bytes).unwrap())
            })
            .and_then(|bytes| bytes.checked_add(FRAMED_OBJECT_MEMORY_HARD_BYTES))
            .unwrap();
        (measurement_memory.usage().used, transition)
    };
    let required = used.checked_add(transition).unwrap();
    assert!(
        measurement_memory.usage().peak < required - 1,
        "used={used} transition={transition} required={required} peak={}",
        measurement_memory.usage().peak
    );
    drop(measurement_control);
    drop(measurement_store);
    assert_eq!(measurement_memory.usage().used, 0);

    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(required - 1);
    let store = open_store(root.path(), provider.clone(), memory.clone());
    let control = EncryptedSourceControl::open(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"reclamation-memory-hook"),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(memory.usage().used, used);
    let generates = provider.generates.load(Ordering::Relaxed);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    let runtime = control.runtime.lock().unwrap();
    assert_eq!(runtime.state.0.head.retained_through(), 10);
    assert_eq!(runtime.catalog.entries, 3);
    assert!(!runtime.recovery_required);
    drop(runtime);
    assert!(!root.path().join(NEXT_FILE).exists());
    assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
    drop(control);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn reclamation_namespace_preflight_rejects_invalid_or_excess_debt_without_deletion() {
    #[derive(Clone, Copy, Debug)]
    enum Case {
        Unknown,
        CatalogDirectory,
        PackageFile,
        Symlink,
        DuplicateFinalAndGc,
        Overflow,
    }

    for case in [
        Case::Unknown,
        Case::CatalogDirectory,
        Case::PackageFile,
        Case::Symlink,
        Case::DuplicateFinalAndGc,
        Case::Overflow,
    ] {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let provider = Arc::new(Provider::default());
        let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
        let storage_config = EncryptedReplicationConfig {
            max_orphan_entries: if matches!(case, Case::Overflow) { 1 } else { 8 },
            ..config()
        };
        let (store, control, _) = setup_three_package_reclamation(
            root.path(),
            provider.clone(),
            memory.clone(),
            Digest::blake3(b"reclamation-namespace-hook"),
            storage_config,
        );
        let catalog_directory = root.path().join(CATALOG_DIRECTORY);
        let package_directory = root.path().join(crate::store::PACKAGES_DIRECTORY);
        let catalog_name = format!(
            "c-999-{}.enc",
            Digest::blake3(b"namespace-orphan-one").value
        );
        let second_catalog_name = format!(
            "c-1000-{}.enc",
            Digest::blake3(b"namespace-orphan-two").value
        );
        let package_name = format!(
            "p-{}-r-{}",
            Digest::blake3(b"namespace-package").value,
            Digest::blake3(b"namespace-reference").value
        );
        let selected_catalog = {
            let runtime = control.runtime.lock().unwrap();
            let record = runtime.catalog.tail.as_deref().unwrap();
            control
                .storage
                .catalog_path(
                    record.entry.source_state().revision,
                    record.entry.entry_digest(),
                )
                .unwrap()
        };
        match case {
            Case::Unknown => {
                let path = catalog_directory.join("unknown");
                fs::File::create(&path).unwrap();
                fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
            }
            Case::CatalogDirectory => {
                let path = catalog_directory.join(&catalog_name);
                fs::create_dir(&path).unwrap();
                fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
            }
            Case::PackageFile => {
                let path = package_directory.join(package_name);
                fs::File::create(&path).unwrap();
                fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
            }
            Case::Symlink => {
                std::os::unix::fs::symlink(
                    root.path().join(SOURCE_FILE),
                    catalog_directory.join(&catalog_name),
                )
                .unwrap();
            }
            Case::DuplicateFinalAndGc => {
                fs::copy(&selected_catalog, catalog_directory.join(&catalog_name)).unwrap();
                fs::copy(
                    &selected_catalog,
                    catalog_directory.join(format!(".gc-{catalog_name}")),
                )
                .unwrap();
            }
            Case::Overflow => {
                fs::copy(&selected_catalog, catalog_directory.join(&catalog_name)).unwrap();
                fs::copy(
                    &selected_catalog,
                    catalog_directory.join(&second_catalog_name),
                )
                .unwrap();
            }
        }
        let names = |directory: &Path| {
            let mut names = fs::read_dir(directory)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect::<Vec<_>>();
            names.sort_unstable();
            names
        };
        let catalog_before = names(&catalog_directory);
        let packages_before = names(&package_directory);
        let generates = provider.generates.load(Ordering::Relaxed);
        let error = control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap_err();
        assert_eq!(
            error.code,
            if matches!(case, Case::Overflow) {
                "REPLICATION_ENCRYPTED_LIMIT"
            } else {
                "REPLICATION_ENCRYPTED_CORRUPT"
            },
            "case={case:?}"
        );
        assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
        assert_eq!(names(&catalog_directory), catalog_before, "case={case:?}");
        assert_eq!(names(&package_directory), packages_before, "case={case:?}");
        let runtime = control.runtime.lock().unwrap();
        assert_eq!(runtime.state.0.head.retained_through(), 10);
        assert_eq!(runtime.catalog.entries, 3);
        assert!(!runtime.recovery_required);
        drop(runtime);
        assert!(!root.path().join(NEXT_FILE).exists());
        assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
        drop(control);
        drop(store);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn reclamation_capacity_rejection_precedes_kms_and_source_mutation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let preparation_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (preparation_store, preparation_control, _) = setup_three_package_reclamation(
        root.path(),
        Arc::new(Provider::default()),
        preparation_memory.clone(),
        Digest::blake3(b"reclamation-capacity-hook"),
        config(),
    );
    drop(preparation_control);
    drop(preparation_store);
    assert_eq!(preparation_memory.usage().used, 0);

    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let rejected = EncryptedReplicationConfig {
        capacity_emergency_reserve_bytes: u64::MAX,
        ..config()
    };
    let store = open_store_with_config(root.path(), provider.clone(), memory.clone(), rejected);
    let control = EncryptedSourceControl::open(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"reclamation-capacity-hook"),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let generates = provider.generates.load(Ordering::Relaxed);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap_err()
            .code,
        "DEVICE_CAPACITY"
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    let runtime = control.runtime.lock().unwrap();
    assert_eq!(runtime.state.0.head.retained_through(), 10);
    assert_eq!(runtime.catalog.entries, 3);
    assert!(!runtime.recovery_required);
    drop(runtime);
    assert!(!root.path().join(NEXT_FILE).exists());
    assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
    drop(control);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn reclamation_io_rejection_precedes_kms_and_source_mutation() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let preparation_memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (preparation_store, preparation_control, _) = setup_three_package_reclamation(
        root.path(),
        Arc::new(Provider::default()),
        preparation_memory.clone(),
        Digest::blake3(b"reclamation-io-hook"),
        config(),
    );
    drop(preparation_control);
    drop(preparation_store);
    assert_eq!(preparation_memory.usage().used, 0);

    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let (store, base) = open_store_with_base(root.path(), provider.clone(), memory.clone());
    let control = EncryptedSourceControl::open(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"reclamation-io-hook"),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let operation_memory = SharedMemoryBudget::new(1024 * 1024);
    let (operation_io, _) = base
        .observe_operation(
            &operation_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    let generates = provider.generates.load(Ordering::Relaxed);
    assert_eq!(
        control
            .reclaim_acknowledged_prefix_with_io(
                &operation_io,
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(provider.generates.load(Ordering::Relaxed), generates);
    let runtime = control.runtime.lock().unwrap();
    assert_eq!(runtime.state.0.head.retained_through(), 10);
    assert_eq!(runtime.catalog.entries, 3);
    assert!(!runtime.recovery_required);
    drop(runtime);
    assert!(!root.path().join(NEXT_FILE).exists());
    assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
    drop(operation_io);
    drop(control);
    drop(store);
    drop(base);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(operation_memory.usage().used, 0);
}

#[test]
fn acknowledged_prefix_reclaims_catalogs_and_packages_then_reopens_and_continues() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = open_store(root.path(), provider.clone(), memory.clone());
    let hook = Digest::blake3(b"retention-reclamation-hook");
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        hook.clone(),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let mut batches = Vec::new();
    let mut package_directories = Vec::new();
    for (first, last) in [(11, 12), (13, 14), (15, 16)] {
        let state = control.state().unwrap();
        let (batch, publication, _) = export_package(&store, &state, first, last);
        drop(state);
        package_directories.push(publication.reference().directory_name());
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        batches.push(batch);
    }
    let replica = ReplicaId::parse("reclamation-replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let source = control.state().unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &source,
                replica,
                batches[1].last_commit_seq,
                batches[1].package_digest.clone(),
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(source);
    let unrelated_orphan = root.path().join(CATALOG_DIRECTORY).join(format!(
        "c-999-{}.enc",
        Digest::blake3(b"unrelated-reclamation-orphan").value
    ));
    let copied_catalog = {
        let runtime = control.runtime.lock().unwrap();
        let oldest = runtime
            .catalog
            .tail
            .as_deref()
            .and_then(|record| record.previous.as_deref())
            .and_then(|record| record.previous.as_deref())
            .unwrap();
        control
            .storage
            .catalog_path(
                oldest.entry.source_state().revision,
                oldest.entry.entry_digest(),
            )
            .unwrap()
    };
    fs::copy(copied_catalog, &unrelated_orphan).unwrap();
    fs::set_permissions(&unrelated_orphan, fs::Permissions::from_mode(0o600)).unwrap();

    let receipt = control
        .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(
        (
            receipt.floor(),
            receipt.catalogs(),
            receipt.packages(),
            receipt.payload_bytes(),
            receipt.pending_gc(),
        ),
        (
            14,
            2,
            2,
            batches[0].payload_bytes + batches[1].payload_bytes,
            0,
        )
    );
    assert_eq!(
        control
            .runtime
            .lock()
            .unwrap()
            .state
            .0
            .head
            .retained_through(),
        14
    );
    assert_eq!(control.runtime.lock().unwrap().catalog.entries, 1);
    for directory in &package_directories[..2] {
        assert!(
            !root
                .path()
                .join(crate::store::PACKAGES_DIRECTORY)
                .join(directory)
                .exists()
        );
    }
    assert!(!unrelated_orphan.exists());
    drop(control);
    drop(store);
    assert_eq!(memory.usage().used, 0);

    let reopened_store = open_store(root.path(), provider, memory.clone());
    let reopened = EncryptedSourceControl::open(
        reopened_store.clone(),
        vec![KEY_ID.into()],
        hook,
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    assert_eq!(
        reopened
            .runtime
            .lock()
            .unwrap()
            .state
            .0
            .head
            .retained_through(),
        14
    );
    assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 1);
    assert!(!unrelated_orphan.exists());
    let package_source = reopened
        .package_source(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(
        package_source.next_batch(12).unwrap_err().code,
        "REPLICA_RESEED_REQUIRED"
    );
    assert_eq!(
        package_source.next_batch(14).unwrap(),
        Some(batches[2].clone())
    );
    drop(package_source);
    let source = reopened.state().unwrap();
    let (_, next, _) = export_package(&reopened_store, &source, 17, 18);
    drop(source);
    reopened
        .record_published(&next, Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(reopened.state().unwrap().exported_head, 18);
    assert_eq!(reopened.runtime.lock().unwrap().catalog.entries, 2);
    drop(reopened);
    drop(reopened_store);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn reclamation_is_bounded_and_advances_an_acknowledged_prefix_in_chunks() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let bounded = EncryptedReplicationConfig {
        max_orphan_entries: 1,
        ..config()
    };
    let store = open_store_with_config(root.path(), provider, memory.clone(), bounded);
    let control = EncryptedSourceControl::initialize(
        store.clone(),
        vec![KEY_ID.into()],
        Digest::blake3(b"bounded-reclamation-hook"),
        seed(),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let mut batches = Vec::new();
    for (first, last) in [(11, 12), (13, 14), (15, 16), (17, 18)] {
        let state = control.state().unwrap();
        let (batch, publication, _) = export_package(&store, &state, first, last);
        drop(state);
        control
            .record_published(&publication, Deadline::after(Duration::from_secs(30)))
            .unwrap();
        batches.push(batch);
    }
    let replica = ReplicaId::parse("bounded-reclamation-replica").unwrap();
    control
        .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
        .unwrap();
    let source = control.state().unwrap();
    control
        .acknowledge_replica(
            acknowledgement(
                &source,
                replica,
                batches[2].last_commit_seq,
                batches[2].package_digest.clone(),
                1,
            ),
            Deadline::after(Duration::from_secs(30)),
        )
        .unwrap();
    drop(source);

    for expected_floor in [12, 14, 16] {
        let receipt = control
            .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
            .unwrap();
        assert_eq!(
            (receipt.floor(), receipt.catalogs(), receipt.packages()),
            (expected_floor, 1, 1)
        );
    }
    let no_work = control
        .reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)))
        .unwrap();
    assert_eq!(
        (no_work.floor(), no_work.catalogs(), no_work.packages()),
        (16, 0, 0)
    );
    assert_eq!(control.runtime.lock().unwrap().catalog.entries, 1);
    drop(control);
    drop(store);
    assert_eq!(memory.usage().used, 0);
}

const RECLAMATION_PROCESS_CHILD_ROOT_ENV: &str =
    "COGNIVIUM_REPLICATION_ENCRYPTED_RECLAMATION_CHILD_ROOT";
const RECLAMATION_PROCESS_HOOK: &[u8] = b"retention-reclamation-process-hook";

#[test]
fn reclamation_process_fault_child() {
    let Some(root) = std::env::var_os(RECLAMATION_PROCESS_CHILD_ROOT_ENV) else {
        return;
    };
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
    let store = open_store(Path::new(&root), provider, memory);
    let control = EncryptedSourceControl::open(
        store,
        vec![KEY_ID.into()],
        Digest::blake3(RECLAMATION_PROCESS_HOOK),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let result = control.reclaim_acknowledged_prefix(Deadline::after(Duration::from_secs(30)));
    if std::env::var(crate::fault::process_fault_action_env()).as_deref() == Ok("error") {
        assert_eq!(result.unwrap_err().code, "REPLICATION_ENCRYPTED_INJECTED");
        std::process::exit(85);
    }
    panic!("reclamation fault did not interrupt the child process");
}

#[test]
fn real_process_reclamation_faults_reopen_old_or_complete_authenticated_gc() {
    const POINTS: &[(&str, bool)] = &[
        ("source_head_file_sync", false),
        ("source_head_replace", true),
        ("source_head_root_sync", true),
        ("retention_head_kms", true),
        ("retention_head_write", true),
        ("retention_head_file_sync", true),
        ("retention_head_replace", true),
        ("retention_head_root_sync", true),
        ("reclaim_package_rename", true),
        ("reclaim_package_directory_sync", true),
        ("reclaim_package_remove", true),
        ("reclaim_package_remove_directory_sync", true),
        ("reclaim_catalog_rename", true),
        ("reclaim_catalog_directory_sync", true),
        ("reclaim_catalog_remove", true),
        ("reclaim_catalog_remove_directory_sync", true),
    ];
    const ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
        ("error", Some(85), None),
        ("panic", Some(101), None),
        ("term", None, Some(15)),
        ("kill", None, Some(9)),
    ];

    for (point, expects_reclaimed) in POINTS {
        for (action, expected_code, expected_signal) in ACTIONS {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let provider = Arc::new(Provider::default());
            let memory = SharedMemoryBudget::new(256 * 1024 * 1024);
            let store = open_store(root.path(), provider, memory.clone());
            let control = EncryptedSourceControl::initialize(
                store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(RECLAMATION_PROCESS_HOOK),
                seed(),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap();
            let mut batches = Vec::new();
            let mut package_directories = Vec::new();
            for (first, last) in [(11, 12), (13, 14), (15, 16)] {
                let state = control.state().unwrap();
                let (batch, publication, _) = export_package(&store, &state, first, last);
                drop(state);
                package_directories.push(publication.reference().directory_name());
                control
                    .record_published(&publication, Deadline::after(Duration::from_secs(30)))
                    .unwrap();
                batches.push(batch);
            }
            let replica = ReplicaId::parse("reclamation-process-replica").unwrap();
            control
                .register_replica(replica.clone(), Deadline::after(Duration::from_secs(30)))
                .unwrap();
            let source = control.state().unwrap();
            control
                .acknowledge_replica(
                    acknowledgement(
                        &source,
                        replica,
                        batches[1].last_commit_seq,
                        batches[1].package_digest.clone(),
                        1,
                    ),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
            drop(source);
            drop(control);
            drop(store);
            assert_eq!(memory.usage().used, 0);

            let output = Command::new(std::env::current_exe().unwrap())
                .arg("--exact")
                .arg("control::tests::retention_tests::reclamation_process_fault_child")
                .arg("--nocapture")
                .arg("--test-threads=1")
                .env(RECLAMATION_PROCESS_CHILD_ROOT_ENV, root.path())
                .env(crate::fault::process_fault_env(), point)
                .env(crate::fault::process_fault_action_env(), action)
                .output()
                .unwrap();
            assert_eq!(
                output.status.code(),
                *expected_code,
                "point={point} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                output.status.signal(),
                *expected_signal,
                "point={point} action={action} stderr={}",
                String::from_utf8_lossy(&output.stderr)
            );

            let provider = Arc::new(Provider::default());
            let reopened_store = open_store(root.path(), provider, memory.clone());
            let reopened = EncryptedSourceControl::open(
                reopened_store.clone(),
                vec![KEY_ID.into()],
                Digest::blake3(RECLAMATION_PROCESS_HOOK),
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap_or_else(|error| panic!("point={point} action={action} reopen failed: {error}"));
            assert_eq!(reopened.state().unwrap().exported_head, 16);
            let runtime = reopened.runtime.lock().unwrap();
            assert_eq!(
                runtime.state.0.head.retained_through(),
                if *expects_reclaimed { 14 } else { 10 },
                "point={point} action={action}"
            );
            assert_eq!(
                runtime.catalog.entries,
                if *expects_reclaimed { 1 } else { 3 },
                "point={point} action={action}"
            );
            assert_eq!(
                runtime
                    .retention
                    .as_ref()
                    .unwrap()
                    .head()
                    .retained_through(),
                runtime.state.0.head.retained_through(),
                "point={point} action={action}"
            );
            drop(runtime);
            for (index, directory) in package_directories.iter().enumerate() {
                assert_eq!(
                    root.path()
                        .join(crate::store::PACKAGES_DIRECTORY)
                        .join(directory)
                        .exists(),
                    !*expects_reclaimed || index == 2,
                    "point={point} action={action} package={index}"
                );
            }
            for directory in [
                root.path().join(crate::store::PACKAGES_DIRECTORY),
                root.path().join(CATALOG_DIRECTORY),
            ] {
                assert!(
                    fs::read_dir(directory).unwrap().all(|entry| {
                        !entry
                            .unwrap()
                            .file_name()
                            .to_string_lossy()
                            .starts_with(".gc-")
                    }),
                    "point={point} action={action}"
                );
            }
            assert!(!root.path().join(NEXT_FILE).exists());
            assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
            drop(reopened);
            drop(reopened_store);
            assert_eq!(memory.usage().used, 0);
        }
    }
}

const RETENTION_PROCESS_CHILD_ROOT_ENV: &str =
    "COGNIVIUM_REPLICATION_ENCRYPTED_RETENTION_CHILD_ROOT";

#[test]
fn retention_process_fault_child() {
    let Some(root) = std::env::var_os(RETENTION_PROCESS_CHILD_ROOT_ENV) else {
        return;
    };
    let provider = Arc::new(Provider::default());
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let store = open_store(Path::new(&root), provider, memory);
    let control = EncryptedSourceControl::open(
        store,
        vec![KEY_ID.into()],
        Digest::blake3(b"retention-process-hook"),
        Deadline::after(Duration::from_secs(30)),
    )
    .unwrap();
    let result = control.register_replica(
        ReplicaId::parse("fault-target").unwrap(),
        Deadline::after(Duration::from_secs(30)),
    );
    if std::env::var(crate::fault::process_fault_action_env()).as_deref() == Ok("error") {
        assert_eq!(result.unwrap_err().code, "REPLICATION_ENCRYPTED_INJECTED");
        std::process::exit(85);
    }
    panic!("retention publication fault did not interrupt the child process");
}

#[test]
fn real_process_retention_faults_reopen_only_old_or_new_authority() {
    const INITIAL_POINTS: &[(&str, bool)] = &[
        ("retention_head_kms", false),
        ("retention_head_write", false),
        ("retention_head_file_sync", false),
        ("retention_head_initial_replace", true),
        ("retention_head_initial_root_sync", true),
    ];
    const REPLACE_POINTS: &[(&str, bool)] = &[
        ("retention_head_kms", false),
        ("retention_head_write", false),
        ("retention_head_file_sync", false),
        ("retention_head_replace", true),
        ("retention_head_root_sync", true),
    ];
    const ACTIONS: &[(&str, Option<i32>, Option<i32>)] = &[
        ("error", Some(85), None),
        ("panic", Some(101), None),
        ("term", None, Some(15)),
        ("kill", None, Some(9)),
    ];

    for (replace, points) in [(false, INITIAL_POINTS), (true, REPLACE_POINTS)] {
        for (point, expects_new) in points {
            for (action, expected_code, expected_signal) in ACTIONS {
                let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
                let provider = Arc::new(Provider::default());
                let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
                let store = open_store(root.path(), provider, memory.clone());
                let control = EncryptedSourceControl::initialize(
                    store.clone(),
                    vec![KEY_ID.into()],
                    Digest::blake3(b"retention-process-hook"),
                    seed(),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap();
                if replace {
                    control
                        .register_replica(
                            ReplicaId::parse("existing").unwrap(),
                            Deadline::after(Duration::from_secs(30)),
                        )
                        .unwrap();
                }
                drop(control);
                drop(store);
                assert_eq!(memory.usage().used, 0);

                let output = Command::new(std::env::current_exe().unwrap())
                    .arg("--exact")
                    .arg("control::tests::retention_tests::retention_process_fault_child")
                    .arg("--nocapture")
                    .arg("--test-threads=1")
                    .env(RETENTION_PROCESS_CHILD_ROOT_ENV, root.path())
                    .env(crate::fault::process_fault_env(), point)
                    .env(crate::fault::process_fault_action_env(), action)
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    *expected_code,
                    "replace={replace} point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );
                assert_eq!(
                    output.status.signal(),
                    *expected_signal,
                    "replace={replace} point={point} action={action} stderr={}",
                    String::from_utf8_lossy(&output.stderr)
                );

                let provider = Arc::new(Provider::default());
                let reopened_store = open_store(root.path(), provider, memory.clone());
                let reopened = EncryptedSourceControl::open(
                    reopened_store.clone(),
                    vec![KEY_ID.into()],
                    Digest::blake3(b"retention-process-hook"),
                    Deadline::after(Duration::from_secs(30)),
                )
                .unwrap_or_else(|error| {
                    panic!("replace={replace} point={point} action={action} reopen failed: {error}")
                });
                let observed = reopened.retention_state();
                if replace || *expects_new {
                    let retained = observed.unwrap();
                    assert_eq!(
                        retained
                            .replicas
                            .contains_key(&ReplicaId::parse("fault-target").unwrap()),
                        *expects_new,
                        "replace={replace} point={point} action={action}"
                    );
                    assert_eq!(
                        retained.replicas.len(),
                        usize::from(replace) + usize::from(*expects_new),
                        "replace={replace} point={point} action={action}"
                    );
                } else {
                    assert_eq!(
                        observed.unwrap_err().code,
                        "REPLICATION_RETENTION_NOT_CONFIGURED",
                        "point={point} action={action}"
                    );
                }
                assert!(!root.path().join(RETENTION_INITIAL_FILE).exists());
                assert!(!root.path().join(RETENTION_NEXT_FILE).exists());
                drop(reopened);
                drop(reopened_store);
                assert_eq!(memory.usage().used, 0);
            }
        }
    }
}
