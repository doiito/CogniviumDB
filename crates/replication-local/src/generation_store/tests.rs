use std::{
    collections::BTreeMap,
    fs,
    io::Cursor,
    path::Path,
    sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use cognivium_common::{
    Deadline, Digest, SharedMemoryBudget, StableError, stream_io::FileIntegrity,
};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{
    DeviceIoGovernor, DeviceIoOperationLimits, IoClass, IoContext, IoGovernorConfig,
};

use crate::{
    FaultAction, FaultController, FaultPoint, GenerationFile, GenerationReclamationFaultController,
    GenerationReclamationFaultPoint, GenerationRepairExecutionLimits, GenerationRepairPlanLimits,
    LocalReceiverControl, RECEIVER_CONTROL_PATH, RepairWorkspaceFaultController,
    RepairWorkspaceFaultPoint, ReplicaGenerationManifest, plan_generation_repair,
};

use super::*;

mod repair_local_source_tests;

#[test]
fn generation_inventory_admits_each_metadata_step_and_fails_before_limit() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let staging = staged_generation(&store, &governor, config, &state, b"format");
    fs::create_dir(staging.database_path().join("nested")).unwrap();
    fs::write(staging.database_path().join("nested/PAYLOAD"), b"payload").unwrap();
    let manifest = manifest_for_members(
        &staging,
        None,
        state,
        &[
            RECEIVER_CONTROL_PATH,
            "database/FORMAT",
            "database/nested/PAYLOAD",
        ],
    );
    let before = [
        fs::read(staging.path().join(RECEIVER_CONTROL_PATH)).unwrap(),
        fs::read(staging.database_path().join("FORMAT")).unwrap(),
        fs::read(staging.database_path().join("nested/PAYLOAD")).unwrap(),
    ];
    let parent = SharedMemoryBudget::new(1024 * 1024);
    let deadline = Deadline::after(std::time::Duration::from_secs(30));
    let limits = |maximum_metadata_operations| DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1024 * 1024,
        maximum_metadata_operations,
    };

    let (observed, observer) = governor
        .observe_read_operation(&parent, limits(100), deadline)
        .unwrap();
    inventory::verify_repair_candidate_namespace(
        staging.path(),
        &manifest,
        &observed,
        IoContext::maintenance(),
        config,
    )
    .unwrap();
    drop(observed);
    let needed = observer.seal().unwrap().metadata_operations;
    assert!(
        needed > 10,
        "directory iteration must not count as one operation"
    );

    let (observed, observer) = governor
        .observe_read_operation(&parent, limits(100), deadline)
        .unwrap();
    inventory::verify_namespace(
        staging.path(),
        &manifest,
        &observed,
        IoContext::maintenance(),
        config,
    )
    .unwrap();
    drop(observed);
    assert!(observer.seal().unwrap().metadata_operations >= needed);

    for maximum in [1, needed - 1] {
        let (observed, observer) = governor
            .observe_read_operation(&parent, limits(maximum), deadline)
            .unwrap();
        let failure = inventory::verify_repair_candidate_namespace(
            staging.path(),
            &manifest,
            &observed,
            IoContext::maintenance(),
            config,
        )
        .unwrap_err();
        assert_eq!(failure.code, "IO_OPERATION_LIMIT");
        drop(observed);
        let receipt = observer.seal().unwrap();
        assert_eq!(receipt.metadata_operations, maximum);
        assert_eq!(receipt.completed_write_bytes, 0);
    }
    assert_eq!(
        fs::read(staging.path().join(RECEIVER_CONTROL_PATH)).unwrap(),
        before[0]
    );
    assert_eq!(
        fs::read(staging.database_path().join("FORMAT")).unwrap(),
        before[1]
    );
    assert_eq!(
        fs::read(staging.database_path().join("nested/PAYLOAD")).unwrap(),
        before[2]
    );

    let unknown = staging.database_path().join("nested/UNKNOWN");
    fs::write(&unknown, b"extra").unwrap();
    assert!(
        inventory::verify_repair_candidate_namespace(
            staging.path(),
            &manifest,
            &governor,
            IoContext::maintenance(),
            config,
        )
        .is_err()
    );
    fs::remove_file(unknown).unwrap();
    fs::create_dir(staging.path().join("integrity")).unwrap();
    fs::write(staging.path().join("integrity/UNKNOWN"), b"extra").unwrap();
    assert!(
        inventory::verify_repair_candidate_namespace(
            staging.path(),
            &manifest,
            &governor,
            IoContext::maintenance(),
            config,
        )
        .is_err()
    );
}

#[test]
fn generation_parent_allows_upgrade_and_rejects_downgrade() {
    let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let files = vec![
        GenerationFile::new(
            RECEIVER_CONTROL_PATH,
            FileIntegrity {
                bytes: 8,
                digest: Digest::blake3(b"receiver"),
            },
        )
        .unwrap(),
        GenerationFile::new(
            "database/FORMAT",
            FileIntegrity {
                bytes: 6,
                digest: Digest::blake3(b"format"),
            },
        )
        .unwrap(),
    ];
    let v1 = ReplicaGenerationManifest::new(None, first_state.clone(), files.clone()).unwrap();
    let second_state = next_state(&first_state, b"second");
    let v2 = ReplicaGenerationManifest::new_v2(
        Some(v1.generation_digest.clone()),
        second_state.clone(),
        files.clone(),
    )
    .unwrap();
    let current_v1 = InstalledGeneration {
        path: Path::new("generation-v1").to_path_buf(),
        manifest: v1,
    };
    validate_parent(Some(&current_v1), &v2).unwrap();

    let third_state = next_state(&second_state, b"third");
    let downgraded = ReplicaGenerationManifest::new(
        Some(v2.generation_digest.clone()),
        third_state.clone(),
        files.clone(),
    )
    .unwrap();
    let current_v2 = InstalledGeneration {
        path: Path::new("generation-v2").to_path_buf(),
        manifest: v2.clone(),
    };
    assert_eq!(
        validate_parent(Some(&current_v2), &downgraded)
            .unwrap_err()
            .code,
        "REPLICA_GENERATION_CONFLICT"
    );

    let context = Digest::blake3(b"generation-validation-context");
    let v4 = ReplicaGenerationManifest::new_v4(
        Some(v2.generation_digest.clone()),
        third_state.clone(),
        files.clone(),
        context.clone(),
    )
    .unwrap();
    validate_parent(Some(&current_v2), &v4).unwrap();
    let current_v4 = InstalledGeneration {
        path: Path::new("generation-v4").to_path_buf(),
        manifest: v4.clone(),
    };
    let fourth_state = next_state(&third_state, b"fourth");
    let context_downgrade = ReplicaGenerationManifest::new_v2(
        Some(v4.generation_digest.clone()),
        fourth_state.clone(),
        files.clone(),
    )
    .unwrap();
    assert_eq!(
        validate_parent(Some(&current_v4), &context_downgrade)
            .unwrap_err()
            .code,
        "REPLICA_GENERATION_CONFLICT"
    );
    let integrity_downgrade = ReplicaGenerationManifest::new_v3(
        Some(v4.generation_digest.clone()),
        fourth_state,
        files,
        context,
    )
    .unwrap();
    assert_eq!(
        validate_parent(Some(&current_v4), &integrity_downgrade)
            .unwrap_err()
            .code,
        "REPLICA_GENERATION_CONFLICT"
    );
}

#[test]
fn generation_store_publishes_reopens_and_advances_immutable_current() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    assert!(store.current().unwrap().is_none());

    let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first_staging = staged_generation(&store, &governor, config, &first_state, b"first");
    let first_manifest = manifest_for(&first_staging, None, first_state);
    let first = store.publish(first_staging, &first_manifest).unwrap();
    assert_eq!(store.current().unwrap().unwrap(), first);

    let duplicate = staged_generation(
        &store,
        &governor,
        config,
        &first.manifest.receiver,
        b"first",
    );
    assert_eq!(store.publish(duplicate, &first.manifest).unwrap(), first);
    assert_eq!(fs::read_dir(&store.staging).unwrap().count(), 0);

    let mut second_state = first.manifest.receiver.clone();
    second_state.installed_head += 1;
    second_state.last_package_digest = Digest::blake3(b"package-11");
    second_state.revision += 1;
    second_state.validate().unwrap();
    let second_staging = staged_generation(&store, &governor, config, &second_state, b"second");
    let second_manifest = manifest_for(
        &second_staging,
        Some(first.manifest.generation_digest.clone()),
        second_state,
    );
    let second = store.publish(second_staging, &second_manifest).unwrap();
    assert_eq!(store.current().unwrap().unwrap(), second);
    assert!(first.path.is_dir(), "old generation must remain immutable");
    drop(store);

    let reopened = LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
    assert_eq!(reopened.current().unwrap().unwrap(), second);
}

#[test]
fn generation_store_excludes_concurrent_owner_and_discards_stale_private_state() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    assert_eq!(
        LocalGenerationStore::open(temporary.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_ALREADY_OPEN"
    );
    drop(store);

    fs::write(
        temporary.path().join(CURRENT_NEXT_FILE),
        b"format-version=1\ngeneration=g-00000000000000000010-0000000000000000\n",
    )
    .unwrap();
    let stale = temporary
        .path()
        .join(STAGING_DIRECTORY)
        .join("install-stale");
    fs::create_dir(&stale).unwrap();
    fs::write(stale.join("partial"), b"not durable").unwrap();
    let reopened = LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
    assert!(!temporary.path().join(CURRENT_NEXT_FILE).exists());
    assert_eq!(fs::read_dir(&reopened.staging).unwrap().count(), 0);
}

#[test]
fn generation_recovery_proves_all_private_entries_before_deleting_any() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    drop(store);
    let recognized = temporary
        .path()
        .join(STAGING_DIRECTORY)
        .join("install-recognized");
    let unknown = temporary.path().join(STAGING_DIRECTORY).join("unknown");
    fs::create_dir(&recognized).unwrap();
    fs::write(recognized.join("partial"), b"evidence").unwrap();
    fs::create_dir(&unknown).unwrap();

    assert_eq!(
        LocalGenerationStore::open(temporary.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
    assert!(
        recognized.is_dir(),
        "an unknown entry must prevent every private deletion"
    );
    fs::remove_dir(&unknown).unwrap();
    LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
    assert!(!recognized.exists());
}

#[test]
fn generation_reader_coexists_with_publisher_tracks_current_and_excludes_second_service() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let reader = LocalGenerationReader::open(temporary.path(), governor.clone(), config).unwrap();
    assert!(reader.current().unwrap().is_none());
    assert_eq!(
        LocalGenerationReader::open(temporary.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_SERVICE_ALREADY_OPEN"
    );
    assert_eq!(
        LocalGenerationStore::open(temporary.path(), governor.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_ALREADY_OPEN"
    );

    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let staging = staged_generation(&store, &governor, config, &state, b"online");
    let manifest = manifest_for(&staging, None, state);
    let installed = store.publish(staging, &manifest).unwrap();
    let before_pointer = governor.snapshot().unwrap().classes
        [&cognivium_resource_governor::IoClass::Maintenance]
        .completed_bytes_total;
    assert_eq!(
        reader.current_name().unwrap().unwrap(),
        installed.manifest.generation_name().unwrap()
    );
    let after_pointer = governor.snapshot().unwrap().classes
        [&cognivium_resource_governor::IoClass::Maintenance]
        .completed_bytes_total;
    assert_eq!(reader.current().unwrap().unwrap(), installed);
    let after_full = governor.snapshot().unwrap().classes
        [&cognivium_resource_governor::IoClass::Maintenance]
        .completed_bytes_total;
    let pointer_bytes = after_pointer - before_pointer;
    let full_bytes = after_full - after_pointer;
    assert!(pointer_bytes > 0 && pointer_bytes <= config.max_control_bytes);
    assert!(
        full_bytes > pointer_bytes,
        "steady CURRENT observation must stay cheaper than full generation verification"
    );

    drop(reader);
    LocalGenerationReader::open(temporary.path(), governor, config).unwrap();
}

#[test]
fn verification_reader_uses_existing_shared_root_lock_without_service_file() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let device_io = governor();
    let store =
        LocalGenerationStore::initialize(temporary.path(), device_io.clone(), config).unwrap();
    drop(store);
    let service_lock = temporary.path().join(SERVICE_LOCK_FILE);
    assert!(!service_lock.exists());

    let first =
        LocalGenerationReader::open_verification(temporary.path(), device_io.clone(), config)
            .unwrap();
    let second =
        LocalGenerationReader::open_verification(temporary.path(), device_io.clone(), config)
            .unwrap();
    assert!(first.current().unwrap().is_none());
    assert!(second.current().unwrap().is_none());
    assert!(!service_lock.exists());
    assert_eq!(
        LocalGenerationStore::open(temporary.path(), device_io.clone(), config)
            .unwrap_err()
            .code,
        "REPLICA_ALREADY_OPEN"
    );
    drop(first);
    drop(second);
    LocalGenerationStore::open(temporary.path(), device_io.clone(), config).unwrap();

    fs::remove_file(temporary.path().join(LOCK_FILE)).unwrap();
    assert!(
        LocalGenerationReader::open_verification(temporary.path(), device_io.clone(), config)
            .is_err()
    );
    assert!(!service_lock.exists());

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(SERVICE_LOCK_FILE, temporary.path().join(LOCK_FILE)).unwrap();
        assert!(
            LocalGenerationReader::open_verification(temporary.path(), device_io, config).is_err()
        );
        assert!(!service_lock.exists());
    }
}

#[test]
fn generation_reader_bridges_missed_generations_and_reclamation_honors_database_leases() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first =
        publish_lockable_generation(&mut store, &governor, config, first_state, None, b"first");
    let second_state = next_state(&first.manifest.receiver, b"second-package");
    let second = publish_lockable_generation(
        &mut store,
        &governor,
        config,
        second_state,
        Some(first.manifest.generation_digest.clone()),
        b"second",
    );
    let third_state = next_state(&second.manifest.receiver, b"third-package");
    let third = publish_lockable_generation(
        &mut store,
        &governor,
        config,
        third_state,
        Some(second.manifest.generation_digest.clone()),
        b"third",
    );
    let reader = LocalGenerationReader::open(temporary.path(), governor.clone(), config).unwrap();
    let chain = reader
        .chain_after(&first.manifest.generation_digest)
        .unwrap();
    assert_eq!(
        chain
            .iter()
            .map(|generation| generation.manifest.receiver.installed_head)
            .collect::<Vec<_>>(),
        vec![11, 12]
    );

    let first_name = first.manifest.generation_name().unwrap();
    assert_eq!(
        store
            .reclaim_retired_if_current(8, &first_name)
            .unwrap_err()
            .code,
        "REPLICA_RECLAIM_REFRESH_REQUIRED"
    );
    assert!(first.path.is_dir());
    assert!(second.path.is_dir());
    assert!(third.path.is_dir());

    let first_lock = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(first.path.join("database/LOCK"))
        .unwrap();
    first_lock.try_lock_shared().unwrap();
    // Reclamation proves the exact namespace and lease, not the contents of a
    // retired payload. Full administrative verification remains responsible
    // for reporting this same-length corruption.
    fs::write(first.path.join("database/FORMAT"), b"xxxxx").unwrap();
    let receipt = store.reclaim_retired(8).unwrap();
    assert_eq!(receipt.scanned_generations, 3);
    assert_eq!(receipt.retired_candidates, 2);
    assert_eq!(receipt.reclaimed_generations, 1);
    assert_eq!(receipt.lease_skips, 1);
    assert!(first.path.is_dir());
    assert!(!second.path.exists());
    assert!(third.path.is_dir());

    drop(first_lock);
    let receipt = store.reclaim_retired(8).unwrap();
    assert_eq!(receipt.reclaimed_generations, 1);
    assert_eq!(receipt.lease_skips, 0);
    assert!(!first.path.exists());
    assert_eq!(store.current().unwrap().unwrap(), third);
    assert_eq!(fs::read_dir(&store.generations).unwrap().count(), 1);
}

#[test]
fn generation_reclamation_does_not_read_retired_payload() {
    const PAYLOAD_BYTES: usize = 2 * 1024 * 1024;

    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first_staging = staged_generation(&store, &governor, config, &first_state, b"first");
    fs::write(
        first_staging.database_path().join("LARGE"),
        vec![0x5a; PAYLOAD_BYTES],
    )
    .unwrap();
    fs::write(first_staging.database_path().join("LOCK"), b"").unwrap();
    let first_manifest = manifest_for_members(
        &first_staging,
        None,
        first_state,
        &[
            RECEIVER_CONTROL_PATH,
            "database/FORMAT",
            "database/LARGE",
            "database/LOCK",
        ],
    );
    let first = store.publish(first_staging, &first_manifest).unwrap();
    let current_state = next_state(&first.manifest.receiver, b"current-package");
    publish_lockable_generation(
        &mut store,
        &governor,
        config,
        current_state,
        Some(first.manifest.generation_digest.clone()),
        b"current",
    );

    let before = governor.snapshot().unwrap().classes
        [&cognivium_resource_governor::IoClass::Maintenance]
        .completed_bytes_total;
    let receipt = store.reclaim_retired(1).unwrap();
    let after = governor.snapshot().unwrap().classes
        [&cognivium_resource_governor::IoClass::Maintenance]
        .completed_bytes_total;
    assert_eq!(receipt.reclaimed_generations, 1);
    assert!(!first.path.exists());
    assert!(
        after - before < PAYLOAD_BYTES as u64 / 4,
        "reclamation must not stream the retired payload"
    );
}

#[test]
fn intermediate_manifest_authenticates_chain_while_missing_ancestor_rejects() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first =
        publish_lockable_generation(&mut store, &governor, config, first_state, None, b"first");
    let second_state = next_state(&first.manifest.receiver, b"second-package");
    let second = publish_lockable_generation(
        &mut store,
        &governor,
        config,
        second_state,
        Some(first.manifest.generation_digest.clone()),
        b"second",
    );
    let third_state = next_state(&second.manifest.receiver, b"third-package");
    publish_lockable_generation(
        &mut store,
        &governor,
        config,
        third_state,
        Some(second.manifest.generation_digest.clone()),
        b"third",
    );
    fs::write(second.path.join("database/FORMAT"), b"damaged").unwrap();
    assert_eq!(
        store
            .load_generation(&second.manifest.generation_name().unwrap())
            .unwrap_err()
            .code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
    let reader = LocalGenerationReader::open(temporary.path(), governor, config).unwrap();
    let chain = reader
        .chain_after(&first.manifest.generation_digest)
        .unwrap();
    assert_eq!(
        chain
            .iter()
            .map(|generation| generation.manifest.receiver.installed_head)
            .collect::<Vec<_>>(),
        vec![11, 12]
    );
    fs::remove_dir_all(&second.path).unwrap();
    assert_eq!(
        reader
            .chain_after(&first.manifest.generation_digest)
            .unwrap_err()
            .code,
        "REPLICA_GENERATION_TRANSITION"
    );
}

#[test]
fn generation_reclamation_faults_recover_current_and_private_namespace() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in GenerationReclamationFaultPoint::PUBLICATION {
            let temporary = persistent_test_directory();
            let config = test_config();
            let governor = governor();
            let mut store =
                LocalGenerationStore::initialize(temporary.path(), governor.clone(), config)
                    .unwrap();
            let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
            let first = publish_lockable_generation(
                &mut store,
                &governor,
                config,
                first_state,
                None,
                b"old",
            );
            let next = next_state(&first.manifest.receiver, b"next-package");
            let current = publish_lockable_generation(
                &mut store,
                &governor,
                config,
                next,
                Some(first.manifest.generation_digest.clone()),
                b"current",
            );
            let controller = GenerationReclamationFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.reclaim_retired_with_faults(8, controller.clone())
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit is exercised by process tests"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            drop(store);

            let reopened =
                LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
            assert_eq!(reopened.current().unwrap().unwrap(), current, "{point:?}");
            assert_eq!(fs::read_dir(&reopened.staging).unwrap().count(), 0);
            assert_eq!(fs::read_dir(&reopened.generations).unwrap().count(), 1);
        }
    }
}

#[test]
fn generation_store_rejects_tampering_unknown_members_and_wrong_parent() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();

    let staged = staged_generation(&store, &governor, config, &state, b"first");
    fs::write(staged.database_path().join("unknown"), b"extra").unwrap();
    let manifest = manifest_for_members(
        &staged,
        None,
        state.clone(),
        &[RECEIVER_CONTROL_PATH, "database/FORMAT"],
    );
    assert_eq!(
        store.publish(staged, &manifest).unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );

    let wrong_parent = staged_generation(&store, &governor, config, &state, b"first");
    let manifest = manifest_for(
        &wrong_parent,
        Some(Digest::blake3(b"not-current")),
        state.clone(),
    );
    assert_eq!(
        store.publish(wrong_parent, &manifest).unwrap_err().code,
        "REPLICA_GENERATION_CONFLICT"
    );

    let valid = staged_generation(&store, &governor, config, &state, b"first");
    let manifest = manifest_for(&valid, None, state);
    let installed = store.publish(valid, &manifest).unwrap();
    fs::write(installed.path.join("database/FORMAT"), b"tampered").unwrap();
    assert_eq!(
        store.current().unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[cfg(unix)]
#[test]
fn generation_store_rejects_symbolic_database_members() {
    use std::os::unix::fs::symlink;

    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let staged = staged_generation(&store, &governor, config, &state, b"first");
    symlink("FORMAT", staged.database_path().join("linked")).unwrap();
    let manifest = manifest_for_members(
        &staged,
        None,
        state,
        &[RECEIVER_CONTROL_PATH, "database/FORMAT"],
    );
    assert_eq!(
        store.publish(staged, &manifest).unwrap_err().code,
        "REPLICATION_PACKAGE_CORRUPT"
    );
}

#[test]
fn generation_store_clones_current_once_with_readback_and_capacity_lifetime() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"physical-format");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();

    let staging_before = fs::read_dir(&store.staging).unwrap().count();
    assert_eq!(
        store
            .begin_clone_staging(&installed, u64::MAX)
            .unwrap_err()
            .code,
        "REPLICATION_CAPACITY_LIMIT"
    );
    assert_eq!(
        fs::read_dir(&store.staging).unwrap().count(),
        staging_before
    );

    let mut staging = store.begin_clone_staging(&installed, 4096).unwrap();
    assert!(!staging.database_path().exists());
    let receipt = store
        .clone_current_database_with_growth(&mut staging, &installed, 4096)
        .unwrap();
    assert_eq!((receipt.files, receipt.bytes), (1, 15));
    assert!(receipt.directories >= 1);
    assert_eq!(receipt.growth_reserve_bytes, 4096);
    assert_eq!(
        fs::read(staging.database_path().join("FORMAT")).unwrap(),
        b"physical-format"
    );
    assert!(!staging.path().join(RECEIVER_CONTROL_PATH).exists());
    assert!(governor.snapshot().unwrap().capacity.reserved_bytes > 0);
    drop(staging);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_admission_holds_parent_memory_and_capacity_without_staging_io() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"repair-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();

    let next_state = next_state(&installed.manifest.receiver, b"repair-source-package");
    let source = ReplicaGenerationManifest::new(
        Some(installed.manifest.generation_digest.clone()),
        next_state,
        vec![
            GenerationFile::new(
                RECEIVER_CONTROL_PATH,
                FileIntegrity {
                    bytes: 15,
                    digest: Digest::blake3(b"repair-receiver"),
                },
            )
            .unwrap(),
            GenerationFile::new(
                "database/FORMAT",
                FileIntegrity {
                    bytes: 13,
                    digest: Digest::blake3(b"repair-source"),
                },
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let logical = plan_generation_repair(
        &installed.manifest,
        &source,
        Vec::new(),
        GenerationRepairPlanLimits {
            maximum_files: 8,
            maximum_removed_files: 8,
            maximum_ranges: 8,
            maximum_differing_leaves: 8,
            maximum_payload_transfer_bytes: 1024 * 1024,
            maximum_sidecar_transfer_bytes: 1024 * 1024,
            maximum_network_bytes: 2 * 1024 * 1024,
            maximum_basis_copy_bytes: 1024 * 1024,
            maximum_output_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    let logical_for_rejection = logical.clone();
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let staging_before = fs::read_dir(&store.staging).unwrap().count();
    let admission = store
        .admit_generation_repair(
            &installed,
            source.clone(),
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    assert_eq!(
        admission.reserved_memory_bytes(),
        admission.execution_plan().resident_bytes
    );
    assert_eq!(
        admission.reserved_capacity_bytes(),
        admission.execution_plan().capacity_bytes
    );
    assert_eq!(admission.source_manifest(), &source);
    assert_eq!(parent.usage().used, admission.reserved_memory_bytes());
    assert_eq!(
        governor.snapshot().unwrap().capacity.reserved_bytes,
        admission.reserved_capacity_bytes()
    );
    assert_eq!(
        fs::read_dir(&store.staging).unwrap().count(),
        staging_before
    );
    admission.check_deadline().unwrap();
    let admitted_resident_bytes = admission.execution_plan().resident_bytes;
    let semantic_memory = admission.semantic_memory.clone();
    assert!(semantic_memory.is_prepaid());
    assert_eq!(
        semantic_memory.usage().limit as u64,
        admission
            .execution_plan()
            .semantic_profile
            .limits
            .maximum_resident_bytes
    );
    let held = semantic_memory.reserve(1).unwrap();
    assert_eq!(parent.usage().used, admitted_resident_bytes);
    drop(admission);
    assert_eq!(parent.usage().used, admitted_resident_bytes);
    drop(semantic_memory);
    assert_eq!(parent.usage().used, admitted_resident_bytes);
    drop(held);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);

    let one_short = SharedMemoryBudget::new(admitted_resident_bytes - 1);
    assert_eq!(
        store
            .admit_generation_repair(
                &installed,
                source,
                logical_for_rejection,
                crate::generation_repair_tests::semantic_profile(),
                GenerationRepairExecutionLimits::default(),
                &one_short,
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(one_short.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_eq!(
        fs::read_dir(&store.staging).unwrap().count(),
        staging_before
    );
}

#[test]
fn generation_repair_workspace_is_durable_idempotent_and_preserved_on_reopen() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"workspace-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source.clone(),
            logical.clone(),
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.value.clone();
    let workspace = store.begin_generation_repair_workspace(admission).unwrap();
    assert_eq!(workspace.sequence(), 2);
    assert_eq!(
        workspace.progress().phase,
        GenerationRepairWorkspacePhase::Prepared
    );
    assert!(
        workspace
            .path()
            .ends_with(format!("repair-{execution_digest}"))
    );
    assert!(workspace.path().join("repair-control/PLAN.json").is_file());
    assert!(
        workspace
            .path()
            .join("repair-control/WORKSPACE.bin")
            .is_file()
    );
    assert!(
        workspace
            .path()
            .join("repair-control/SOURCE.json")
            .is_file()
    );
    assert!(
        workspace
            .path()
            .join("repair-control/LEDGER-0.json")
            .is_file()
    );
    assert!(
        workspace
            .path()
            .join("repair-control/LEDGER-1.json")
            .is_file()
    );
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    fs::remove_file(workspace_path.join("repair-control/LEDGER-0.json")).unwrap();
    fs::File::open(workspace_path.join("repair-control"))
        .unwrap()
        .sync_all()
        .unwrap();
    assert_eq!(parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    assert!(workspace_path.is_dir());
    let installed = store.current().unwrap().unwrap();
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let reopened = store.begin_generation_repair_workspace(admission).unwrap();
    assert_eq!(reopened.path(), workspace_path);
    assert_eq!(reopened.sequence(), 2);
    assert_eq!(
        reopened.progress().phase,
        GenerationRepairWorkspacePhase::Prepared
    );
}

#[derive(Debug)]
struct FlatRepairSource {
    payloads: BTreeMap<u64, Vec<u8>>,
    short_next: AtomicBool,
    calls: AtomicUsize,
}

#[derive(Debug)]
struct FlatRepairSemanticVerifier {
    profile: GenerationRepairSemanticProfile,
    mutate_namespace: bool,
}

#[derive(Debug)]
struct RecordingRepairSemanticVerifier {
    inner: FlatRepairSemanticVerifier,
    governor: DeviceIoGovernor,
    completed_bytes_at_verify: AtomicU64,
}

impl FlatRepairSemanticVerifier {
    fn new() -> Self {
        Self {
            profile: crate::generation_repair_tests::semantic_profile(),
            mutate_namespace: false,
        }
    }

    fn mutating() -> Self {
        Self {
            mutate_namespace: true,
            ..Self::new()
        }
    }
}

impl GenerationRepairSemanticVerifier for FlatRepairSemanticVerifier {
    fn profile(&self) -> cognivium_common::Result<GenerationRepairSemanticProfile> {
        Ok(self.profile.clone())
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> cognivium_common::Result<GenerationRepairSemanticReceipt> {
        let payload = fs::read(request.candidate_root.join(RECEIVER_CONTROL_PATH))
            .map_err(crate::io_error)?;
        if self.mutate_namespace {
            fs::write(
                request.candidate_root.join("database/semantic-intruder"),
                b"mutated",
            )
            .map_err(crate::io_error)?;
        }
        GenerationRepairSemanticReceipt::new(
            request,
            "test-flat-database-v1",
            Digest::blake3(&payload),
            payload.len() as u64,
            payload.len() as u64,
            payload.len() as u64,
            1,
            0,
            false,
            1,
        )
    }
}

impl RecordingRepairSemanticVerifier {
    fn new(governor: DeviceIoGovernor) -> Self {
        Self {
            inner: FlatRepairSemanticVerifier::new(),
            governor,
            completed_bytes_at_verify: AtomicU64::new(0),
        }
    }
}

impl GenerationRepairSemanticVerifier for RecordingRepairSemanticVerifier {
    fn profile(&self) -> cognivium_common::Result<GenerationRepairSemanticProfile> {
        self.inner.profile()
    }

    fn verify(
        &self,
        request: &GenerationRepairSemanticRequest<'_>,
    ) -> cognivium_common::Result<GenerationRepairSemanticReceipt> {
        self.completed_bytes_at_verify.store(
            maintenance_completed_bytes(&self.governor),
            Ordering::Relaxed,
        );
        self.inner.verify(request)
    }
}

impl GenerationRepairExtentSource for FlatRepairSource {
    fn open_extent(
        &self,
        request: &GenerationRepairExtentRequest,
    ) -> cognivium_common::Result<GenerationRepairExtentResponse> {
        request.validate()?;
        self.calls.fetch_add(1, Ordering::Relaxed);
        let mut body = self
            .payloads
            .get(&request.identity.source_file_ordinal)
            .cloned()
            .ok_or_else(|| StableError::new("TEST_SOURCE_MISSING", "test payload is absent"))?;
        if self.short_next.swap(false, Ordering::Relaxed) {
            body.pop();
        }
        Ok(GenerationRepairExtentResponse::new_logical(
            request.identity.clone(),
            request.identity.bytes,
            request.identity.member_digest()?.clone(),
            Box::new(Cursor::new(body)),
        ))
    }
}

#[test]
fn generation_repair_executor_replaces_and_reuses_flat_files_one_at_a_time() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"executor-reused-flat";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"executor-replacement-receiver".to_vec();
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    let replacement_ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(replacement_ordinal, replacement.clone())]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();

    let first = workspace.execute_next_file(&source).unwrap();
    let second = workspace.execute_next_file(&source).unwrap();
    let done = workspace.execute_next_file(&source).unwrap();
    let receipts = [first, second]
        .into_iter()
        .map(|step| match step {
            GenerationRepairExecutionStep::FileCompleted(receipt) => receipt,
            GenerationRepairExecutionStep::RangeCompleted(_) => {
                panic!("flat execution returned a range checkpoint")
            }
            GenerationRepairExecutionStep::AllFilesDurable { .. } => {
                panic!("file execution ended early")
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(receipts[0].ledger_sequence, 4);
    assert_eq!(receipts[1].ledger_sequence, 5);
    assert!(matches!(
        receipts[0].action,
        GenerationRepairFileExecutionAction::ReplacedWhole
    ));
    assert!(matches!(
        receipts[1].action,
        GenerationRepairFileExecutionAction::ReusedWhole
    ));
    assert_eq!(
        done,
        GenerationRepairExecutionStep::AllFilesDurable { ledger_sequence: 5 }
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    assert_eq!(workspace.progress().completed_files, 2);
    assert_eq!(
        workspace.progress().durable_payload_bytes,
        replacement.len() as u64 + reused.len() as u64
    );
    assert_eq!(
        fs::read(workspace.path().join(RECEIVER_CONTROL_PATH)).unwrap(),
        replacement
    );
    assert_eq!(
        fs::read(workspace.path().join("database/FORMAT")).unwrap(),
        reused
    );
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    assert_eq!(parent.usage().used, 0);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    assert!(workspace_path.is_dir());
    let resumed_parent = SharedMemoryBudget::new(resident_bytes);
    let mut resumed = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap();
    assert_eq!(resumed.sequence(), 5);
    assert_eq!(
        resumed.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::AllFilesDurable { ledger_sequence: 5 }
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn generation_repair_executor_retries_only_the_uncheckpointed_flat_file() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"executor-retry-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"executor-retry-replacement".to_vec();
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(true),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    let error = workspace.execute_next_file(&source).unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_SOURCE_PROTOCOL");
    assert_eq!(workspace.sequence(), 3);
    assert_eq!(workspace.progress().completed_files, 0);
    assert!(workspace.path().join(RECEIVER_CONTROL_PATH).is_file());

    let retried = workspace.execute_next_file(&source).unwrap();
    assert!(matches!(
        retried,
        GenerationRepairExecutionStep::FileCompleted(_)
    ));
    assert_eq!(workspace.sequence(), 4);
    assert_eq!(workspace.progress().completed_files, 1);
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn repair_manifest_publication_faults_resume_to_ready() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in RepairWorkspaceFaultPoint::REPAIR_MANIFEST_PUBLICATION {
            let temporary = persistent_test_directory();
            let config = test_config();
            let governor = governor();
            let mut store =
                LocalGenerationStore::initialize(temporary.path(), governor.clone(), config)
                    .unwrap();
            let state = ReplicationReceiverState::from_seed(seed()).unwrap();
            let reused = b"ready-fault-reused";
            let initial = staged_generation(&store, &governor, config, &state, reused);
            let manifest = manifest_for(&initial, None, state);
            let installed = store.publish(initial, &manifest).unwrap();
            let replacement = b"ready-fault-replacement".to_vec();
            let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
            let ordinal = logical
                .files
                .iter()
                .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
                .unwrap()
                .source_ordinal;
            let source = FlatRepairSource {
                payloads: BTreeMap::from([(ordinal, replacement)]),
                short_next: AtomicBool::new(false),
                calls: AtomicUsize::new(0),
            };
            let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
            let admission = store
                .admit_generation_repair(
                    &installed,
                    source_manifest,
                    logical,
                    crate::generation_repair_tests::semantic_profile(),
                    GenerationRepairExecutionLimits::default(),
                    &parent,
                )
                .unwrap();
            let execution_digest = admission.execution_plan().execution_digest.clone();
            let resident_bytes = admission.execution_plan().resident_bytes;
            let controller = RepairWorkspaceFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let mut workspace = store
                .begin_generation_repair_workspace_with_faults(admission, controller)
                .unwrap();
            loop {
                if matches!(
                    workspace.execute_next_file(&source).unwrap(),
                    GenerationRepairExecutionStep::AllFilesDurable { .. }
                ) {
                    break;
                }
            }
            let verifier = FlatRepairSemanticVerifier::new();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                workspace.prepare_generation_publication(&verifier)
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "point={point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "point={point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            drop(workspace);
            drop(store);

            let store =
                LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
            let resumed_parent = SharedMemoryBudget::new(resident_bytes);
            let mut resumed = store
                .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
                .unwrap();
            resumed
                .prepare_generation_publication(&FlatRepairSemanticVerifier::new())
                .unwrap();
            assert_eq!(
                resumed.progress().phase,
                GenerationRepairWorkspacePhase::ReadyToPublish,
                "point={point:?}"
            );
            assert!(resumed.path().join(GENERATION_FILE).is_file());
            assert!(
                !resumed
                    .path()
                    .join(repair_executor::REPAIR_MANIFEST_NEXT_FILE)
                    .exists()
            );
        }
    }
}

#[test]
fn semantic_verifier_candidate_mutation_fails_closed() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"semantic-mutation-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"semantic-mutation-replacement".to_vec();
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::AllFilesDurable { .. }
        ) {
            break;
        }
    }
    let error = workspace
        .verify_generation_semantics(&FlatRepairSemanticVerifier::mutating())
        .unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_EXECUTOR_INVALID");
    assert_eq!(
        workspace.progress().phase,
        GenerationRepairWorkspacePhase::VerifyingGeneration
    );
    assert!(workspace.semantic_receipt.is_none());
    assert!(
        workspace
            .path()
            .join("database/semantic-intruder")
            .is_file()
    );
}

#[test]
fn repair_publication_moves_generation_switches_current_and_reopens() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"publication-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let basis_name = installed.manifest.generation_name().unwrap();
    let source_state = next_state(
        &installed.manifest.receiver,
        b"flat-executor-source-package",
    );
    let source_staging = staged_generation(&store, &governor, config, &source_state, reused);
    let replacement = fs::read(source_staging.path().join(RECEIVER_CONTROL_PATH)).unwrap();
    let expected_source = manifest_for(
        &source_staging,
        Some(installed.manifest.generation_digest.clone()),
        source_state,
    );
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    assert_eq!(source_manifest, expected_source);
    drop(source_staging);
    let source_name = source_manifest.generation_name().unwrap();
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest.clone(),
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::AllFilesDurable { .. }
        ) {
            break;
        }
    }
    let receipt = store
        .publish_generation_repair(workspace, &FlatRepairSemanticVerifier::new())
        .unwrap();
    assert_eq!(receipt.previous_generation_name, basis_name);
    assert_eq!(receipt.installed.manifest, source_manifest);
    assert_eq!(receipt.publication_journal_sequence, 5);
    assert_eq!(receipt.publication_audit_sequence, 1);
    assert!(
        crate::generation_manifest::validate_digest(
            &receipt.publication_audit_digest,
            "publication audit",
        )
        .is_ok()
    );
    assert!(
        temporary
            .path()
            .join(super::repair_publish_audit::REPAIR_AUDIT_FILE)
            .is_file()
    );
    assert!(
        read_directory(&store.staging, &store.governor, store.context)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        current_generation_name(
            temporary.path(),
            &governor,
            IoContext::maintenance(),
            config
        )
        .unwrap()
        .as_deref(),
        Some(source_name.as_str())
    );
    assert!(
        temporary
            .path()
            .join("generations")
            .join(&basis_name)
            .is_dir()
    );
    assert!(
        temporary
            .path()
            .join("generations")
            .join(&source_name)
            .is_dir()
    );
    assert_eq!(parent.usage().used, 0);
    drop(store);

    let reopened = LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
    let current = reopened.current().unwrap().unwrap();
    assert_eq!(current.manifest, source_manifest);
}

#[test]
fn repair_publication_existing_target_scans_payload_once() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = vec![0x5a; 512 * 1024];
    let initial = staged_generation(&store, &governor, config, &state, &reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let source_state = next_state(
        &installed.manifest.receiver,
        b"flat-executor-source-package",
    );
    let source_staging = staged_generation(&store, &governor, config, &source_state, &reused);
    let replacement = fs::read(source_staging.path().join(RECEIVER_CONTROL_PATH)).unwrap();
    let expected_source = manifest_for(
        &source_staging,
        Some(installed.manifest.generation_digest.clone()),
        source_state,
    );
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, &reused);
    assert_eq!(source_manifest, expected_source);
    drop(source_staging);
    let source_name = source_manifest.generation_name().unwrap();
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest.clone(),
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    loop {
        if matches!(
            workspace.execute_next_file(&source).unwrap(),
            GenerationRepairExecutionStep::AllFilesDurable { .. }
        ) {
            break;
        }
    }

    let verifier = RecordingRepairSemanticVerifier::new(governor.clone());
    workspace.prepare_generation_publication(&verifier).unwrap();
    let candidate = workspace.path().to_path_buf();
    let final_path = store.generations.join(&source_name);
    fs::create_dir(&final_path).unwrap();
    fs::create_dir(final_path.join("database")).unwrap();
    for relative in [RECEIVER_CONTROL_PATH, "database/FORMAT", GENERATION_FILE] {
        let target = final_path.join(relative);
        fs::copy(candidate.join(relative), &target).unwrap();
        fs::File::open(target).unwrap().sync_all().unwrap();
    }
    fs::File::open(final_path.join("database"))
        .unwrap()
        .sync_all()
        .unwrap();
    fs::File::open(&final_path).unwrap().sync_all().unwrap();
    fs::File::open(&store.generations)
        .unwrap()
        .sync_all()
        .unwrap();

    let completed_before = maintenance_completed_bytes(&governor);
    let receipt = store
        .publish_generation_repair(workspace, &verifier)
        .unwrap();
    let completed_at_semantic = verifier.completed_bytes_at_verify.load(Ordering::Relaxed);
    let completed_after = maintenance_completed_bytes(&governor);
    let before_semantic = completed_at_semantic - completed_before;
    let after_semantic = completed_after - completed_at_semantic;
    assert!(
        before_semantic >= reused.len() as u64,
        "the collision target must receive one complete content proof"
    );
    assert!(
        before_semantic < (reused.len() as u64) * 2,
        "the collision target was scanned more than once before semantic verification"
    );
    assert!(
        after_semantic < (reused.len() as u64) / 2,
        "publication performed a second payload scan after semantic verification: {after_semantic}"
    );
    assert_eq!(receipt.installed.manifest, source_manifest);
    assert!(!candidate.exists());
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn repair_publication_recovers_each_fact_ahead_of_its_journal() {
    for crash_case in 0..3 {
        let temporary = persistent_test_directory();
        let config = test_config();
        let governor = governor();
        let mut store =
            LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
        let state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let reused = b"publication-recovery-reused";
        let initial = staged_generation(&store, &governor, config, &state, reused);
        let manifest = manifest_for(&initial, None, state);
        let installed = store.publish(initial, &manifest).unwrap();
        let source_state = next_state(
            &installed.manifest.receiver,
            b"flat-executor-source-package",
        );
        let source_staging = staged_generation(&store, &governor, config, &source_state, reused);
        let replacement = fs::read(source_staging.path().join(RECEIVER_CONTROL_PATH)).unwrap();
        let expected_source = manifest_for(
            &source_staging,
            Some(installed.manifest.generation_digest.clone()),
            source_state,
        );
        let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
        assert_eq!(source_manifest, expected_source);
        drop(source_staging);
        let source_name = source_manifest.generation_name().unwrap();
        let ordinal = logical
            .files
            .iter()
            .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
            .unwrap()
            .source_ordinal;
        let source = FlatRepairSource {
            payloads: BTreeMap::from([(ordinal, replacement)]),
            short_next: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        };
        let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
        let admission = store
            .admit_generation_repair(
                &installed,
                source_manifest.clone(),
                logical,
                crate::generation_repair_tests::semantic_profile(),
                GenerationRepairExecutionLimits::default(),
                &parent,
            )
            .unwrap();
        let execution_digest = admission.execution_plan().execution_digest.clone();
        let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
        loop {
            if matches!(
                workspace.execute_next_file(&source).unwrap(),
                GenerationRepairExecutionStep::AllFilesDurable { .. }
            ) {
                break;
            }
        }
        let prepared = workspace
            .prepare_generation_publication(&FlatRepairSemanticVerifier::new())
            .unwrap();
        let execution = workspace.execution_plan().clone();
        let candidate = workspace.path().to_path_buf();
        io::remove_directory_all(
            &candidate.join(repair_workspace::CONTROL_DIRECTORY),
            &governor,
            IoContext::maintenance(),
        )
        .unwrap();
        io::sync_directory(&candidate, &governor, IoContext::maintenance()).unwrap();

        if crash_case >= 1 {
            let control_removed = repair_publish_journal::advance_journal(
                &store.staging,
                &execution,
                &prepared.publication_journal_digest,
                repair_publish_journal::RepairPublicationPhase::Sealed,
                &governor,
                IoContext::maintenance(),
                config,
                &crate::faults::RepairPublicationHooks::default(),
            )
            .unwrap();
            assert_eq!(
                control_removed.phase,
                repair_publish_journal::RepairPublicationPhase::ControlRemoved
            );
            let final_path = store.generations.join(&source_name);
            assert!(
                io::rename_no_replace(
                    &candidate,
                    &final_path,
                    &governor,
                    IoContext::maintenance(),
                )
                .unwrap()
            );
            io::sync_directory(&store.generations, &governor, IoContext::maintenance()).unwrap();
        }
        if crash_case >= 2 {
            let generation_moved = repair_publish_journal::advance_journal(
                &store.staging,
                &execution,
                &prepared.publication_journal_digest,
                repair_publish_journal::RepairPublicationPhase::ControlRemoved,
                &governor,
                IoContext::maintenance(),
                config,
                &crate::faults::RepairPublicationHooks::default(),
            )
            .unwrap();
            assert_eq!(
                generation_moved.phase,
                repair_publish_journal::RepairPublicationPhase::GenerationMoved
            );
            store.publish_current(&source_name).unwrap();
        }
        drop(workspace);
        drop(store);
        assert_eq!(parent.usage().used, 0);

        let mut reopened = LocalGenerationStore::open(temporary.path(), governor.clone(), config)
            .unwrap_or_else(|value| panic!("case={crash_case}: {value}"));
        let recovery_memory = SharedMemoryBudget::new(512 * 1024 * 1024);
        let receipt = reopened
            .recover_generation_repair_publication(
                &execution_digest,
                &FlatRepairSemanticVerifier::new(),
                &recovery_memory,
            )
            .unwrap_or_else(|value| panic!("case={crash_case}: {value}"));
        assert_eq!(receipt.installed.manifest, source_manifest);
        assert_eq!(receipt.publication_journal_sequence, 5);
        assert_eq!(recovery_memory.usage().used, 0);
        assert_eq!(
            reopened.current().unwrap().unwrap().manifest,
            source_manifest
        );
    }
}

#[test]
fn generation_repair_resume_rejects_corrupted_completed_flat_prefix() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"executor-corruption-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"executor-corruption-replacement".to_vec();
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let mut workspace = store.begin_generation_repair_workspace(admission).unwrap();
    workspace.execute_next_file(&source).unwrap();
    let completed = workspace.path().join(RECEIVER_CONTROL_PATH);
    drop(workspace);
    drop(store);

    let mut corrupted = fs::read(&completed).unwrap();
    corrupted[0] ^= 0xff;
    fs::write(&completed, corrupted).unwrap();
    fs::File::open(completed.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let resumed_parent = SharedMemoryBudget::new(resident_bytes);
    let error = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_FILE_CORRUPT");
    assert_eq!(resumed_parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert!(
        completed.is_file(),
        "failed recovery must preserve evidence"
    );
}

#[test]
fn generation_repair_resume_rejects_future_members_without_deleting_evidence() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"executor-namespace-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"executor-namespace-replacement";
    let (source_manifest, logical) = flat_executor_inputs(&installed, replacement, reused);
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let workspace = store.begin_generation_repair_workspace(admission).unwrap();
    let unknown = workspace.path().join("database/FUTURE");
    fs::create_dir(workspace.path().join("database")).unwrap();
    fs::write(&unknown, b"uncheckpointed evidence").unwrap();
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let resumed_parent = SharedMemoryBudget::new(resident_bytes);
    let error = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_EXECUTOR_INVALID");
    assert!(workspace_path.is_dir());
    assert!(unknown.is_file());
    assert_eq!(resumed_parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_ledger_uncertainty_poison_requires_durable_reopen() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let reused = b"executor-uncertainty-reused";
    let initial = staged_generation(&store, &governor, config, &state, reused);
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let replacement = b"executor-uncertainty-replacement".to_vec();
    let (source_manifest, logical) = flat_executor_inputs(&installed, &replacement, reused);
    let ordinal = logical
        .files
        .iter()
        .find(|file| file.relative_path == RECEIVER_CONTROL_PATH)
        .unwrap()
        .source_ordinal;
    let source = FlatRepairSource {
        payloads: BTreeMap::from([(ordinal, replacement)]),
        short_next: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    };
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source_manifest,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let controller = RepairWorkspaceFaultController::default();
    controller
        .arm(
            RepairWorkspaceFaultPoint::CandidateDirectorySynced,
            2,
            FaultAction::Error,
        )
        .unwrap();
    let mut workspace = store
        .begin_generation_repair_workspace_with_faults(admission, controller.clone())
        .unwrap();
    let error = workspace.execute_next_file(&source).unwrap_err();
    assert_eq!(error.code, "INJECTED_IO_ERROR");
    assert!(controller.was_triggered());
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
    let poisoned = workspace.execute_next_file(&source).unwrap_err();
    assert_eq!(poisoned.code, "REPLICA_REPAIR_WORKSPACE_CONFLICT");
    drop(workspace);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
    let resumed_parent = SharedMemoryBudget::new(resident_bytes);
    let mut resumed = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap();
    assert_eq!(resumed.sequence(), 3);
    assert_eq!(
        resumed.progress().phase,
        GenerationRepairWorkspacePhase::BuildingFiles
    );
    assert!(matches!(
        resumed.execute_next_file(&source).unwrap(),
        GenerationRepairExecutionStep::FileCompleted(_)
    ));
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
}

#[test]
fn generation_repair_workspace_resume_reconstructs_plan_and_reserves_only_remaining_capacity() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"resume-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let initial_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &initial_parent,
        )
        .unwrap();
    let execution = admission.execution_plan().clone();
    let execution_digest = execution.execution_digest.clone();
    let workspace = store.begin_generation_repair_workspace(admission).unwrap();
    let workspace_path = workspace.path().to_path_buf();
    drop(workspace);
    assert_eq!(initial_parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let unit = execution.environment.allocation_unit_bytes;
    let control = workspace_path.join("repair-control");
    let persisted = unit * 2
        + [
            "WORKSPACE.bin",
            "PLAN.json",
            "SOURCE.json",
            "LEDGER-0.json",
            "LEDGER-1.json",
        ]
        .into_iter()
        .map(|name| {
            let length = fs::metadata(control.join(name)).unwrap().len();
            length.div_ceil(unit) * unit
        })
        .sum::<u64>();
    let expected_remaining = execution.capacity_bytes - persisted;
    assert!(expected_remaining < execution.capacity_bytes);

    let resumed_parent = SharedMemoryBudget::new(execution.resident_bytes);
    let resumed = store
        .resume_generation_repair_workspace(&execution_digest, &resumed_parent)
        .unwrap();
    assert_eq!(resumed.path(), workspace_path);
    assert_eq!(resumed.sequence(), 2);
    assert_eq!(resumed.execution_plan(), &execution);
    assert_eq!(
        resumed.execution_plan().semantic_profile,
        crate::generation_repair_tests::semantic_profile()
    );
    assert_eq!(resumed.reserved_memory_bytes(), execution.resident_bytes);
    assert_eq!(resumed.reserved_capacity_bytes(), expected_remaining);
    assert_eq!(resumed_parent.usage().used, execution.resident_bytes);
    assert_eq!(
        governor.snapshot().unwrap().capacity.reserved_bytes,
        expected_remaining
    );
    drop(resumed);
    assert_eq!(resumed_parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_workspace_resume_rejects_one_short_parent_before_document_decode() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"resume-memory-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let initial_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &initial_parent,
        )
        .unwrap();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let workspace = store.begin_generation_repair_workspace(admission).unwrap();
    drop(workspace);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let one_short = SharedMemoryBudget::new(resident_bytes - 1);
    let error = store
        .resume_generation_repair_workspace(&execution_digest, &one_short)
        .unwrap_err();
    assert_eq!(error.code, "MEMORY_BUDGET_EXCEEDED");
    assert_eq!(one_short.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_workspace_resume_rejects_resigned_environment_change() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"resume-env-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let initial_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &initial_parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let workspace = store.begin_generation_repair_workspace(admission).unwrap();
    let contract_path = workspace.path().join("repair-control/WORKSPACE.bin");
    drop(workspace);
    drop(store);

    let raw: [u8; super::repair_contract::REPAIR_WORKSPACE_CONTRACT_BYTES] =
        fs::read(&contract_path).unwrap().try_into().unwrap();
    let mut contract = super::repair_contract::RepairWorkspaceContract::decode(&raw).unwrap();
    contract.environment.maximum_io_request_bytes -= 1;
    fs::write(&contract_path, contract.encode().unwrap()).unwrap();
    fs::File::open(contract_path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let parent = SharedMemoryBudget::new(resident_bytes);
    let error = store
        .resume_generation_repair_workspace(&execution_digest, &parent)
        .unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_WORKSPACE_CONFLICT");
    assert_eq!(parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_workspace_resume_rejects_changed_current_basis() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"resume-old-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let initial_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &initial_parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    drop(store.begin_generation_repair_workspace(admission).unwrap());

    let next_receiver = next_state(&installed.manifest.receiver, b"unrelated-new-current");
    let next_staging = staged_generation(
        &store,
        &governor,
        config,
        &next_receiver,
        b"resume-new-basis",
    );
    let next_manifest = manifest_for(
        &next_staging,
        Some(installed.manifest.generation_digest),
        next_receiver,
    );
    store.publish(next_staging, &next_manifest).unwrap();

    let parent = SharedMemoryBudget::new(resident_bytes);
    let error = store
        .resume_generation_repair_workspace(&execution_digest, &parent)
        .unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_WORKSPACE_CONFLICT");
    assert_eq!(parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_workspace_resume_finishes_preparation_from_one_valid_slot() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let mut store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let initial = staged_generation(&store, &governor, config, &state, b"resume-slot-basis");
    let manifest = manifest_for(&initial, None, state);
    let installed = store.publish(initial, &manifest).unwrap();
    let (source, logical) = repair_inputs(&installed);
    let initial_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &initial_parent,
        )
        .unwrap();
    let execution_digest = admission.execution_plan().execution_digest.clone();
    let resident_bytes = admission.execution_plan().resident_bytes;
    let controller = RepairWorkspaceFaultController::default();
    controller
        .arm(
            RepairWorkspaceFaultPoint::CandidateLedgerCreated,
            1,
            FaultAction::Error,
        )
        .unwrap();
    assert!(
        store
            .begin_generation_repair_workspace_with_faults(admission, controller)
            .is_err()
    );
    assert_eq!(initial_parent.usage().used, 0);
    drop(store);

    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    let parent = SharedMemoryBudget::new(resident_bytes);
    let resumed = store
        .resume_generation_repair_workspace(&execution_digest, &parent)
        .unwrap();
    assert_eq!(resumed.sequence(), 2);
    assert_eq!(
        resumed.progress().phase,
        GenerationRepairWorkspacePhase::Prepared
    );
    assert!(
        resumed
            .path()
            .join("repair-control/LEDGER-0.json")
            .is_file()
    );
    assert!(
        resumed
            .path()
            .join("repair-control/LEDGER-1.json")
            .is_file()
    );
    drop(resumed);
    assert_eq!(parent.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
}

#[test]
fn generation_repair_workspace_initial_publication_faults_are_retryable() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in RepairWorkspaceFaultPoint::INITIAL_PUBLICATION {
            let temporary = persistent_test_directory();
            let config = test_config();
            let governor = governor();
            let mut store =
                LocalGenerationStore::initialize(temporary.path(), governor.clone(), config)
                    .unwrap();
            let state = ReplicationReceiverState::from_seed(seed()).unwrap();
            let initial =
                staged_generation(&store, &governor, config, &state, b"workspace-fault-basis");
            let manifest = manifest_for(&initial, None, state);
            let installed = store.publish(initial, &manifest).unwrap();
            let (source, logical) = repair_inputs(&installed);
            let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
            let admission = store
                .admit_generation_repair(
                    &installed,
                    source.clone(),
                    logical.clone(),
                    crate::generation_repair_tests::semantic_profile(),
                    GenerationRepairExecutionLimits::default(),
                    &parent,
                )
                .unwrap();
            let controller = RepairWorkspaceFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.begin_generation_repair_workspace_with_faults(admission, controller)
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "point={point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "point={point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            assert_eq!(parent.usage().used, 0, "point={point:?}");
            drop(store);

            let store =
                LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
            let installed = store.current().unwrap().unwrap();
            let retry_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
            let admission = store
                .admit_generation_repair(
                    &installed,
                    source,
                    logical,
                    crate::generation_repair_tests::semantic_profile(),
                    GenerationRepairExecutionLimits::default(),
                    &retry_parent,
                )
                .unwrap();
            let workspace = store.begin_generation_repair_workspace(admission).unwrap();
            assert_eq!(workspace.sequence(), 2, "point={point:?}");
            assert_eq!(
                workspace.progress().phase,
                GenerationRepairWorkspacePhase::Prepared,
                "point={point:?}"
            );
        }
    }
}

#[test]
fn generation_repair_workspace_candidate_ledger_faults_recover_last_valid_slot() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in [
            RepairWorkspaceFaultPoint::CandidateLedgerCreated,
            RepairWorkspaceFaultPoint::CandidateLedgerWritten,
            RepairWorkspaceFaultPoint::CandidateLedgerSynced,
            RepairWorkspaceFaultPoint::CandidateDirectorySynced,
        ] {
            let temporary = persistent_test_directory();
            let config = test_config();
            let governor = governor();
            let mut store =
                LocalGenerationStore::initialize(temporary.path(), governor.clone(), config)
                    .unwrap();
            let state = ReplicationReceiverState::from_seed(seed()).unwrap();
            let initial = staged_generation(
                &store,
                &governor,
                config,
                &state,
                b"workspace-ledger-fault-basis",
            );
            let manifest = manifest_for(&initial, None, state);
            let installed = store.publish(initial, &manifest).unwrap();
            let (source, logical) = repair_inputs(&installed);
            let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
            let admission = store
                .admit_generation_repair(
                    &installed,
                    source.clone(),
                    logical.clone(),
                    crate::generation_repair_tests::semantic_profile(),
                    GenerationRepairExecutionLimits::default(),
                    &parent,
                )
                .unwrap();
            let controller = RepairWorkspaceFaultController::default();
            controller.arm(point, 1, action).unwrap();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.begin_generation_repair_workspace_with_faults(admission, controller)
            }));
            match action {
                FaultAction::Error => assert!(result.unwrap().is_err(), "point={point:?}"),
                FaultAction::Panic => assert!(result.is_err(), "point={point:?}"),
                FaultAction::Exit => unreachable!(),
            }
            drop(store);

            let store =
                LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
            let installed = store.current().unwrap().unwrap();
            let retry_parent = SharedMemoryBudget::new(512 * 1024 * 1024);
            let admission = store
                .admit_generation_repair(
                    &installed,
                    source,
                    logical,
                    crate::generation_repair_tests::semantic_profile(),
                    GenerationRepairExecutionLimits::default(),
                    &retry_parent,
                )
                .unwrap();
            let workspace = store.begin_generation_repair_workspace(admission).unwrap();
            assert_eq!(workspace.sequence(), 2, "point={point:?}");
            assert_eq!(
                workspace.progress().phase,
                GenerationRepairWorkspacePhase::Prepared,
                "point={point:?}"
            );
        }
    }
}

#[test]
fn generation_repair_workspace_recovers_every_initial_process_exit_boundary() {
    let points = RepairWorkspaceFaultPoint::INITIAL_PUBLICATION
        .into_iter()
        .chain(RepairWorkspaceFaultPoint::PREPARE_PUBLICATION);
    for point in points {
        let temporary = persistent_test_directory();
        let config = test_config();
        let governor = governor();
        let mut store =
            LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
        let state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let initial = staged_generation(
            &store,
            &governor,
            config,
            &state,
            b"workspace-process-exit-basis",
        );
        let manifest = manifest_for(&initial, None, state);
        let installed = store.publish(initial, &manifest).unwrap();
        let (source, logical) = repair_inputs(&installed);
        drop(store);

        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("generation_store::tests::generation_repair_workspace_exit_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_REPAIR_WORKSPACE_EXIT_ROOT", temporary.path())
            .env(
                "COGNIVIUM_REPAIR_WORKSPACE_EXIT_POINT",
                serde_json::to_string(&point).unwrap(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "point={point:?}");

        let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
        let installed = store.current().unwrap().unwrap();
        let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
        let admission = store
            .admit_generation_repair(
                &installed,
                source,
                logical,
                crate::generation_repair_tests::semantic_profile(),
                GenerationRepairExecutionLimits::default(),
                &parent,
            )
            .unwrap();
        let workspace = store.begin_generation_repair_workspace(admission).unwrap();
        assert_eq!(workspace.sequence(), 2, "point={point:?}");
        assert_eq!(
            workspace.progress().phase,
            GenerationRepairWorkspacePhase::Prepared,
            "point={point:?}"
        );
    }
}

#[test]
fn generation_repair_workspace_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_REPAIR_WORKSPACE_EXIT_ROOT") else {
        return;
    };
    let point: RepairWorkspaceFaultPoint =
        serde_json::from_str(&std::env::var("COGNIVIUM_REPAIR_WORKSPACE_EXIT_POINT").unwrap())
            .unwrap();
    let config = test_config();
    let governor = governor();
    let store = LocalGenerationStore::open(Path::new(&root), governor, config).unwrap();
    let installed = store.current().unwrap().unwrap();
    let (source, logical) = repair_inputs(&installed);
    let parent = SharedMemoryBudget::new(512 * 1024 * 1024);
    let admission = store
        .admit_generation_repair(
            &installed,
            source,
            logical,
            crate::generation_repair_tests::semantic_profile(),
            GenerationRepairExecutionLimits::default(),
            &parent,
        )
        .unwrap();
    let controller = RepairWorkspaceFaultController::default();
    controller.arm(point, 1, FaultAction::Exit).unwrap();
    let result = store.begin_generation_repair_workspace_with_faults(admission, controller);
    panic!("exit fault did not terminate the process: {result:?}");
}

#[test]
fn generation_repair_workspace_recovery_removes_only_validated_initial_namespaces() {
    let temporary = persistent_test_directory();
    let config = test_config();
    let governor = governor();
    let store =
        LocalGenerationStore::initialize(temporary.path(), governor.clone(), config).unwrap();
    let initial = store
        .staging
        .join(format!("repair-init-{}", uuid::Uuid::now_v7()));
    fs::create_dir(&initial).unwrap();
    fs::create_dir(initial.join("repair-control")).unwrap();
    drop(store);
    let store = LocalGenerationStore::open(temporary.path(), governor.clone(), config).unwrap();
    assert!(!initial.exists());
    drop(store);

    let invalid = temporary
        .path()
        .join("staging")
        .join(format!("repair-init-{}", uuid::Uuid::now_v7()));
    fs::create_dir(&invalid).unwrap();
    fs::write(invalid.join("UNKNOWN"), b"do-not-delete").unwrap();
    let error = LocalGenerationStore::open(temporary.path(), governor, config).unwrap_err();
    assert_eq!(error.code, "REPLICA_REPAIR_WORKSPACE_INVALID");
    assert!(invalid.join("UNKNOWN").is_file());
}

#[test]
fn generation_publication_fault_matrix_reopens_only_complete_old_or_new_current() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in FaultPoint::GENERATION_PUBLICATION {
            let temporary = persistent_test_directory();
            let config = test_config();
            let governor = governor();
            let mut initial_store =
                LocalGenerationStore::initialize(temporary.path(), governor.clone(), config)
                    .unwrap();
            let first_state = ReplicationReceiverState::from_seed(seed()).unwrap();
            let first_staging = staged_generation(
                &initial_store,
                &governor,
                config,
                &first_state,
                b"fault-old",
            );
            let first_manifest = manifest_for(&first_staging, None, first_state);
            let first = initial_store
                .publish(first_staging, &first_manifest)
                .unwrap();
            drop(initial_store);

            let controller = FaultController::default();
            controller.arm(point, 1, action).unwrap();
            let mut store = LocalGenerationStore::open_with_faults(
                temporary.path(),
                governor.clone(),
                config,
                controller.clone(),
            )
            .unwrap();
            let mut next_state = first.manifest.receiver.clone();
            next_state.installed_head += 1;
            next_state.last_package_digest = Digest::blake3(b"fault-next-package");
            next_state.revision += 1;
            let next_staging =
                staged_generation(&store, &governor, config, &next_state, b"fault-new");
            let next_manifest = manifest_for(
                &next_staging,
                Some(first.manifest.generation_digest.clone()),
                next_state,
            );
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                store.publish(next_staging, &next_manifest)
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit is exercised by process probes"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            if matches!(
                point,
                FaultPoint::CurrentReplaced | FaultPoint::RootDirectorySynced
            ) {
                assert_eq!(store.current().unwrap_err().code, "REPLICA_REOPEN_REQUIRED");
            }
            drop(store);

            let reopened = LocalGenerationStore::open(temporary.path(), governor, config).unwrap();
            let current = reopened.current().unwrap().unwrap();
            let expected = if matches!(
                point,
                FaultPoint::CurrentReplaced | FaultPoint::RootDirectorySynced
            ) {
                &next_manifest.generation_digest
            } else {
                &first.manifest.generation_digest
            };
            assert_eq!(&current.manifest.generation_digest, expected, "{point:?}");
            assert_eq!(fs::read_dir(&reopened.staging).unwrap().count(), 0);
        }
    }
}

fn flat_executor_inputs(
    installed: &InstalledGeneration,
    replacement_receiver: &[u8],
    reused_format: &[u8],
) -> (ReplicaGenerationManifest, crate::GenerationRepairPlan) {
    let source = ReplicaGenerationManifest::new(
        Some(installed.manifest.generation_digest.clone()),
        next_state(
            &installed.manifest.receiver,
            b"flat-executor-source-package",
        ),
        vec![
            GenerationFile::new(
                RECEIVER_CONTROL_PATH,
                FileIntegrity {
                    bytes: replacement_receiver.len() as u64,
                    digest: Digest::blake3(replacement_receiver),
                },
            )
            .unwrap(),
            GenerationFile::new(
                "database/FORMAT",
                FileIntegrity {
                    bytes: reused_format.len() as u64,
                    digest: Digest::blake3(reused_format),
                },
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let logical = plan_generation_repair(
        &installed.manifest,
        &source,
        Vec::new(),
        GenerationRepairPlanLimits {
            maximum_files: 8,
            maximum_removed_files: 8,
            maximum_ranges: 8,
            maximum_differing_leaves: 8,
            maximum_payload_transfer_bytes: 1024 * 1024,
            maximum_sidecar_transfer_bytes: 1024 * 1024,
            maximum_network_bytes: 2 * 1024 * 1024,
            maximum_basis_copy_bytes: 1024 * 1024,
            maximum_output_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    (source, logical)
}

fn repair_inputs(
    installed: &InstalledGeneration,
) -> (ReplicaGenerationManifest, crate::GenerationRepairPlan) {
    let next_state = next_state(
        &installed.manifest.receiver,
        b"repair-workspace-source-package",
    );
    let source = ReplicaGenerationManifest::new(
        Some(installed.manifest.generation_digest.clone()),
        next_state,
        vec![
            GenerationFile::new(
                RECEIVER_CONTROL_PATH,
                FileIntegrity {
                    bytes: 15,
                    digest: Digest::blake3(b"repair-workspace-receiver"),
                },
            )
            .unwrap(),
            GenerationFile::new(
                "database/FORMAT",
                FileIntegrity {
                    bytes: 23,
                    digest: Digest::blake3(b"repair-workspace-source"),
                },
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let logical = plan_generation_repair(
        &installed.manifest,
        &source,
        Vec::new(),
        GenerationRepairPlanLimits {
            maximum_files: 8,
            maximum_removed_files: 8,
            maximum_ranges: 8,
            maximum_differing_leaves: 8,
            maximum_payload_transfer_bytes: 1024 * 1024,
            maximum_sidecar_transfer_bytes: 1024 * 1024,
            maximum_network_bytes: 2 * 1024 * 1024,
            maximum_basis_copy_bytes: 1024 * 1024,
            maximum_output_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    (source, logical)
}

fn staged_generation(
    store: &LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
    state: &ReplicationReceiverState,
    format: &[u8],
) -> GenerationStaging {
    let staging = store.begin_staging().unwrap();
    fs::create_dir(staging.database_path()).unwrap();
    LocalReceiverControl::initialize(
        staging.path(),
        governor.clone(),
        config,
        SharedMemoryBudget::new(1024 * 1024),
        state.clone(),
    )
    .unwrap();
    fs::write(staging.database_path().join("FORMAT"), format).unwrap();
    staging
}

fn publish_lockable_generation(
    store: &mut LocalGenerationStore,
    governor: &DeviceIoGovernor,
    config: LocalReplicationConfig,
    state: ReplicationReceiverState,
    parent: Option<Digest>,
    format: &[u8],
) -> InstalledGeneration {
    let staging = staged_generation(store, governor, config, &state, format);
    fs::write(staging.database_path().join("LOCK"), b"").unwrap();
    let manifest = manifest_for_members(
        &staging,
        parent,
        state,
        &[RECEIVER_CONTROL_PATH, "database/FORMAT", "database/LOCK"],
    );
    store.publish(staging, &manifest).unwrap()
}

fn next_state(current: &ReplicationReceiverState, package: &[u8]) -> ReplicationReceiverState {
    let mut next = current.clone();
    next.installed_head += 1;
    next.last_package_digest = Digest::blake3(package);
    next.revision += 1;
    next.validate().unwrap();
    next
}

fn manifest_for(
    staging: &GenerationStaging,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
) -> ReplicaGenerationManifest {
    manifest_for_members(
        staging,
        parent,
        state,
        &[RECEIVER_CONTROL_PATH, "database/FORMAT"],
    )
}

fn manifest_for_members(
    staging: &GenerationStaging,
    parent: Option<Digest>,
    state: ReplicationReceiverState,
    members: &[&str],
) -> ReplicaGenerationManifest {
    let files = members
        .iter()
        .map(|relative| {
            let bytes = fs::read(staging.path().join(relative)).unwrap();
            GenerationFile::new(
                *relative,
                FileIntegrity {
                    bytes: bytes.len() as u64,
                    digest: Digest::blake3(&bytes),
                },
            )
            .unwrap()
        })
        .collect();
    ReplicaGenerationManifest::new(parent, state, files).unwrap()
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("generation-store-lineage").unwrap(),
        source_id: SourceId::parse("generation-store-source").unwrap(),
        term: 1,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"generation-store-seed"),
    }
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn maintenance_completed_bytes(governor: &DeviceIoGovernor) -> u64 {
    governor
        .snapshot()
        .unwrap()
        .classes
        .get(&IoClass::Maintenance)
        .unwrap()
        .completed_bytes_total
}

fn test_config() -> LocalReplicationConfig {
    LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..LocalReplicationConfig::default()
    }
}

fn persistent_test_directory() -> tempfile::TempDir {
    tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data"))
        .or_else(|_| {
            fs::create_dir_all(Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data"))?;
            tempfile::tempdir_in(Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data"))
        })
        .unwrap()
}
