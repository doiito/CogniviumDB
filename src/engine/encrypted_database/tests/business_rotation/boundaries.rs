use super::cases::{Case, Kind};
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn business_durable_faults_fence_all_native_operations_and_reopen_one_exact_record() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        for fault in [CommitFault::AfterWalAppend, CommitFault::AfterStateApply] {
            let f = fixture();
            let case = Case::setup(&f, kind);
            let old_head = f.db.commit_seq().unwrap();
            assert!(
                matches!(
                    case.execute_fault(&f.db, "fault-business", fault),
                    Err(Error::RecoveryRequired { .. })
                ),
                "{kind:?}/{fault:?}"
            );
            let metrics = f.db.metrics().unwrap();
            assert!(!metrics.ready);
            assert_eq!(metrics.transaction_memory.used, 0);
            assert_eq!(metrics.consolidation_memory.memory.used, 0);
            let f = super::matrix::reopen(f);
            assert_head(&f.db, old_head + 1);
            assert_eq!(
                case.execute(&f.db, "fault-business").unwrap(),
                (old_head + 1, true)
            );
            assert_head(&f.db, old_head + 1);
        }
    }
}

fn expire_original_request(kind: Kind, duration: Duration) {
    let f = fixture();
    let case = Case::setup(&f, kind);
    let retry = case.clone();
    let old_head = f.db.commit_seq().unwrap();
    f.provider.arm(Call::Generate, 1);
    let writing = f.db.clone();
    let writer = std::thread::spawn(move || case.execute(&writing, "expired-business"));
    if !f.provider.wait() {
        f.provider.release();
        panic!(
            "{kind:?} original deadline pause not reached: {:?}",
            writer.join()
        );
    }
    // Use the actual production endpoint, without shortening a fixed clock.
    std::thread::sleep(duration);
    f.provider.release();
    let result = writer.join().unwrap();
    assert!(
        matches!(result, Err(Error::DeadlineExceeded)),
        "{kind:?}: {result:?}"
    );
    assert_head(&f.db, old_head);
    assert_eq!(f.db.metrics().unwrap().consolidation_memory.memory.used, 0);
    assert_eq!(
        super::deadline_diagnostics::retry(&f, kind, &retry).unwrap(),
        (old_head + 1, false)
    );
    assert_head(&f.db, old_head + 1);
}

#[test]
fn business_memory_original_thirty_second_endpoint_is_not_renewed_after_external_keys() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    expire_original_request(Kind::Create, Duration::from_secs(30));
}

#[test]
fn business_request_deadlines_remain_original_for_adjudication_consolidation_and_ttl() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in [
        Kind::Adjudication,
        Kind::Consolidation,
        Kind::Ttl,
        Kind::EmptyTtl,
    ] {
        // The unchanged requests already specify five seconds.
        expire_original_request(kind, Duration::from_secs(5));
    }
}

#[test]
fn business_memory_original_candidate_is_destroyed_before_its_dynamic_owner_is_refunded() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let planning =
        f.db.resources
            .resource_governor
            .retained_memory()
            .child(1024 * 1024);
    let observed = Arc::new(AtomicUsize::new(usize::MAX));
    let result =
        f.db.runtime
            .test_memory_planning_drop(&memory(), &planning, observed.clone());
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "WAL_ROTATION_REQUIRED")
    );
    let actual = observed.load(Ordering::SeqCst);
    assert!(
        actual > 0 && actual < planning.usage().limit / 2,
        "real candidate lost its dynamic owner: {actual}"
    );
    assert_eq!(planning.usage().used, 0);
    assert_head(&f.db, 1);
    assert_eq!(
        f.db.upsert_memory("tenant-a", "drop-business", &memory())
            .unwrap()
            .commit_seq,
        2
    );
    assert_head(&f.db, 2);
}

#[test]
fn business_consolidation_candidate_keeps_original_domain_owner_and_accumulated_counters() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let case = Case::setup(&f, Kind::Consolidation);
    let Case::Consolidation(request) = &case else {
        unreachable!()
    };
    let original = f.db.metrics().unwrap();
    let observed = Arc::new(AtomicUsize::new(usize::MAX));
    let principal = MemoryFeedbackPrincipal::reviewed("rotation-manager", 4, [52; 32]).unwrap();
    let result =
        f.db.runtime
            .test_consolidation_planning_drop(request, &principal, observed.clone());
    assert!(
        matches!(result, Err(Error::Backpressure { ref code, .. }) if code == "WAL_ROTATION_REQUIRED")
    );
    let after = f.db.metrics().unwrap().consolidation_memory;
    let actual = observed.load(Ordering::SeqCst);
    assert!(actual > 0 && actual <= after.maximum_required_bytes as usize);
    assert_eq!(after.memory.used, 0);
    assert_eq!(
        after.admissions,
        original.consolidation_memory.admissions + 1
    );
    assert!(after.maximum_required_bytes > original.consolidation_memory.maximum_required_bytes);
    assert_head(&f.db, original.state_head);
    assert_eq!(
        case.execute(&f.db, "domain-retry").unwrap(),
        (original.state_head + 1, false)
    );
    let retried = f.db.metrics().unwrap().consolidation_memory;
    assert_eq!(retried.admissions, after.admissions + 1);
    assert_eq!(retried.memory.used, 0);
    assert!(retried.maximum_required_bytes >= after.maximum_required_bytes);
}

#[test]
fn business_wal_capacity_refusal_preserves_live_owner_and_exact_request_retry() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let root = tempfile::tempdir().unwrap();
    let mut config = config(root.path());
    config.wal.segment_bytes = 1024 * 1024;
    // Distinguish WAL admission from any other consumer of the device ledger.
    let emergency = config.wal.capacity_emergency_reserve_bytes + 1;
    config.wal.capacity_emergency_reserve_bytes = emergency;
    let provider = Arc::new(RotationProvider::default());
    let open = || {
        EncryptedDatabase::open(
            config.clone(),
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider.clone())
                .unwrap(),
        )
        .unwrap()
    };
    let db = open();
    let device = db.resources.resource_governor.device_io();
    let pressure = device
        .reserve_capacity(u64::MAX, u64::MAX - emergency, 0)
        .unwrap();
    let write = |db: &EncryptedDatabase| db.upsert_memory("tenant-a", "capacity-memory", &memory());
    let before = crate::engine::claim_lifecycle_tests::wal_bytes(root.path());
    let rejected = write(&db);
    assert!(
        matches!(&rejected, Err(Error::Backpressure { code, message })
            if code == "DEVICE_CAPACITY" && message.contains(&format!("emergency_reserve={emergency}"))),
        "{rejected:?}"
    );
    assert_eq!(
        crate::engine::claim_lifecycle_tests::wal_bytes(root.path()),
        before
    );
    assert_head(&db, 0);
    drop(pressure);
    let committed = write(&db).unwrap();
    assert_eq!(
        (committed.commit_seq, committed.idempotent_replay),
        (1, false)
    );
    assert_head(&db, 1);
    drop(db);
    let reopened = open();
    let replay = write(&reopened).unwrap();
    assert_eq!((replay.commit_seq, replay.idempotent_replay), (1, true));
    assert_head(&reopened, 1);
}

#[cfg(feature = "fault-injection")]
#[test]
fn business_wal_error_after_witness_sync_requires_recovery_and_replays_exact_request() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let write = |db: &EncryptedDatabase| db.upsert_memory("tenant-a", "synced-memory", &memory());
    f.db.runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap()
        .arm(
            cognivium_wal::FaultPoint::V4WitnessFrameSynced,
            1,
            cognivium_wal::FaultAction::Error,
        )
        .unwrap();
    assert!(
        matches!(write(&f.db), Err(Error::RecoveryRequired { code, .. }) if code == "ENCRYPTED_COMMIT_WAL_APPEND")
    );
    assert!(!f.db.metrics().unwrap().ready);
    assert!(matches!(write(&f.db), Err(Error::RecoveryRequired { .. })));
    let f = super::matrix::reopen(f);
    let response = write(&f.db).unwrap();
    assert_eq!((response.commit_seq, response.idempotent_replay), (2, true));
    assert_head(&f.db, 2);
}

#[cfg(feature = "fault-injection")]
#[test]
fn business_prepared_rotation_keeps_original_record_capacity_until_append() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let f = fixture();
    let device = f.db.resources.resource_governor.device_io();
    let faults =
        f.db.runtime
            .encrypted_checkpoint_fault_controller_for_test()
            .unwrap();
    let write = |db: &EncryptedDatabase| db.upsert_memory("tenant-a", "rotating-memory", &memory());
    std::thread::scope(|scope| {
        let pause = faults
            .arm_releasable_pause(cognivium_wal::FaultPoint::V4SegmentCreated, 1)
            .unwrap();
        let writer = scope.spawn(|| write(&f.db));
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let reserved = device.snapshot().unwrap().capacity.reserved_bytes;
        // Isolate this device ledger from host free-space fluctuations. No disk filling.
        let competing = device.reserve_capacity(u64::MAX, u64::MAX - reserved, 0);
        pause.release();
        let _competing = competing.unwrap();
        let response = writer.join().unwrap().unwrap();
        assert_eq!(
            (response.commit_seq, response.idempotent_replay),
            (2, false)
        );
    });
    assert_eq!(device.snapshot().unwrap().capacity.reserved_bytes, 0);
    assert_head(&f.db, 2);
    let f = super::matrix::reopen(f);
    let replay = write(&f.db).unwrap();
    assert_eq!((replay.commit_seq, replay.idempotent_replay), (2, true));
    assert_head(&f.db, 2);
}
