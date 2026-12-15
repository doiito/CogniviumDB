//! Before-output clock refusals and after-sync recovery use the actual path.
use super::*;

#[test]
fn unavailable_pre_output_clock_keeps_namespace_head_account_and_can_retry() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let fixture = Fixture::new(256);
    let storage = fixture.open_seeded();
    let initial_generation = generation(&storage);
    let before = namespace(fixture.root.path());
    let used = fixture.memory.usage().used;
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    let overflow = UNIX_EPOCH
        .checked_add(Duration::from_secs(u64::MAX / 1000 + 1))
        .unwrap();
    for moment in [UNIX_EPOCH - Duration::from_millis(1), UNIX_EPOCH, overflow] {
        let clock = ClockGuard::install([moment]);
        assert_eq!(storage.reclaim_storage().unwrap_err().code, "STORAGE_CLOCK");
        assert_eq!(clock.remaining(), 0);
        assert_eq!(fixture.provider.calls.load(Ordering::SeqCst), calls);
        assert_eq!(generation(&storage), initial_generation);
        assert_eq!(catalog(&storage).len(), 4);
        assert!(
            catalog(&storage)
                .iter()
                .all(|r| r.phase == RetirementPhase::Published)
        );
        assert_eq!(namespace(fixture.root.path()), before);
        assert_eq!(fixture.memory.usage().used, used);
        assert!(storage.is_write_healthy());
        assert!(!storage.publication_status().recovery_required);
    }
    assert_eq!(
        reclaim_at(&storage, [EARLY, STARTED])
            .unwrap()
            .quarantined_files,
        4
    );
    assert!(starts(&storage).values().all(|&start| start == STARTED));
    verify_mvcc(&storage);
    drop(storage);
    assert_eq!(fixture.memory.usage().used, 0);
    eprintln!(
        "reclaim-clock-preflight invalid_inputs=3 provider_calls=0 namespace_unchanged=true healthy=true retry_moved=4 refund=true"
    );
}

#[test]
fn clock_failure_after_real_move_sync_fences_and_reopen_preserves_old_grace() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let fixture = Fixture::new(2);
    let storage = fixture.open_seeded();
    let initial_generation = generation(&storage);
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    assert_eq!(
        reclaim_at(&storage, [EARLY, STARTED])
            .unwrap()
            .quarantined_files,
        2
    );
    let old = starts(&storage);
    assert_eq!(old.len(), 2);
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    {
        let clock = ClockGuard::install([time(STARTED + 1000), UNIX_EPOCH]);
        assert_eq!(storage.reclaim_storage().unwrap_err().code, "STORAGE_CLOCK");
        assert_eq!(clock.remaining(), 0);
    }
    assert_eq!(fixture.provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert!(!storage.is_write_healthy());
    assert!(storage.publication_status().recovery_required);
    let records = catalog(&storage);
    for record in records {
        assert!(!fixture.root.path().join("base").join(&record.name).exists());
        assert!(
            fixture
                .root
                .path()
                .join("base")
                .join(format!(
                    ".retired-{:020}-{}",
                    record.retired_generation, record.name
                ))
                .is_file()
        );
    }
    drop(storage);
    fixture.readonly(initial_generation + 3, 4);
    let storage = fixture.reopen();
    assert_eq!(starts(&storage), old);
    assert_eq!(
        catalog(&storage)
            .iter()
            .filter(|r| r.phase == RetirementPhase::MoveIntent)
            .count(),
        2
    );
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    let report = reclaim_at(&storage, [STARTED - 1, STARTED + 10_000]).unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (2, 0, 4)
    );
    assert_eq!(fixture.provider.calls.load(Ordering::SeqCst) - calls, 2);
    let all = starts(&storage);
    assert_eq!(all.len(), 4);
    for (name, &started) in &all {
        assert_eq!(
            started,
            if old.contains_key(name) {
                STARTED
            } else {
                STARTED + 10_000
            }
        );
    }
    let report = reclaim_at(&storage, [STARTED + GRACE_MILLIS]).unwrap();
    assert_eq!((report.purged_files, report.retired_pending), (2, 2));
    assert!(
        starts(&storage)
            .values()
            .all(|&started| started == STARTED + 10_000)
    );
    let report = reclaim_at(&storage, [STARTED + 10_000 + GRACE_MILLIS]).unwrap();
    assert_eq!((report.purged_files, report.retired_pending), (2, 0));
    assert_eq!(support::generation(&storage), initial_generation + 6);
    verify_mvcc(&storage);
    verify_original_backup(original.authenticate().unwrap());
    drop(storage);
    fixture.readonly(initial_generation + 6, 0);
    assert_eq!(fixture.memory.usage().used, 0);
    eprintln!(
        "reclaim-clock-after-sync moved=2 clock_failed=true fenced=true restored_intent=2 old_grace_kept=2 resumed_provider_calls=2 separately_expired=2+2 readonly_unchanged=true refund=true"
    );
}
