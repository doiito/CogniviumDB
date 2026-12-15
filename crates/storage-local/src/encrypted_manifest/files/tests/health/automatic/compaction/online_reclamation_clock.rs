//! Actual public reclamation with deterministic wall time, original deadlines.
use super::*;
use crate::encrypted_manifest::files::retirement::ClockGuard;
use crate::encrypted_manifest::retired::{RetirementPhase, RetirementRecord};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
mod errors;
mod support;
use support::*;

const EARLY: u64 = 1_700_000_000_000;
const STARTED: u64 = EARLY + 5000;
const GRACE_MILLIS: u64 = 3_600_000;

#[test]
fn public_grace_uses_post_sync_clock_and_survives_backward_exact_boundary_and_reopen() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    let fixture = Fixture::new(256);
    let storage = fixture.open_seeded();
    let original = storage.capture_encrypted_backup_snapshot().unwrap();
    let initial_generation = generation(&storage);
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    let report = reclaim_at(&storage, [EARLY, STARTED]).unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (4, 0, 4)
    );
    assert_eq!(fixture.provider.calls.load(Ordering::SeqCst) - calls, 4);
    assert_eq!(generation(&storage), initial_generation + 2);
    let old_starts = starts(&storage);
    assert_eq!(old_starts.len(), 4);
    assert!(old_starts.values().all(|&started| started == STARTED));
    assert_unchanged(&storage, &fixture, STARTED - 1);
    drop(storage);
    fixture.readonly(initial_generation + 2, 4);
    let storage = fixture.reopen();
    assert_eq!(starts(&storage), old_starts);
    assert_unchanged(&storage, &fixture, STARTED + GRACE_MILLIS - 1);
    let calls = fixture.provider.calls.load(Ordering::SeqCst);
    let report = reclaim_at(&storage, [STARTED + GRACE_MILLIS]).unwrap();
    assert_eq!(
        (
            report.quarantined_files,
            report.purged_files,
            report.retired_pending
        ),
        (0, 4, 0)
    );
    assert_eq!(report.purged_bytes, 4948);
    assert_eq!(fixture.provider.calls.load(Ordering::SeqCst) - calls, 2);
    assert_eq!(generation(&storage), initial_generation + 3);
    verify_mvcc(&storage);
    verify_original_backup(original.authenticate().unwrap());
    drop(storage);
    fixture.readonly(initial_generation + 3, 0);
    assert_eq!(fixture.memory.usage().used, 0);
    eprintln!(
        "reclaim-clock-grace post_sync_start=true backward_safe=true one_ms_short_kept=true exact_expiry_purged=4 readonly_unchanged=true original_backup=true refund=true"
    );
}
