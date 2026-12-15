//! Automatic compaction reaches every original Control publication boundary.
use super::continuous_support::Fixture;
use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind};

pub(super) const CONTROL_POINTS: [StorageFaultPoint; 6] = [
    StorageFaultPoint::EncryptedCompactionSlotFileSynced,
    StorageFaultPoint::EncryptedCompactionSlotReplaced,
    StorageFaultPoint::EncryptedCompactionSlotDirectorySynced,
    StorageFaultPoint::EncryptedCompactionHeadFileSynced,
    StorageFaultPoint::EncryptedCompactionHeadReplaced,
    StorageFaultPoint::EncryptedCompactionHeadDirectorySynced,
];

pub(super) fn selected_successor(point: StorageFaultPoint) -> bool {
    matches!(
        point,
        StorageFaultPoint::EncryptedCompactionHeadReplaced
            | StorageFaultPoint::EncryptedCompactionHeadDirectorySynced
            | StorageFaultPoint::BeforeInstall
            | StorageFaultPoint::Installed
    )
}

#[test]
fn automatic_compaction_control_error_and_unwind_reopen_exact_generation_and_all_history() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for point in CONTROL_POINTS {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let f = Fixture::new();
            let generation = f
                .storage
                .read_state()
                .unwrap()
                .file_view
                .manifest
                .generation;
            f.storage
                .publication_hooks
                .controller
                .arm(point, 1, action)
                .unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                f.storage.finish_encrypted_commit_maintenance()
            }));
            assert!(f.storage.publication_hooks.controller.was_triggered());
            if matches!(action, FaultAction::Panic) {
                assert!(result.is_err());
            } else {
                result.unwrap().unwrap();
            }
            assert!(!f.storage.is_write_healthy());
            assert!(f.storage.publication_status().recovery_required);
            f.reopen(4, Some(generation + u64::from(selected_successor(point))));
        }
    }
}
