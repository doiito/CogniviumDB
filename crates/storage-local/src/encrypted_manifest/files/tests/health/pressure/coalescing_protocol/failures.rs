use super::support::{Fixture, PHASES, backup, changes};
use super::*;

#[test]
fn pressure_merge_each_real_provider_error_or_unwind_preserves_prefix_and_reopens_for_new_request()
{
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for phase in 0..4 {
        for action in [FaultAction::Error, FaultAction::Panic] {
            let f = Fixture::new();
            let captured = f.storage.capture_encrypted_backup_snapshot().unwrap();
            let (ticket, held) = f.capture(None);
            let namespace = f.namespace();
            let calls = f.provider.events().len();
            let (event, occurrence) = PHASES[phase];
            f.provider
                .controller
                .arm(event, occurrence, action)
                .unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                f.storage
                    .resume_encrypted_prepare(*ticket, &changes(10), None)
            }));
            assert!(f.provider.controller.was_triggered());
            if matches!(action, FaultAction::Panic) {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert_eq!(
                &f.provider.events()[calls..],
                &PHASES[..=phase]
                    .iter()
                    .map(|(event, _)| *event)
                    .collect::<Vec<_>>()
            );
            let after = f.storage.encrypted_operational_snapshot().unwrap();
            assert_eq!(
                (
                    after.logical_head,
                    after.durable_delta_watermark,
                    after.freezes_total,
                    after.compactions_total
                ),
                (CommitSeq(9), CommitSeq(8), 8, 0)
            );
            assert!(!after.prepared_write_pending && after.publication.recovery_required);
            let files = f.namespace();
            for original in namespace {
                assert!(files.contains(&original));
            }
            f.history(9, None);
            backup(captured);
            drop(held);
            f.reopen(None, true);
        }
    }
}
