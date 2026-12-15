use super::support::{Fixture, PHASES, Running, backup};
use super::*;
use cognivium_common::Deadline;

#[test]
fn pressure_merge_and_freeze_each_real_provider_phase_cannot_renew_original_endpoint() {
    let _durability_permit = crate::test_load_admission::physical_maintenance_permit();
    for later in [None, Some(Deadline::unbounded())] {
        for phase in 0..PHASES.len() {
            let f = Fixture::new();
            let captured = f.storage.capture_encrypted_backup_snapshot().unwrap();
            let deadline = Deadline::after(Duration::from_secs(2));
            f.begin_phase_observation(phase, later, deadline);
            let (ticket, held) = f.capture(Some(deadline));
            f.observe_phase("capture_complete");
            let namespace = f.namespace();
            let calls = f.provider.events().len();
            f.observe_phase("worker_start");
            let running = Running::start(&f, ticket, phase, later);
            let before_expiry = deadline.check().is_ok();
            f.observe_phase("phase_entered");
            while deadline.check().is_ok() {
                std::thread::sleep(deadline.remaining());
            }
            let result = running.finish().unwrap();
            f.observe_phase("worker_finished");
            f.end_phase_observation();
            assert!(
                before_expiry,
                "real merge/freeze phase {phase} entered after original endpoint: {result:?}"
            );
            let error = result.unwrap_err();
            eprintln!("pressure_protocol_endpoint_phase={phase} later={later:?} error={error:?}");
            assert_eq!(
                error.code,
                if phase % 4 < 2 {
                    "IO_ADMISSION_TIMEOUT"
                } else {
                    "DEADLINE_EXCEEDED"
                }
            );
            let events = f.provider.events();
            assert_eq!(
                &events[calls..],
                &PHASES[..=phase]
                    .iter()
                    .map(|(event, _)| *event)
                    .collect::<Vec<_>>()
            );
            let after = f.storage.maintenance_snapshot().unwrap();
            assert_eq!(
                (
                    after.logical_head,
                    after.durable_delta_watermark,
                    after.freezes_total,
                    after.compactions_total
                ),
                (CommitSeq(9), CommitSeq(8), 8, u64::from(phase >= 4))
            );
            assert!(!after.prepared_write_pending && after.publication.recovery_required);
            let after_files = f.namespace();
            if phase < 4 {
                for original in namespace {
                    assert!(
                        after_files.contains(&original),
                        "original physical input changed before merge publication"
                    );
                }
            }
            f.history(9, None);
            backup(captured);
            drop(held);
            f.reopen(None, true);
        }
    }
}
