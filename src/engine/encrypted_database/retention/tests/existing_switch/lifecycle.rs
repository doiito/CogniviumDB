use super::*;

#[test]
fn actual_wrong_lifecycle_refuses_before_artifact_key_or_io_and_correct_kind_retries() {
    let _physical = physical();
    for correct_rollback in [false, true] {
        let f = scenario(correct_rollback, false);
        let req = scenario_request(correct_rollback);
        let head = f.db.commit_seq().unwrap();
        let io = f.db.resources.resource_governor.device_io();
        let before = io.snapshot().unwrap();
        let keys = Arc::new(AtomicUsize::new(0));
        let observed = keys.clone();
        f.provider.set(move |context, generate| {
            if !generate && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8 {
                observed.fetch_add(1, Ordering::Relaxed);
            }
        });
        let result = switch(&f, "existing-lifecycle", req, !correct_rollback);
        assert!(result.is_err(), "{result:?}");
        assert_eq!(
            keys.load(Ordering::Relaxed),
            0,
            "wrong lifecycle must refuse before artifact key callbacks"
        );
        assert_eq!(
            io.snapshot().unwrap(),
            before,
            "wrong lifecycle must refuse before device IO"
        );
        f.provider.set(|_, _| {});
        f.db.ready().unwrap();
        assert_eq!(f.db.commit_seq().unwrap(), head);
        assert!(
            f.db.runtime
                .test_retention_original_runtime()
                .unwrap()
                .unwrap()
                .test_switch_slot()
                .is_none()
        );
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        drop(switch(&f, "existing-lifecycle", req, correct_rollback).unwrap());
        reopen_scenario(f, head + 1, "existing-lifecycle", correct_rollback);
    }
}
