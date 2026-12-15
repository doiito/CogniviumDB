use super::*;
use cognivium_common::MemoryReservation;
use cognivium_resource_governor::DeviceIoOperationLimits;
use std::sync::atomic::AtomicBool;

#[allow(clippy::too_many_arguments)]
fn call(
    f: &Fixture,
    key: &str,
    req: RetentionSwitchRequest,
    rollback: bool,
    scope: &RetentionManageScope,
    caller: Deadline,
    fee: Option<MemoryReservation>,
    authorization: Option<&dyn crate::QueryIdentityVerifier>,
) -> Result<RetentionWriteReceipt> {
    let fee = fee.unwrap_or_else(|| {
        f.db.resources
            .retention_control_memory
            .reserve(1024)
            .unwrap()
    });
    f.db.runtime.switch_existing_retention_generation(
        key,
        req,
        rollback,
        scope,
        caller,
        fee,
        authorization,
    )
}

#[derive(Debug, Default)]
struct RefuseFinal(AtomicUsize);
impl crate::QueryIdentityVerifier for RefuseFinal {
    fn verify(&self, _: Deadline) -> Result<()> {
        if self.0.fetch_add(1, Ordering::Relaxed) == 1 {
            Err(Error::Forbidden)
        } else {
            Ok(())
        }
    }
}

#[test]
fn actual_some_and_rollback_final_auth_and_foreign_original_account_cancel_slot_refund_then_retry()
{
    let _physical = physical();
    for rollback in [false, true] {
        for foreign in [false, true] {
            let f = scenario(rollback, true);
            let before = f.db.commit_seq().unwrap();
            let original =
                f.db.runtime
                    .test_retention_original_runtime()
                    .unwrap()
                    .unwrap();
            let account = f.db.runtime.test_retention_transaction_memory().unwrap();
            let auth = RefuseFinal::default();
            if foreign {
                let other = cognivium_common::SharedMemoryBudget::new(account.usage().limit);
                let once = Arc::new(AtomicBool::new(false));
                let weak = Arc::downgrade(&f.db);
                f.provider.set(move |context, generate| {
                    if !generate
                        && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8
                        && !once.swap(true, Ordering::Relaxed)
                    {
                        weak.upgrade()
                            .unwrap()
                            .runtime
                            .test_replace_retention_transaction_memory(other.clone())
                            .unwrap();
                    }
                });
            }
            let result = call(
                &f,
                "existing-negative",
                scenario_request(rollback),
                rollback,
                &scope(),
                Deadline::unbounded(),
                None,
                (!foreign).then_some(&auth as &dyn crate::QueryIdentityVerifier),
            );
            assert!(result.is_err(), "{result:?}");
            if !foreign {
                assert!(matches!(result, Err(Error::Forbidden)));
                assert_eq!(auth.0.load(Ordering::Relaxed), 2);
            }
            f.provider.set(|_, _| {});
            f.db.runtime
                .test_replace_retention_transaction_memory(account.clone())
                .unwrap();
            f.db.ready().unwrap();
            assert_eq!(f.db.commit_seq().unwrap(), before);
            assert!(original.test_switch_slot().is_none());
            assert_eq!(account.usage().used, 0);
            assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
            assert_eq!(
                switch(
                    &f,
                    "existing-negative",
                    scenario_request(rollback),
                    rollback
                )
                .unwrap()
                .view()
                .commit_seq,
                before + 1
            );
            drop(original);
            reopen_scenario(f, before + 1, "existing-negative", rollback);
        }
    }
}

#[test]
fn actual_some_and_rollback_original_pressure_readonly_caps_cas_scope_and_digest_preserve_head_and_retry()
 {
    let _physical = physical();
    for rollback in [false, true] {
        let f = scenario(rollback, false);
        let before = f.db.commit_seq().unwrap();
        let req = scenario_request(rollback);
        let original =
            f.db.runtime
                .test_retention_original_runtime()
                .unwrap()
                .unwrap();
        let io = f.db.resources.resource_governor.device_io();
        let prior = io.snapshot().unwrap();
        let parent = f.db.resources.resource_governor.retained_memory();
        let baseline = parent.usage().used;
        let fee =
            f.db.resources
                .retention_control_memory
                .reserve(1024)
                .unwrap();
        let full = parent
            .reserve(parent.usage().limit - parent.usage().used)
            .unwrap();
        let refused = call(
            &f,
            "existing-policy",
            req,
            rollback,
            &scope(),
            Deadline::unbounded(),
            Some(fee),
            None,
        );
        assert!(
            matches!(refused, Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"),
            "{refused:?}"
        );
        drop(full);
        assert_eq!(parent.usage().used, baseline);
        assert_eq!(io.snapshot().unwrap(), prior);
        let outer = io
            .observe_scoped_read_operation(
                &f.db.resources.retention_control_memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: req.limits.maximum_device_io_bytes,
                    maximum_metadata_operations: req.limits.maximum_metadata_operations,
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let refused = crate::engine::retention_runtime::run_operation(&outer, || {
            switch(&f, "existing-policy", req, rollback)
        });
        assert!(matches!(refused, Err(Error::Forbidden)), "{refused:?}");
        assert_eq!(outer.receipt().unwrap().admitted_data_bytes, 0);
        assert_eq!(outer.receipt().unwrap().metadata_operations, 0);
        drop(outer);
        let mut limited = req;
        limited.limits.maximum_device_io_bytes = 1;
        assert!(
            matches!(switch(&f, "existing-policy", limited, rollback), Err(Error::Backpressure { ref code, .. }) if code == "RETENTION_CATCH_UP_LIMIT")
        );
        assert!(matches!(
            call(
                &f,
                "existing-policy",
                req,
                rollback,
                &scope(),
                Deadline::after(Duration::ZERO),
                None,
                None
            ),
            Err(Error::DeadlineExceeded)
        ));
        let mut wrong = req;
        wrong.expected_active = None;
        assert!(switch(&f, "existing-policy", wrong, rollback).is_err());
        wrong.expected_active = Some(99);
        assert!(switch(&f, "existing-policy", wrong, rollback).is_err());
        assert_eq!(io.snapshot().unwrap(), prior);
        assert_eq!(f.db.commit_seq().unwrap(), before);
        assert!(original.test_switch_slot().is_none());
        f.db.ready().unwrap();
        drop(switch(&f, "existing-policy", req, rollback).unwrap());
        let prior = io.snapshot().unwrap();
        let foreign = RetentionManageScope::new("foreign-scope", 7, [5; 32]).unwrap();
        assert!(
            call(
                &f,
                "existing-policy",
                req,
                rollback,
                &foreign,
                Deadline::unbounded(),
                None,
                None
            )
            .is_err()
        );
        let mut drift = req;
        drift.limits.maximum_tail_commits -= 1;
        assert!(switch(&f, "existing-policy", drift, rollback).is_err());
        assert!(switch(&f, "existing-policy", req, !rollback).is_err());
        assert_eq!(io.snapshot().unwrap(), prior);
        assert!(
            switch(&f, "existing-policy", req, rollback)
                .unwrap()
                .view()
                .idempotent_replay
        );
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        drop(original);
        reopen_scenario(f, before + 1, "existing-policy", rollback);
    }
}

#[test]
fn actual_some_and_rollback_artifact_callback_key_race_refuses_before_own_wal_and_fresh_key_reopens()
 {
    let _physical = physical();
    for rollback in [false, true] {
        let f = scenario(rollback, false);
        let before = f.db.commit_seq().unwrap();
        let entered = Arc::new(AtomicBool::new(false));
        let completed = Arc::new(AtomicUsize::new(0));
        let observed = completed.clone();
        let weak = Arc::downgrade(&f.db);
        f.provider.set(move |context, generate| {
            if !generate
                && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8
                && !entered.swap(true, Ordering::Relaxed)
            {
                let db = weak.upgrade().unwrap();
                assert!(db.runtime.test_retention_engine_available());
                let registered = db
                    .register_retention_generation(
                        "system",
                        "existing-race",
                        &register(),
                        &scope(),
                        Deadline::unbounded(),
                    )
                    .unwrap();
                assert_eq!(registered.view().generation, 3);
                assert_eq!(registered.view().commit_seq, before + 1);
                observed.fetch_add(1, Ordering::Relaxed);
            }
        });
        let result = switch(&f, "existing-race", scenario_request(rollback), rollback);
        assert_eq!(completed.load(Ordering::Relaxed), 1);
        assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
        f.provider.set(|_, _| {});
        f.db.ready().unwrap();
        assert_eq!(f.db.commit_seq().unwrap(), before + 1);
        assert!(
            f.db.register_retention_generation(
                "system",
                "existing-race",
                &register(),
                &scope(),
                Deadline::unbounded()
            )
            .unwrap()
            .view()
            .idempotent_replay
        );
        drop(switch(&f, "existing-fresh", scenario_request(rollback), rollback).unwrap());
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        reopen_scenario(f, before + 2, "existing-fresh", rollback);
    }
}

#[test]
fn actual_some_and_rollback_original_five_second_paid_tail_has_no_extra_io_releases_slot_and_replays()
 {
    let _physical = physical();
    for rollback in [false, true] {
        let f = scenario(rollback, false);
        let before = f.db.commit_seq().unwrap();
        let req = scenario_request(rollback);
        assert_eq!(req.limits.deadline_ms, 30_000);
        let caller = Deadline::after(Duration::from_secs(5));
        let durable = Arc::new(AtomicUsize::new(0));
        let hit = durable.clone();
        let guard =
            f.db.runtime
                .test_retention_durable_scope(Arc::new(move |deadline| {
                    assert_eq!(deadline, caller);
                    hit.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(deadline.remaining() + Duration::from_millis(1));
                    assert!(deadline.check().is_err());
                }));
        let checked = Arc::new(AtomicUsize::new(0));
        let hit = checked.clone();
        let result = f.db.runtime.test_first_activation_tail(
            Box::new(move |before, after| {
                assert_eq!(before, after);
                hit.fetch_add(1, Ordering::Relaxed);
            }),
            || {
                call(
                    &f,
                    "existing-expired",
                    req,
                    rollback,
                    &scope(),
                    caller,
                    None,
                    None,
                )
            },
        );
        assert!(
            matches!(result, Err(Error::Backpressure {ref code,..}) if code == "IO_OPERATION_DEADLINE"),
            "{result:?}"
        );
        drop(guard);
        assert_eq!(durable.load(Ordering::Relaxed), 1);
        assert_eq!(checked.load(Ordering::Relaxed), 1);
        f.db.ready().unwrap();
        assert_eq!(f.db.commit_seq().unwrap(), before + 1);
        assert!(
            f.db.runtime
                .test_retention_original_runtime()
                .unwrap()
                .unwrap()
                .test_switch_slot()
                .is_none()
        );
        assert!(
            switch(&f, "existing-expired", req, rollback)
                .unwrap()
                .view()
                .idempotent_replay
        );
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        reopen_scenario(f, before + 1, "existing-expired", rollback);
    }
}
