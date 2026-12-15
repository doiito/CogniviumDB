use super::*;
use cognivium_common::MemoryReservation;
use cognivium_resource_governor::DeviceIoOperationLimits;

fn call(
    f: &Fixture,
    key: &str,
    request: RetentionSwitchRequest,
    scope: &RetentionManageScope,
    caller: Deadline,
    fee: Option<MemoryReservation>,
) -> Result<RetentionWriteReceipt> {
    let fee = fee.unwrap_or_else(|| {
        f.db.resources
            .retention_control_memory
            .reserve(1024)
            .unwrap()
    });
    f.db.runtime
        .activate_first_retention_generation(key, request, scope, caller, fee, None)
}

#[test]
fn actual_original_readonly_parent_pressure_caps_scope_and_digest_refusals_preserve_head_io_and_retry()
 {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    prepare(&f);
    let before = f.db.commit_seq().unwrap();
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
        "first-activate",
        request(),
        &scope(),
        Deadline::unbounded(),
        Some(fee),
    );
    assert!(
        matches!(refused,Err(Error::Backpressure {ref code,..}) if code=="MEMORY_BUDGET_EXCEEDED"),
        "{refused:?}"
    );
    drop(full);
    assert_eq!(parent.usage().used, baseline);
    assert_eq!(io.snapshot().unwrap(), prior);
    f.db.ready().unwrap();

    let outer = io
        .observe_scoped_read_operation(
            &f.db.resources.retention_control_memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: request().limits.maximum_device_io_bytes,
                maximum_metadata_operations: request().limits.maximum_metadata_operations,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    let result = crate::engine::retention_runtime::run_operation(&outer, || {
        call(
            &f,
            "first-activate",
            request(),
            &scope(),
            Deadline::unbounded(),
            None,
        )
    });
    assert!(matches!(result, Err(Error::Forbidden)), "{result:?}");
    assert_eq!(outer.receipt().unwrap().admitted_data_bytes, 0);
    assert_eq!(outer.receipt().unwrap().metadata_operations, 0);
    assert_eq!(io.snapshot().unwrap(), prior);
    drop(outer);
    f.db.ready().unwrap();
    assert_eq!(f.db.commit_seq().unwrap(), before);

    let mut limited = request();
    limited.limits.maximum_device_io_bytes = 1;
    assert!(
        matches!(call(&f,"first-activate",limited,&scope(),Deadline::unbounded(),None),
        Err(Error::Backpressure {ref code,..}) if code=="RETENTION_CATCH_UP_LIMIT")
    );
    assert!(matches!(
        call(
            &f,
            "first-activate",
            request(),
            &scope(),
            Deadline::after(Duration::ZERO),
            None
        ),
        Err(Error::DeadlineExceeded)
    ));
    let mut some = request();
    some.expected_active = Some(1);
    assert!(
        call(
            &f,
            "first-activate",
            some,
            &scope(),
            Deadline::unbounded(),
            None
        )
        .is_err()
    );
    assert_eq!(io.snapshot().unwrap(), prior);
    assert_eq!(f.db.commit_seq().unwrap(), before);
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);

    let active = activate(&f, "first-activate", None).unwrap();
    assert_eq!(active.view().commit_seq, before + 1);
    drop(active);
    let prior = io.snapshot().unwrap();
    let foreign = RetentionManageScope::new("foreign-scope", 7, [5; 32]).unwrap();
    assert!(
        call(
            &f,
            "first-activate",
            request(),
            &foreign,
            Deadline::unbounded(),
            None
        )
        .is_err()
    );
    let mut changed = request();
    changed.limits.maximum_tail_commits -= 1;
    assert!(
        call(
            &f,
            "first-activate",
            changed,
            &scope(),
            Deadline::unbounded(),
            None
        )
        .is_err()
    );
    assert!(
        call(
            &f,
            " first-activate",
            request(),
            &scope(),
            Deadline::unbounded(),
            None
        )
        .is_err()
    );
    assert_eq!(io.snapshot().unwrap(), prior);
    assert!(
        activate(&f, "first-activate", None)
            .unwrap()
            .view()
            .idempotent_replay
    );
    f.db.ready().unwrap();
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    reopen_active(f, before + 1);
}

#[test]
fn actual_artifact_key_callback_claims_same_key_and_final_admission_refuses_before_duplicate_wal() {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    prepare(&f);
    let before = f.db.commit_seq().unwrap();
    let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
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
                    "first-activate",
                    &register(),
                    &scope(),
                    Deadline::unbounded(),
                )
                .unwrap();
            assert_eq!(registered.view().generation, 2);
            assert_eq!(registered.view().commit_seq, before + 1);
            observed.fetch_add(1, Ordering::Relaxed);
        }
    });
    let result = activate(&f, "first-activate", None);
    assert_eq!(
        completed.load(Ordering::Relaxed),
        1,
        "the original ordinary commit must actually finish"
    );
    assert!(matches!(result, Err(Error::Conflict(_))), "{result:?}");
    f.provider.set(|_, _| {});
    f.db.ready().unwrap();
    assert_eq!(
        f.db.commit_seq().unwrap(),
        before + 1,
        "the refused activation must not append"
    );
    let registered =
        f.db.register_retention_generation(
            "system",
            "first-activate",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap();
    assert!(registered.view().idempotent_replay);
    assert_eq!(registered.view().generation, 2);
    drop(registered);
    assert_eq!(
        activate(&f, "raced-fresh-activation", None)
            .unwrap()
            .view()
            .commit_seq,
        before + 2
    );
    assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
    assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
    reopen_active_key(f, before + 2, "raced-fresh-activation");
}
