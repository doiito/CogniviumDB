use super::*;
use cognivium_retention_control_api::RetentionCatchUpRequest;
use std::time::Duration;
mod boundaries;

fn request() -> RetentionCatchUpRequest {
    RetentionCatchUpRequest {
        generation: 1,
        limits: Default::default(),
    }
}

fn prepare(f: &Fixture) {
    f.db.register_retention_generation(
        "system",
        "catch-up-register",
        &register(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
    f.db.build_retention_generation(
        "system",
        1,
        "catch-up-build",
        &build(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
}

#[test]
fn no_active_real_ready_reentry_pin_noop_suffix_and_send_release_original_accounts() {
    let _physical = physical();
    fn send<T: Send>() {}
    send::<EncryptedRetentionCaughtUpGeneration<'_>>();
    for empty in [false, true] {
        let f = Fixture::new(empty, None, false);
        prepare(&f);
        let response_memory = f.db.resources.retention_control_memory.clone();
        let retained = f.db.resources.resource_governor.retained_memory().clone();
        let baseline = retained.usage().used;
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        let callbacks = Arc::new(AtomicUsize::new(0));
        let observed = callbacks.clone();
        let weak = Arc::downgrade(&f.db);
        f.provider.set(move |context, generate| {
            if !generate && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8 {
                if let Some(db) = weak.upgrade() {
                    assert!(db.runtime.test_retention_engine_available());
                    db.ready().unwrap();
                    assert!(matches!(db.catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded()),
                        Err(Error::Backpressure { code, .. }) if code == "RETENTION_OPERATION_BUSY"));
                    let denied = db.build_retention_generation("system", 1, "competing-build", &build(), &scope(), Deadline::unbounded()).unwrap_err();
                    assert!(matches!(denied.error(), Error::Backpressure {code, ..} if code == "RETENTION_OPERATION_BUSY"));
                }
                observed.fetch_add(1, Ordering::Relaxed);
            }
        });
        let caught = f
            .db
            .catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .unwrap();
        let first = caught.response().unwrap();
        assert_eq!(first.state, RetentionLifecycleState::Ready);
        assert_eq!(first.observed_head, f.head + 2);
        assert!(first.full_artifact && first.checked_bytes > 0 && first.device_read_bytes > 0);
        assert_eq!(first.device_write_bytes, 0);
        let caught = caught.advance().unwrap();
        assert_eq!(
            caught.response().unwrap(),
            first,
            "same head performs no extra work"
        );
        assert_eq!(f.db.commit_seq().unwrap(), first.observed_head);
        assert!(f.db.runtime.retention_status_for_test().unwrap().is_none());
        assert!(response_memory.usage().used > 0 && retained.usage().used > baseline);
        drop(caught);
        assert_eq!(response_memory.usage().used, 0);
        assert_eq!(retained.usage().used, baseline);
        assert!(callbacks.load(Ordering::Relaxed) > 0);
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        f.provider.set(|_, _| {});
        let caught = f
            .db
            .catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .unwrap();
        let before = caught.response().unwrap();
        f.db.ingest("tenant", "while-catching-up", crate::engine::tests::input())
            .unwrap();
        let caught = caught.advance().unwrap();
        let after = caught.response().unwrap();
        assert_eq!(after.observed_head, before.observed_head + 1);
        assert_eq!(after.examined_commits, before.examined_commits + 1);
        assert!(after.logical_io_bytes > before.logical_io_bytes);
        assert!(caught.refresh_active().is_err());
        assert_eq!(response_memory.usage().used, 0);
        f.reopen(after.observed_head);
    }
}

#[test]
fn no_active_caps_deadline_denial_and_real_provider_unwind_are_consuming_and_retryable() {
    let _physical = physical();
    let f = Fixture::new(true, None, false);
    prepare(&f);
    let memory = f.db.resources.retention_control_memory.clone();
    let retained = f.db.resources.resource_governor.retained_memory().clone();
    let baseline = retained.usage().used;
    let outputs = f.provider.outputs.load(Ordering::Relaxed);
    assert!(matches!(
        f.db.catch_up_retention_generation("tenant", &request(), &scope(), Deadline::unbounded()),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        f.db.catch_up_retention_generation(
            "system",
            &request(),
            &scope(),
            Deadline::after(Duration::ZERO)
        ),
        Err(Error::DeadlineExceeded)
    ));
    for field in 0..5 {
        let mut short = request();
        match field {
            0 => short.limits.maximum_tail_commits = 1,
            1 => short.limits.maximum_candidates = 1,
            2 => short.limits.maximum_logical_io_bytes = 1,
            3 => short.limits.maximum_device_io_bytes = 1,
            _ => short.limits.maximum_metadata_operations = 1,
        }
        assert!(
            f.db.catch_up_retention_generation("system", &short, &scope(), Deadline::unbounded())
                .is_err(),
            "field {field}"
        );
        assert_eq!(memory.usage().used, 0);
        assert_eq!(retained.usage().used, baseline);
        f.db.ready().unwrap();
    }
    let held = retained.reserve(retained.available_bytes()).unwrap();
    assert!(
        f.db.catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .is_err()
    );
    drop(held);
    f.provider.deny_index_decrypt.store(true, Ordering::Relaxed);
    assert!(
        f.db.catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .is_err()
    );
    f.provider
        .deny_index_decrypt
        .store(false, Ordering::Relaxed);
    f.provider.set(|context, generate| {
        if !generate && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8 {
            panic!("actual encrypted candidate provider unwind");
        }
    });
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.db.catch_up_retention_generation(
                "system",
                &request(),
                &scope(),
                Deadline::unbounded(),
            )
        }))
        .is_err()
    );
    f.provider.set(|_, _| {});
    assert_eq!(memory.usage().used, 0);
    assert_eq!(retained.usage().used, baseline);
    f.db.ready().unwrap();
    let caught =
        f.db.catch_up_retention_generation("system", &request(), &scope(), Deadline::unbounded())
            .unwrap();
    drop(caught);
    assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
    assert_eq!(retained.usage().used, baseline);
    let head = f.head + 2;
    f.reopen(head);
}
