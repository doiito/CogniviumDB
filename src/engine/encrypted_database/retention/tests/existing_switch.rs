//! Actual two-generation encrypted activation/rollback; no synthetic WAL/slot.
use super::*;
use crate::engine::authority::AuthorityRepository;
use cognivium_common::ResourceBudget;
use cognivium_retention_control_api::RetentionSwitchRequest;
use std::sync::Mutex;
use std::time::Duration;
mod boundaries;
#[cfg(feature = "fault-injection")]
mod faults;
mod lifecycle;

fn request(generation: u64, previous: u64) -> RetentionSwitchRequest {
    RetentionSwitchRequest {
        generation,
        expected_active: Some(previous),
        limits: Default::default(),
    }
}
fn switch(
    f: &Fixture,
    key: &str,
    request: RetentionSwitchRequest,
    rollback: bool,
) -> Result<RetentionWriteReceipt> {
    let fee =
        f.db.resources
            .retention_control_memory
            .reserve(1024)
            .unwrap();
    f.db.runtime.switch_existing_retention_generation(
        key,
        request,
        rollback,
        &scope(),
        Deadline::unbounded(),
        fee,
        None,
    )
}
fn prepare(f: &Fixture) {
    first_activation::prepare(f);
    drop(first_activation::activate(f, "first-activate", None).unwrap());
    f.db.register_retention_generation(
        "system",
        "second-register",
        &register(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
    f.db.build_retention_generation(
        "system",
        2,
        "second-ready",
        &build(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
}

fn scenario(rollback: bool, empty: bool) -> Fixture {
    let f = Fixture::new(empty, None, false);
    prepare(&f);
    if rollback {
        drop(switch(&f, "second-activate", request(2, 1), false).unwrap());
    }
    f
}
fn scenario_request(rollback: bool) -> RetentionSwitchRequest {
    if rollback {
        request(1, 2)
    } else {
        request(2, 1)
    }
}
fn reopen_scenario(f: Fixture, head: u64, key: &str, rollback: bool) {
    drop(f.db);
    let db = EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap();
    db.ready().unwrap();
    assert_eq!(db.commit_seq().unwrap(), head);
    assert_eq!(
        db.runtime
            .retention_status_for_test()
            .unwrap()
            .unwrap()
            .generation,
        Some(scenario_request(rollback).generation)
    );
    let fee = db.resources.retention_control_memory.reserve(1024).unwrap();
    assert!(
        db.runtime
            .switch_existing_retention_generation(
                key,
                scenario_request(rollback),
                rollback,
                &scope(),
                Deadline::unbounded(),
                fee,
                None
            )
            .unwrap()
            .view()
            .idempotent_replay
    );
}
fn verify_old(provider: &dyn cognivium_retention_api::delta::RetentionMutableProvider) {
    let mut budget = ResourceBudget::new(
        1_000_000,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    );
    provider.verify(&mut budget).unwrap();
}

#[test]
fn actual_two_generations_keep_original_slot_until_certified_install_then_rollback_write_replay_and_reopen()
 {
    let _physical = physical();
    for empty in [true, false] {
        let f = Fixture::new(empty, None, false);
        prepare(&f);
        let original =
            f.db.runtime
                .test_retention_original_runtime()
                .unwrap()
                .unwrap();
        let head = f.db.commit_seq().unwrap();
        let first = original
            .active_provider_at(cognivium_types::CommitSeq(head))
            .unwrap();
        let source = f.db.runtime.test_storage_owner().unwrap();
        let reader = source.capture_authority(head, head).unwrap();
        let reader_digest = reader.projection_source().unwrap().digest();
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        let actual_slot = Arc::new(Mutex::new(None));
        let retained = actual_slot.clone();
        let at_durable = original.clone();
        let weak = Arc::downgrade(&f.db);
        let guard =
            f.db.runtime
                .test_retention_durable_scope(Arc::new(move |_| {
                    let db = weak.upgrade().unwrap();
                    assert!(db.runtime.test_retention_engine_available());
                    assert!(db.ready().is_err());
                    let slot = at_durable
                        .test_switch_slot()
                        .expect("actual old slot must survive WAL");
                    assert!(
                        slot.1,
                        "only actual producer receipt marks this slot durable"
                    );
                    *retained.lock().unwrap() = Some(slot);
                }));
        let at_certified = original.clone();
        let retained = actual_slot.clone();
        let receipt =
            f.db.runtime
                .test_first_activation_tail(
                    Box::new(move |before, after| {
                        assert_eq!(
                            before, after,
                            "paid actual Source certification adds no device IO"
                        );
                        assert!(before.completed_write_bytes > 0);
                        assert_eq!(at_certified.test_switch_slot(), *retained.lock().unwrap());
                        assert!(at_certified.test_switch_slot().unwrap().1);
                    }),
                    || switch(&f, "second-activate", request(2, 1), false),
                )
                .unwrap();
        drop(guard);
        assert_eq!(receipt.view().commit_seq, head + 1);
        assert_eq!(receipt.view().state, RetentionLifecycleState::Active);
        drop(receipt);
        assert!(original.test_switch_slot().is_none());
        assert!(Arc::ptr_eq(
            &original,
            &f.db
                .runtime
                .test_retention_original_runtime()
                .unwrap()
                .unwrap()
        ));
        assert_eq!(original.snapshot().unwrap().generation, Some(2));
        assert_eq!(reader.projection_source().unwrap().digest(), reader_digest);
        assert_eq!(first.watermark().delta_seq.0, head);
        verify_old(first.as_ref());
        assert!(
            switch(&f, "second-activate", request(2, 1), false)
                .unwrap()
                .view()
                .idempotent_replay
        );
        let record = f.db.runtime.test_integration_record(head + 1).unwrap();
        assert_eq!(record.audit.subject, scope().subject());
        assert_eq!(record.audit.action, "retention.generation.activate");
        assert_eq!(
            record.request_digest.as_deref(),
            Some(
                crate::engine::retention_control::write::switch_digest(
                    &scope(),
                    request(2, 1),
                    false
                )
                .as_str()
            )
        );
        f.db.ingest("tenant", "after-second", crate::engine::tests::input())
            .unwrap();
        let second = original
            .active_provider_at(cognivium_types::CommitSeq(head + 2))
            .unwrap();
        let rolled = switch(&f, "rollback-first", request(1, 2), true).unwrap();
        assert_eq!(rolled.view().commit_seq, head + 3);
        drop(rolled);
        assert!(original.test_switch_slot().is_none());
        assert_eq!(original.snapshot().unwrap().generation, Some(1));
        assert_eq!(second.watermark().delta_seq.0, head + 2);
        verify_old(second.as_ref());
        let record = f.db.runtime.test_integration_record(head + 3).unwrap();
        assert_eq!(record.audit.action, "retention.generation.rollback");
        assert_eq!(
            record.outbox.unwrap().event_type,
            "retention.generation.rolled_back"
        );
        assert_eq!(
            f.provider.outputs.load(Ordering::Relaxed),
            outputs,
            "no new artifact key or rebuild during switches"
        );
        let written =
            f.db.ingest("tenant", "after-rollback", crate::engine::tests::input())
                .unwrap();
        assert_eq!(written.commit_seq, head + 4);
        assert!(
            f.db.ingest("tenant", "after-rollback", crate::engine::tests::input())
                .unwrap()
                .idempotent_replay
        );
        assert!(
            switch(&f, "rollback-first", request(1, 2), true)
                .unwrap()
                .view()
                .idempotent_replay
        );
        assert!(
            switch(&f, "second-activate", request(2, 1), false)
                .unwrap()
                .view()
                .idempotent_replay
        );
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        drop((second, first, original, reader, source, written));
        drop(f.db);
        let db = EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap();
        db.ready().unwrap();
        assert_eq!(db.commit_seq().unwrap(), head + 4);
        assert_eq!(
            db.runtime
                .retention_status_for_test()
                .unwrap()
                .unwrap()
                .generation,
            Some(1)
        );
        for (key, req, rollback) in [
            ("second-activate", request(2, 1), false),
            ("rollback-first", request(1, 2), true),
        ] {
            let fee = db.resources.retention_control_memory.reserve(1024).unwrap();
            assert!(
                db.runtime
                    .switch_existing_retention_generation(
                        key,
                        req,
                        rollback,
                        &scope(),
                        Deadline::unbounded(),
                        fee,
                        None
                    )
                    .unwrap()
                    .view()
                    .idempotent_replay
            );
        }
    }
}
