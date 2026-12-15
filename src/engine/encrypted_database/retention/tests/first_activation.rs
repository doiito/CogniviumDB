//! Actual encrypted WAL/Storage/Catalog/Source/provider installation, no phase substitution.
use super::*;
use crate::engine::authority::AuthorityRepository;
use cognivium_retention_control_api::RetentionSwitchRequest;
use std::time::Duration;
mod boundaries;

fn request() -> RetentionSwitchRequest {
    RetentionSwitchRequest {
        generation: 1,
        expected_active: None,
        limits: Default::default(),
    }
}
pub(super) fn prepare(f: &Fixture) {
    f.db.register_retention_generation(
        "system",
        "first-register",
        &register(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
    f.db.build_retention_generation(
        "system",
        1,
        "first-ready",
        &build(),
        &scope(),
        Deadline::unbounded(),
    )
    .unwrap();
}
pub(super) fn activate(
    f: &Fixture,
    key: &str,
    authorization: Option<&dyn crate::QueryIdentityVerifier>,
) -> Result<RetentionWriteReceipt> {
    activate_until(f, key, authorization, Deadline::unbounded())
}
fn activate_until(
    f: &Fixture,
    key: &str,
    authorization: Option<&dyn crate::QueryIdentityVerifier>,
    caller: Deadline,
) -> Result<RetentionWriteReceipt> {
    let fee =
        f.db.resources
            .retention_control_memory
            .reserve(1024)
            .unwrap();
    f.db.runtime.activate_first_retention_generation(
        key,
        request(),
        &scope(),
        caller,
        fee,
        authorization,
    )
}
fn reopen_active(f: Fixture, head: u64) {
    reopen_active_key(f, head, "first-activate")
}
fn reopen_active_key(f: Fixture, head: u64, key: &str) {
    drop(f.db);
    let db = EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap();
    db.ready().unwrap();
    assert_eq!(db.commit_seq().unwrap(), head);
    assert!(db.runtime.retention_status_for_test().unwrap().is_some());
    let fee = db.resources.retention_control_memory.reserve(1024).unwrap();
    let replay = db
        .runtime
        .activate_first_retention_generation(
            key,
            request(),
            &scope(),
            Deadline::unbounded(),
            fee,
            None,
        )
        .unwrap();
    assert!(replay.view().idempotent_replay);
}

#[test]
fn actual_first_activation_empty_and_nonempty_preserves_artifact_old_reader_write_replay_and_reopen()
 {
    let _physical = physical();
    for empty in [true, false] {
        let f = Fixture::new(empty, None, false);
        prepare(&f);
        let before = f.db.commit_seq().unwrap();
        let outputs = f.provider.outputs.load(Ordering::Relaxed);
        let source = f.db.runtime.test_storage_owner().unwrap();
        let old = source.capture_authority(before, before).unwrap();
        let old_digest = old.projection_source().unwrap().digest();
        let observed = Arc::new(AtomicUsize::new(0));
        let hit = observed.clone();
        let weak = Arc::downgrade(&f.db);
        let receipt =
            f.db.runtime
                .test_first_activation_tail(
                    Box::new(move |before, after| {
                        assert_eq!(
                            before, after,
                            "actual paid V2/V3 certification performs no extra device IO"
                        );
                        assert!(before.completed_write_bytes > 0);
                        let db = weak.upgrade().unwrap();
                        assert!(db.runtime.test_retention_engine_available());
                        assert!(db.ready().is_err());
                        assert!(db.metrics().unwrap().storage.prepared_write_pending);
                        hit.fetch_add(1, Ordering::Relaxed);
                    }),
                    || activate(&f, "first-activate", None),
                )
                .unwrap();
        assert_eq!(observed.load(Ordering::Relaxed), 1);
        assert_eq!(receipt.view().state, RetentionLifecycleState::Active);
        assert_eq!(receipt.view().commit_seq, before + 1);
        assert!(!receipt.view().idempotent_replay);
        assert_eq!(old.projection_source().unwrap().digest(), old_digest);
        assert_eq!(f.provider.outputs.load(Ordering::Relaxed), outputs);
        assert!(
            activate(&f, "first-activate", None)
                .unwrap()
                .view()
                .idempotent_replay
        );
        assert!(activate(&f, "second-first-must-refuse", None).is_err());
        f.db.ready().unwrap();
        let record = f.db.runtime.test_integration_record(before + 1).unwrap();
        assert_eq!(record.audit.subject, scope().subject());
        assert_eq!(record.format_version, 1);
        assert_eq!(
            record.request_digest.as_deref(),
            Some(
                crate::engine::retention_control::write::switch_digest(&scope(), request(), false)
                    .as_str()
            )
        );
        let written =
            f.db.ingest(
                "tenant",
                "after-first-active",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert_eq!(written.commit_seq, before + 2);
        assert!(
            f.db.ingest(
                "tenant",
                "after-first-active",
                crate::engine::tests::input()
            )
            .unwrap()
            .idempotent_replay
        );
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        drop((old, source, receipt));
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        reopen_active(f, before + 2);
    }
}

#[derive(Debug)]
struct RefuseFinal {
    calls: AtomicUsize,
}
impl crate::QueryIdentityVerifier for RefuseFinal {
    fn verify(&self, _: Deadline) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 1 {
            return Err(Error::Forbidden);
        }
        Ok(())
    }
}

#[test]
fn actual_first_activation_final_auth_and_foreign_original_account_refuse_before_wal_then_same_key_retries()
 {
    let _physical = physical();
    for foreign in [false, true] {
        let f = Fixture::new(true, None, false);
        prepare(&f);
        let before = f.db.commit_seq().unwrap();
        let account = f.db.runtime.test_retention_transaction_memory().unwrap();
        let authorization = RefuseFinal {
            calls: AtomicUsize::new(0),
        };
        if foreign {
            let other = cognivium_common::SharedMemoryBudget::new(account.usage().limit);
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let weak = Arc::downgrade(&f.db);
            f.provider.set(move |context, generate| {
                if !generate
                    && context[64] == cognivium_envelope_crypto::ObjectKind::Index as u8
                    && !fired.swap(true, Ordering::Relaxed)
                {
                    weak.upgrade()
                        .unwrap()
                        .runtime
                        .test_replace_retention_transaction_memory(other.clone())
                        .unwrap();
                }
            });
        }
        let result = activate(
            &f,
            "first-activate",
            (!foreign).then_some(&authorization as &dyn crate::QueryIdentityVerifier),
        );
        assert!(result.is_err());
        if !foreign {
            assert_eq!(authorization.calls.load(Ordering::Relaxed), 2);
        }
        f.provider.set(|_, _| {});
        f.db.runtime
            .test_replace_retention_transaction_memory(account.clone())
            .unwrap();
        assert_eq!(f.db.commit_seq().unwrap(), before);
        f.db.ready().unwrap();
        assert_eq!(account.usage().used, 0);
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        assert_eq!(
            activate(&f, "first-activate", None)
                .unwrap()
                .view()
                .commit_seq,
            before + 1
        );
        reopen_active(f, before + 1);
    }
}

#[test]
fn actual_first_activation_paid_tail_after_original_five_seconds_has_no_extra_io_and_same_key_replays()
 {
    let _physical = physical();
    let f = Fixture::new(false, None, false);
    prepare(&f);
    assert_eq!(request().limits.deadline_ms, 30_000);
    let caller = Deadline::after(Duration::from_secs(5));
    let before = f.db.commit_seq().unwrap();
    let durable = Arc::new(AtomicUsize::new(0));
    let hit = durable.clone();
    let scope =
        f.db.runtime
            .test_retention_durable_scope(Arc::new(move |deadline| {
                assert_eq!(
                    deadline, caller,
                    "the exact original caller endpoint is never renewed"
                );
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
        || activate_until(&f, "first-activate", None, caller),
    );
    assert!(
        matches!(result,Err(Error::Backpressure {ref code,..}) if code=="IO_OPERATION_DEADLINE"),
        "{result:?}"
    );
    drop(scope);
    assert_eq!(durable.load(Ordering::Relaxed), 1);
    assert_eq!(checked.load(Ordering::Relaxed), 1);
    f.db.ready().unwrap();
    assert_eq!(f.db.commit_seq().unwrap(), before + 1);
    assert!(
        activate(&f, "first-activate", None)
            .unwrap()
            .view()
            .idempotent_replay
    );
    assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
    reopen_active(f, before + 1);
}

#[cfg(feature = "fault-injection")]
#[test]
fn actual_first_activation_wal_errors_unwind_and_certified_tail_unwind_fence_old_replay_until_reopen()
 {
    let _physical = physical();
    use cognivium_wal::{FaultAction, FaultPoint};
    for mode in 0..9 {
        let f = Fixture::new(true, None, false);
        f.db.ingest("tenant", "old-before-first", crate::engine::tests::input())
            .unwrap();
        prepare(&f);
        let before = f.db.commit_seq().unwrap();
        let hooks = f.db.runtime.test_retention_wal_faults().unwrap();
        if mode < 8 {
            let point = [
                FaultPoint::V4RecordWritten,
                FaultPoint::V4RecordFileSynced,
                FaultPoint::V4WitnessFrameSynced,
                FaultPoint::V4RecordBeforeInstall,
            ][mode / 2];
            hooks
                .arm(
                    point,
                    1,
                    if mode % 2 == 0 {
                        FaultAction::Error
                    } else {
                        FaultAction::Panic
                    },
                )
                .unwrap();
        }
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if mode == 8 {
                f.db.runtime.test_first_activation_tail(
                    Box::new(|_, _| panic!("after actual Source certification")),
                    || activate(&f, "first-activate", None),
                )
            } else {
                activate(&f, "first-activate", None)
            }
        }));
        if mode == 8 || mode % 2 == 1 {
            assert!(failed.is_err());
        } else {
            assert!(matches!(
                failed.unwrap(),
                Err(Error::RecoveryRequired { .. })
            ));
        }
        if mode < 8 {
            assert!(hooks.was_triggered());
        }
        assert!(matches!(f.db.ready(), Err(Error::RecoveryRequired { .. })));
        assert!(matches!(
            f.db.ingest("tenant", "old-before-first", crate::engine::tests::input()),
            Err(Error::RecoveryRequired { .. })
        ));
        assert_eq!(f.db.resources.retention_control_memory.usage().used, 0);
        reopen_active(f, before + 1);
    }
}
