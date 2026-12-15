//! Real public Root health/replay consumers of the visibility primitive.
//! Phase injection is test-only; this does not claim actual durable switch/WAL acceptance.
use super::*;

pub(in crate::engine) fn probe_public_visibility(db: &EncryptedDatabase, phase: u8, head: u64) {
    let expected = if phase == 0 {
        "ENCRYPTED_RETENTION_SWITCH_BUSY"
    } else {
        "ENCRYPTED_RETENTION_SWITCH_PENDING"
    };
    let refused = |error: Error| {
        assert!(
            matches!(error, Error::Backpressure {ref code, ..} if code == expected),
            "{error:?}"
        );
    };
    refused(db.ready().unwrap_err());
    refused(
        db.ingest(
            "tenant",
            "visibility-old-knowledge",
            crate::engine::tests::input(),
        )
        .unwrap_err(),
    );
    refused(
        db.ingest(
            "tenant",
            "visibility-new-knowledge",
            crate::engine::tests::input(),
        )
        .unwrap_err(),
    );
    refused(db.key_dependency_snapshot().unwrap_err());
    refused(
        db.register_retention_generation(
            "system",
            "visibility-registration",
            &register(),
            &scope(),
            Deadline::unbounded(),
        )
        .unwrap_err(),
    );
    let target = tempfile::tempdir().unwrap();
    let output = target.path().join("must-not-exist");
    refused(db.backup(&output).unwrap_err());
    assert!(!output.exists());
    let metrics = db.metrics().unwrap();
    assert!(!metrics.ready);
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (head, head, head)
    );
}

#[test]
fn no_active_public_replay_health_and_backup_observe_original_visibility_and_cancel_or_reopen() {
    let _physical = physical();
    for phase in 0..4 {
        let f = Fixture::new(true, None, false);
        let committed =
            f.db.ingest(
                "tenant",
                "visibility-old-knowledge",
                crate::engine::tests::input(),
            )
            .unwrap();
        let head = committed.commit_seq;
        let memory = f.db.resources.resource_governor.retained_memory().clone();
        let baseline = memory.usage().used;
        assert!(f.db.runtime.retention_status_for_test().unwrap().is_none());
        let actual_phase = phase.min(2);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            f.db.retention_visibility_scope_for_test(actual_phase, || {
                probe_public_visibility(&f.db, actual_phase, head);
                if phase == 3 {
                    panic!("actual public Root visibility callback unwind");
                }
            })
        }));
        if phase == 3 {
            assert!(result.is_err());
        } else {
            result.unwrap().unwrap();
        }
        assert_eq!(
            memory.usage().used,
            baseline,
            "only the permanent prepaid Root owner remains"
        );
        if phase == 0 {
            f.db.ready().unwrap();
            let replay =
                f.db.ingest(
                    "tenant",
                    "visibility-old-knowledge",
                    crate::engine::tests::input(),
                )
                .unwrap();
            assert!(replay.idempotent_replay);
            assert_eq!(replay.trace_id, committed.trace_id);
        } else {
            assert!(
                matches!(f.db.ready(), Err(Error::RecoveryRequired {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_FENCED")
            );
            assert!(
                matches!(f.db.ingest("tenant", "visibility-old-knowledge", crate::engine::tests::input()), Err(Error::RecoveryRequired {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_FENCED")
            );
        }
        drop(f.db);
        let reopened = EncryptedDatabase::open(f.config, f.runtime).unwrap();
        reopened.ready().unwrap();
        assert_eq!(
            reopened.commit_seq().unwrap(),
            head,
            "primitive injection writes no WAL"
        );
        let replay = reopened
            .ingest(
                "tenant",
                "visibility-old-knowledge",
                crate::engine::tests::input(),
            )
            .unwrap();
        assert!(replay.idempotent_replay);
        assert_eq!(replay.trace_id, committed.trace_id);
        assert_eq!(
            reopened
                .ingest(
                    "tenant",
                    "after-visibility-reopen",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            head + 1
        );
    }
}
