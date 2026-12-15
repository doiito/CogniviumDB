//! Real restored Active owner remains bound while the Root visibility primitive is observed.
use super::*;

#[test]
fn some_active_public_consumers_cancel_or_fence_the_root_and_authenticated_reopen_keeps_actual_history()
 {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for phase in 0..4 {
        let f = seed(true, 0);
        let (db, config, resources) = public(&f);
        let committed = db
            .ingest(
                "tenant",
                "visibility-old-knowledge",
                crate::engine::tests::input(),
            )
            .unwrap();
        let head = committed.commit_seq;
        let actual_phase = phase.min(2);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.retention_visibility_scope_for_test(actual_phase, || {
                crate::engine::encrypted_database::retention_visibility_public_probe_for_test(
                    &db,
                    actual_phase,
                    head,
                );
                if phase == 3 {
                    panic!("actual Active Root visibility callback unwind");
                }
            })
        }));
        if phase == 3 {
            assert!(result.is_err());
        } else {
            result.unwrap().unwrap();
        }
        if phase == 0 {
            db.ready().unwrap();
            assert!(
                db.ingest(
                    "tenant",
                    "visibility-old-knowledge",
                    crate::engine::tests::input()
                )
                .unwrap()
                .idempotent_replay
            );
        } else {
            assert!(
                matches!(db.ready(), Err(Error::RecoveryRequired {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_FENCED")
            );
            assert!(
                matches!(db.ingest("tenant", "visibility-old-knowledge", crate::engine::tests::input()), Err(Error::RecoveryRequired {code, ..}) if code=="ENCRYPTED_RETENTION_SWITCH_FENCED")
            );
        }
        drop(db);
        let reopened = EncryptedDatabase::open(config, resources).unwrap();
        reopened.ready().unwrap();
        assert_eq!(reopened.commit_seq().unwrap(), head);
        assert_eq!(reopened.active_retention_generation_for_test(), Some(7));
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
                    "after-active-visibility-reopen",
                    crate::engine::tests::input()
                )
                .unwrap()
                .commit_seq,
            head + 1
        );
    }
}
