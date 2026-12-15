//! The actual local-WAL Index transition must reject even an old replay after a fence.
use super::*;
use crate::model::{IndexActivationRequest, IndexRollbackRequest};
use cognivium_wal::FaultPoint;

#[test]
fn actual_active_fence_after_index_witness_sync_rejects_old_replay_until_authenticated_reopen() {
    let _physical = crate::engine::test_native_admission::physical_permit();
    for rollback in [false, true] {
        check_transition(rollback);
    }
}

fn check_transition(rollback: bool) {
    let f = seed(true, 0);
    let (db, config, resources) = public(&f);
    let completed = db
        .ingest(
            "tenant",
            "completed-before-fence",
            crate::engine::tests::input(),
        )
        .unwrap();
    let index = super::super::super::index_build_support::paged_request();
    db.build_index_generation("system", "fence-ready-index", &index)
        .unwrap();
    if rollback {
        for generation in [2, 3] {
            if generation == 3 {
                db.build_index_generation("system", "fence-ready-successor", &index)
                    .unwrap();
            }
            db.activate_index_generation(
                "system",
                "claim-fulltext",
                &format!("fence-initial-activation-{generation}"),
                &IndexActivationRequest {
                    generation,
                    expected_active_generation: (generation == 3).then_some(2),
                },
            )
            .unwrap();
        }
    }
    let before = db.commit_seq().unwrap();
    let (runtime, faults) = db.active_retention_physical_probe_for_test();
    let transition = |db: &EncryptedDatabase| {
        if rollback {
            db.rollback_index_generation(
                "system",
                "claim-fulltext",
                "fenced-durable-transition",
                &IndexRollbackRequest {
                    target_generation: 2,
                    expected_active_generation: 3,
                },
            )
        } else {
            db.activate_index_generation(
                "system",
                "claim-fulltext",
                "fenced-durable-transition",
                &IndexActivationRequest {
                    generation: 2,
                    expected_active_generation: None,
                },
            )
        }
    };
    let activation = std::thread::scope(|scope| {
        // Declared inside the scope so every unwind releases the physical pause
        // before the scope joins its actual original writer.
        let pause = faults
            .arm_releasable_pause(FaultPoint::V4WitnessFrameSynced, 1)
            .unwrap();
        let worker = scope.spawn(|| transition(&db));
        assert!(pause.wait_until_entered(Duration::from_secs(30)).unwrap());
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        let original_runtime = runtime.clone();
        let fencer = scope.spawn(move || {
            let result = original_runtime.fence(&Error::Conflict(
                "actual external fence after Index witness sync".into(),
            ));
            let _ = sent.send(result);
        });
        // Even a broken cleanup lock must not deadlock this test controller:
        // release the physical writer before joining on every result/unwind.
        let fenced = received.recv_timeout(Duration::from_secs(5));
        drop(pause);
        let result = worker.join().unwrap();
        fencer.join().unwrap();
        fenced
            .expect("external Runtime fence waited on the held Engine/WAL/Storage")
            .unwrap();
        result
    });
    assert!(
        matches!(&activation, Err(Error::RecoveryRequired { code, .. }) if code == "RETENTION_COMMIT_ADMISSION"),
        "{activation:?}"
    );
    let metrics = db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (before + 1, before, before),
        "the original physical append must finish before the real derived handoff refuses"
    );
    assert!(!metrics.ready);
    assert_eq!(metrics.transaction_memory.used, 0);
    let replay = db.ingest(
        "tenant",
        "completed-before-fence",
        crate::engine::tests::input(),
    );
    eprintln!(
        "ACTIVE_INDEX_DURABLE_FENCE rollback={rollback} before={before} activation={activation:?} old_replay={replay:?}"
    );
    assert!(
        matches!(replay, Err(Error::RecoveryRequired { .. })),
        "old replay after durable derived failure: {replay:?}"
    );
    assert!(matches!(db.ready(), Err(Error::RecoveryRequired { .. })));
    // The captured real owner can hold artifact/root leases; release it before reopen.
    drop((runtime, faults, db));
    let reopened = EncryptedDatabase::open(config, resources).unwrap();
    reopened.ready().unwrap();
    assert_eq!(reopened.commit_seq().unwrap(), before + 1);
    assert_eq!(
        reopened
            .active_index_generation("system", "claim-fulltext")
            .unwrap()
            .map(|snapshot| snapshot.generation),
        Some(2)
    );
    let activation = transition(&reopened).unwrap();
    assert!(activation.idempotent_replay);
    assert_eq!(activation.commit_seq, before + 1);
    let replay = reopened
        .ingest(
            "tenant",
            "completed-before-fence",
            crate::engine::tests::input(),
        )
        .unwrap();
    assert!(replay.idempotent_replay);
    assert_eq!(replay.commit_seq, completed.commit_seq);
    assert_eq!(
        reopened
            .ingest(
                "tenant",
                "continued-after-authenticated-reopen",
                crate::engine::tests::input()
            )
            .unwrap()
            .commit_seq,
        before + 2
    );
}
