use super::*;
use cognivium_testkit::fault::FaultController;
use std::{sync::mpsc, time::Duration};

#[test]
fn admitted_build_rechecks_real_sibling_ancestor_pressure_before_output() {
    let _physical = physical();
    for participants in [None, Some(4)] {
        let f = Fixture::new(false, participants, false);
        let head = begin(&f);
        let parent = f.db.runtime.test_retention_catalog_memory().unwrap();
        let sibling = parent.child(parent.usage().limit);
        let quote = std::thread::scope(|threads| {
            let gate = FaultController::<u8>::default();
            // The local owner releases before scoped threads are joined on unwind.
            let pause = gate.arm_releasable_pause(1, 1).unwrap();
            let (sent, received) = mpsc::channel();
            let db = f.db.clone();
            let outputs = f.provider.outputs.load(Ordering::SeqCst);
            let wal = f.provider.wal.load(Ordering::SeqCst);
            let worker = threads.spawn(move || {
                db.runtime.test_at_retention_admission(
                    move |m, w, c| {
                        sent.send([m, w, c]).unwrap();
                        gate.hit(1).unwrap();
                    },
                    || execute(&db, &build()),
                )
            });
            assert!(pause.wait_until_entered(Duration::from_secs(5)).unwrap());
            let quote = received.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(f.db.runtime.test_retention_engine_available());
            f.db.ready().unwrap();
            let held = sibling.reserve(parent.available_bytes()).unwrap();
            let bytes = held.bytes();
            assert_eq!(parent.available_bytes(), 0);
            pause.release();
            let refusal = worker.join().unwrap().unwrap_err();
            assert!(
                matches!(refusal.error(), Error::Backpressure { .. }),
                "real sibling ancestor refusal: {refusal:?}"
            );
            assert_eq!(sibling.usage().used, bytes);
            assert_no_outputs(&f, head, outputs, wal);
            drop(refusal);
            drop(held);
            assert_eq!(sibling.usage().used, 0);
            quote
        });
        let built = execute(&f.db, &build()).unwrap();
        assert_eq!(built.view().commit_seq, head + 1);
        let replay = execute(&f.db, &build()).unwrap();
        assert!(replay.view().idempotent_replay);
        assert_eq!(replay.view().trace_id, built.view().trace_id);
        eprintln!(
            "ENCRYPTED_RETENTION_ANCESTOR {}",
            serde_json::json!({"participants":participants,"quote":quote,"head":head+1,"second_admission_refused_before_output":true,"sibling_refunded":true})
        );
    }
}
