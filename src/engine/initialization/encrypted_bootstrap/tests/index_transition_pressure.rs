use super::super::storage_pressure::{RetainedFixture, run};
use super::*;
use std::sync::atomic::AtomicBool;

#[test]
fn activation_and_rollback_keep_their_original_contract_under_real_delta_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = RetainedFixture::new(kind.fixture());
        let response = run(&f, move |runtime| {
            kind.execute(&runtime, "pressure-transition")
        });
        assert!(!response.idempotent_replay);
        let cached = kind.execute(&f.runtime, "pressure-transition").unwrap();
        assert!(cached.idempotent_replay);
        assert_eq!(
            (cached.commit_seq, &cached.trace_id),
            (response.commit_seq, &response.trace_id)
        );
        let reopened = f.reopen();
        assert_eq!(reopened.db.commit_seq().unwrap(), response.commit_seq);
        let cached = match kind {
            Kind::Activate => reopened.db.activate_index_generation(
                "system",
                "claim-fulltext",
                "pressure-transition",
                &crate::model::IndexActivationRequest {
                    generation: 3,
                    expected_active_generation: Some(2),
                },
            ),
            Kind::Rollback => reopened.db.rollback_index_generation(
                "system",
                "claim-fulltext",
                "pressure-transition",
                &crate::model::IndexRollbackRequest {
                    target_generation: 2,
                    expected_active_generation: 3,
                },
            ),
        }
        .unwrap();
        assert!(cached.idempotent_replay);
        assert_eq!(
            (cached.commit_seq, cached.trace_id),
            (response.commit_seq, response.trace_id)
        );
    }
}

#[test]
fn concurrent_identical_commit_wins_original_storage_pressure_refusal_without_another_record() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = RetainedFixture::new(kind.fixture());
        let mut seed = crate::engine::tests::input();
        seed.text = "concurrent pressure original prefix ".repeat(256);
        f.runtime.ingest("pressure-prefix", "prefix", seed).unwrap();
        let head = f.runtime.heads().unwrap().0;
        let account = f.runtime.test_storage_pressure_account().unwrap();
        let usage = account.usage();
        let pressure = account.reserve(usage.limit - usage.used - 1).unwrap();
        let gate = Arc::new(Gate::default());
        let paused = gate.clone();
        let once = AtomicBool::new(true);
        f.provider.set_generate_hook(Arc::new(move |context| {
            if context[KMS_CONTEXT_BYTES - 1] == ObjectKind::Delta as u8
                && once.swap(false, Ordering::SeqCst)
            {
                paused.enter();
            }
            Ok(())
        }));
        let runtime = f.runtime.clone();
        let first = std::thread::spawn(move || kind.execute(&runtime, "pressure-replay"));
        if !gate.wait() {
            gate.release();
            panic!(
                "original pressure did not reach real Delta key: {:?}",
                first.join()
            );
        }
        // Deliberately release only the occupancy reservation so an actual
        // competing identical request can commit while the first physical
        // freeze is still paused. Neither request receives a replacement pool.
        drop(pressure);
        let (send, receive) = mpsc::channel();
        let runtime = f.runtime.clone();
        let second = std::thread::spawn(move || {
            let _ = send.send(kind.execute(&runtime, "pressure-replay"));
        });
        let competing = receive.recv_timeout(Duration::from_secs(5));
        gate.release();
        second.join().unwrap();
        let original = first.join().unwrap();
        let late = receive.try_recv();
        eprintln!(
            "Index-pressure-identical kind={kind:?} early={competing:?} late={late:?} original={original:?}"
        );
        let reference = competing
            .expect("identical Index request retained Engine during pressure")
            .unwrap();
        assert!(!reference.idempotent_replay && reference.commit_seq == head + 1);
        let response = original.unwrap();
        assert!(response.idempotent_replay);
        assert_eq!(
            (response.commit_seq, &response.trace_id),
            (reference.commit_seq, &reference.trace_id)
        );
        assert_eq!(f.runtime.heads().unwrap(), (head + 1, head + 1, head + 1));
        let metrics = f.runtime.metrics_snapshot().unwrap();
        assert!(metrics.ready && !metrics.storage.prepared_write_pending);
        assert_eq!(metrics.storage.durable_delta_watermark, CommitSeq(head));
        assert_eq!(metrics.transaction_memory.used, 0);
        let reopened = f.reopen();
        assert_eq!(reopened.db.commit_seq().unwrap(), head + 1);
        let cached = match kind {
            Kind::Activate => reopened.db.activate_index_generation(
                "system",
                "claim-fulltext",
                "pressure-replay",
                &crate::model::IndexActivationRequest {
                    generation: 3,
                    expected_active_generation: Some(2),
                },
            ),
            Kind::Rollback => reopened.db.rollback_index_generation(
                "system",
                "claim-fulltext",
                "pressure-replay",
                &crate::model::IndexRollbackRequest {
                    target_generation: 2,
                    expected_active_generation: 3,
                },
            ),
        }
        .unwrap();
        assert!(cached.idempotent_replay);
        assert_eq!(
            (cached.commit_seq, cached.trace_id),
            (reference.commit_seq, reference.trace_id)
        );
    }
}
