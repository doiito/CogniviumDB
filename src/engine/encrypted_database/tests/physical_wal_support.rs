//! Shared physical pause observations; each family keeps its typed producer.
use super::*;
use crate::engine::encrypted_index_commit::{PreparedClockProbe, PreparedClockScope};
use cognivium_wal::FaultPoint;
use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

pub(super) struct Window {
    pub(super) head: u64,
    point: FaultPoint,
    early: bool,
    query: Result<u64>,
    ordinary_waited: bool,
    primary: Result<(u64, bool)>,
    ordinary: Result<crate::model::IngestResponse>,
}

pub(super) fn window(
    db: &Arc<EncryptedDatabase>,
    point: FaultPoint,
    operation: impl FnOnce(&EncryptedDatabase) -> Result<(u64, bool)> + Send,
) -> Window {
    let head = db.commit_seq().unwrap();
    db.runtime.enable_retrieve_diagnostics_for_test();
    let faults = db
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap();
    let (early, query, ordinary_waited, primary, ordinary) = std::thread::scope(|scope| {
        // Release before joining any worker on every parent unwind.
        let pause = faults.arm_releasable_pause(point, 1).unwrap();
        let primary_db = db.clone();
        let primary = scope.spawn(move || operation(&primary_db));
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let (sent, received) = mpsc::channel();
        let query_db = db.clone();
        let query = scope.spawn(move || {
            let request = RetrievalRequest {
                query: "original physical WAL".into(),
                ..Default::default()
            };
            assert_eq!(request.deadline_ms, 1000);
            let started = Instant::now();
            let result = query_db
                .retrieve("tenant-a", &request)
                .map(|b| b.snapshot_seq);
            eprintln!(
                "typed-physical point={point:?} query_elapsed_us={} result={result:?}",
                started.elapsed().as_micros()
            );
            sent.send(result).unwrap();
        });
        let ordinary_db = db.clone();
        let ordinary = scope.spawn(move || {
            ordinary_db.ingest(
                "tenant-independent",
                "physical-independent",
                crate::engine::tests::input(),
            )
        });
        let early = received.recv_timeout(Duration::from_secs(5)).ok();
        let mut waited = false;
        if early
            .as_ref()
            .is_some_and(|r| r.as_ref().ok() == Some(&head))
        {
            let end = Instant::now() + Duration::from_secs(5);
            while Instant::now() < end {
                if db.runtime.waiting_knowledge_writers_for_test().ok() == Some(1) {
                    waited = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        drop(pause);
        let primary = primary.join().unwrap();
        let ordinary = ordinary.join().unwrap();
        query.join().unwrap();
        let returned_early = early.is_some();
        let query = early.unwrap_or_else(|| received.recv().unwrap());
        (returned_early, query, waited, primary, ordinary)
    });
    Window {
        head,
        point,
        early,
        query,
        ordinary_waited,
        primary,
        ordinary,
    }
}

impl Window {
    pub(super) fn assert_live(&self, label: &str) {
        assert!(
            self.early && self.query.as_ref().ok() == Some(&self.head) && self.ordinary_waited,
            "{label} physical WAL retained Engine at {:?}: early={} query={:?} ordinary_waited={} primary={:?} ordinary={:?}",
            self.point,
            self.early,
            self.query,
            self.ordinary_waited,
            self.primary,
            self.ordinary
        );
    }
    pub(super) fn assert_committed(self, db: &EncryptedDatabase) {
        assert_eq!(self.primary.unwrap(), (self.head + 1, false));
        assert_eq!(self.ordinary.unwrap().commit_seq, self.head + 2);
        let metrics = db.metrics().unwrap();
        assert_eq!(
            (metrics.wal_head, metrics.storage_head, metrics.state_head),
            (self.head + 2, self.head + 2, self.head + 2)
        );
        assert!(metrics.ready);
        assert!(!metrics.storage.prepared_write_pending);
        assert_eq!(metrics.transaction_memory.used, 0);
    }
}

pub(super) fn assert_unwind_observable(db: &EncryptedDatabase) {
    let metrics = db
        .metrics()
        .expect("physical panic must leave Engine observable");
    assert!(!metrics.ready);
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(metrics.transaction_memory.used, 0);
}

pub(super) fn after_original_endpoint(
    db: &Arc<EncryptedDatabase>,
    operation: impl FnOnce(&EncryptedDatabase) -> Result<(u64, bool)> + Send,
) {
    let head = db.commit_seq().unwrap();
    let clock = PreparedClockProbe::new();
    let faults = db
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap();
    std::thread::scope(|scope| {
        let pause = faults
            .arm_releasable_pause(FaultPoint::V4WitnessFrameSynced, 1)
            .unwrap();
        let primary_db = db.clone();
        let observer = clock.clone();
        let primary = scope.spawn(move || {
            let _clock = PreparedClockScope::enter(observer);
            operation(&primary_db)
        });
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let deadline = clock.observed().expect("actual original typed endpoint");
        let end = Instant::now() + Duration::from_secs(10);
        while deadline.check().is_ok() {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(pause);
        assert_eq!(primary.join().unwrap().unwrap(), (head + 1, false));
    });
}
