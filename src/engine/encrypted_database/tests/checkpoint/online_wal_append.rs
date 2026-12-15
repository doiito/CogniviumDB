//! A physical ordinary-append pause must leave the published read view live.
use super::*;
use cognivium_wal::FaultPoint;

struct Observed {
    _root: FailureRoot,
    point: FaultPoint,
    early: bool,
    completed: Result<u64>,
}

fn run_window(point: FaultPoint) -> Observed {
    let root = FailureRoot::new();
    let source = root.path().join("database");
    let backup = root.path().join("backup");
    let config = DatabaseConfig::new(&source).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(ControlProvider::default());
    let database = Arc::new(EncryptedDatabase::open(config.clone(), runtime(&provider)).unwrap());
    assert_eq!(
        database
            .ingest(
                "tenant-online-backup",
                "seed",
                input("checkpoint:controlled-wal-seed"),
            )
            .unwrap()
            .commit_seq,
        1
    );
    database.runtime.enable_retrieve_diagnostics_for_test();
    let faults = database
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap();
    provider.armed.store(true, Ordering::SeqCst);
    let (early, completed, manifest) = thread::scope(|scope| {
        // Both release owners are closure-local, so panic releases workers
        // before thread::scope joins. Neither fault controller lock is held.
        let release = Release(provider.clone());
        let db = database.clone();
        let output = backup.clone();
        let backing = scope.spawn(move || db.backup(&output));
        if !provider.wait() {
            drop(release);
            panic!("real Control decrypt not reached: {:?}", backing.join());
        }
        let pause = faults.arm_releasable_pause(point, 1).unwrap();
        let db = database.clone();
        let writer = scope.spawn(move || {
            db.ingest(
                "tenant-online-backup",
                "independent",
                input("checkpoint:controlled-wal-independent"),
            )
        });
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let (sent, received) = mpsc::channel();
        let db = database.clone();
        let query = scope.spawn(move || {
            let request = RetrievalRequest {
                query: "checkpoint".into(),
                ..Default::default()
            };
            assert_eq!(request.deadline_ms, 1_000);
            let started = Instant::now();
            let result = db
                .retrieve("tenant-online-backup", &request)
                .map(|bundle| bundle.snapshot_seq);
            eprintln!(
                "controlled_online_wal point={point:?} stage=query_returned elapsed_us={} result={result:?}",
                started.elapsed().as_micros()
            );
            sent.send(result).unwrap();
        });
        // Same observation window as the existing named Control-pause gate.
        // The product request retains its original default 1000 ms deadline.
        let end = Instant::now() + Duration::from_secs(5);
        let early = received
            .recv_timeout(end.saturating_duration_since(Instant::now()))
            .ok();
        eprintln!("controlled_online_wal point={point:?} stage=before_release early={early:?}");
        drop(pause);
        let committed = writer.join().unwrap().unwrap();
        assert_eq!(committed.commit_seq, 2);
        query.join().unwrap();
        let returned_early = early.is_some();
        let completed = match early {
            Some(result) => result,
            None => received.recv().unwrap(),
        };
        drop(release);
        let manifest = backing.join().unwrap().unwrap();
        (returned_early, completed, manifest)
    });
    assert_eq!(manifest.commit_seq, 1);
    assert_eq!(database.commit_seq().unwrap(), 2);
    let request = RetrievalRequest {
        query: "checkpoint".into(),
        ..Default::default()
    };
    assert_eq!(
        database
            .retrieve("tenant-online-backup", &request)
            .unwrap()
            .snapshot_seq,
        2
    );
    assert_eq!(
        cognivium_backup_local::verify(&backup, &Default::default())
            .unwrap()
            .commit_seq,
        1
    );
    let mut restored_config = config;
    restored_config.data_dir = root.path().join("restored");
    assert_eq!(
        EncryptedDatabase::restore(&backup, restored_config.clone(), runtime(&provider)).unwrap(),
        manifest
    );
    let restored = EncryptedDatabase::open(restored_config, runtime(&provider)).unwrap();
    assert_eq!(restored.commit_seq().unwrap(), 1);
    drop(restored);
    drop(database);
    Observed {
        _root: root,
        point,
        early,
        completed,
    }
}

#[test]
fn controlled_ordinary_wal_sync_keeps_fresh_query_live_during_real_backup_control_pause() {
    // Execute both physical windows before diagnosing the read boundary. Roots
    // live until the final assertion, preserving every case on panic.
    let observed = [
        FaultPoint::V4RecordWritten,
        FaultPoint::V4WitnessFrameSynced,
    ]
    .map(run_window);
    for result in &observed {
        assert!(
            result.early && result.completed.as_ref().ok() == Some(&1),
            "physical ordinary append retained Engine at {:?}: early={:?} completed={:?}",
            result.point,
            result.early,
            result.completed
        );
    }
}

#[test]
fn second_ordinary_ingest_waits_outside_engine_and_keeps_original_serial_admission() {
    let root = FailureRoot::new();
    let config = DatabaseConfig::new(root.path().join("database")).with_encryption(
        DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
    );
    let provider = Arc::new(ControlProvider::default());
    let database = Arc::new(EncryptedDatabase::open(config, runtime(&provider)).unwrap());
    assert_eq!(
        database
            .ingest(
                "tenant-online-backup",
                "seed",
                input("checkpoint:serial-seed")
            )
            .unwrap()
            .commit_seq,
        1
    );
    let faults = database
        .runtime
        .encrypted_checkpoint_fault_controller_for_test()
        .unwrap();
    thread::scope(|scope| {
        let pause = faults
            .arm_releasable_pause(FaultPoint::V4RecordWritten, 1)
            .unwrap();
        let db = database.clone();
        let first = scope.spawn(move || {
            db.ingest(
                "tenant-online-backup",
                "first",
                input("checkpoint:serial-first"),
            )
        });
        assert!(pause.wait_until_entered(Duration::from_secs(10)).unwrap());
        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let db = database.clone();
        let second = scope.spawn(move || {
            started_tx.send(()).unwrap();
            done_tx
                .send(db.ingest(
                    "tenant-online-backup",
                    "second",
                    input("checkpoint:serial-second"),
                ))
                .unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let startup_end = Instant::now() + Duration::from_secs(10);
        while database.runtime.waiting_knowledge_writers_for_test().ok() != Some(1) {
            assert!(
                Instant::now() < startup_end,
                "second ingest did not enter original admission wait"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let bundle = database
            .retrieve(
                "tenant-online-backup",
                &RetrievalRequest {
                    query: "checkpoint".into(),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(bundle.snapshot_seq, 1);
        assert!(matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty)));
        drop(pause);
        assert_eq!(first.join().unwrap().unwrap().commit_seq, 2);
        second.join().unwrap();
        assert_eq!(done_rx.recv().unwrap().unwrap().commit_seq, 3);
    });
    assert_eq!(database.commit_seq().unwrap(), 3);
}
