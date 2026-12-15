//! Every original business final contract under real Delta-account pressure.
use super::cases::{Case, Kind};
use super::*;
use crate::engine::test_tempdir as tempfile;

#[test]
fn all_business_contracts_resume_original_deadline_and_account_after_real_delta_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let root = RetainedFailureRoot::new(tempfile::tempdir().unwrap());
        let provider = Arc::new(RotationProvider::default());
        let config = DatabaseConfig::new(root.path()).with_encryption(
            DatabaseEncryptionConfig::new(DATABASE_ID, SECURITY_DOMAIN, KEY_ID).unwrap(),
        );
        let db = Arc::new(
            EncryptedDatabase::open(
                config.clone(),
                DatabaseRuntime::default()
                    .with_encryption_key_provider(provider.clone())
                    .unwrap(),
            )
            .unwrap(),
        );
        let mut seed = crate::engine::tests::input();
        seed.text = "business pressure original prefix ".repeat(256);
        db.ingest("tenant-seed", "seed", seed).unwrap();
        let f = Fixture {
            db,
            provider,
            _root: root,
        };
        let case = Case::setup(&f, kind);
        let head = f.db.commit_seq().unwrap();
        let account = f.db.resources.storage_retained_memory.clone();
        let used = account.usage();
        let pressure = account.reserve(used.limit - used.used - 1).unwrap();
        f.provider.arm_delta();
        let original_db = f.db.clone();
        let original_case = case.clone();
        let worker =
            std::thread::spawn(move || original_case.execute(&original_db, "pressure-business"));
        let entered = f.provider.wait();
        if !entered {
            f.provider.release();
            panic!(
                "{kind:?} real Delta provider not reached: {:?}",
                worker.join()
            );
        }
        let (send, receive) = mpsc::channel();
        let observing = f.db.clone();
        let observer = std::thread::spawn(move || {
            let start = std::time::Instant::now();
            let metrics = observing.metrics().map(|m| {
                (
                    m.ready,
                    m.wal_head,
                    m.storage_head,
                    m.state_head,
                    m.storage.prepared_write_pending,
                )
            });
            let _ = send.send((metrics, start.elapsed().as_micros()));
        });
        let early = receive.recv_timeout(Duration::from_secs(5));
        f.provider.release();
        observer.join().unwrap();
        let original = worker.join().unwrap();
        let late = receive.try_recv();
        let held = account.usage();
        eprintln!(
            "business-real-pressure kind={kind:?} before={used:?} held={held:?} early={early:?} late={late:?} original={original:?}"
        );
        let (metrics, _) = early.expect("business pressure retained Engine or Storage during KMS");
        assert_eq!(metrics.unwrap(), (true, head, head, head, false));
        assert_eq!(original.unwrap(), (head + 1, false), "{kind:?}");
        assert_head(&f.db, head + 1);
        drop(pressure);
        assert_eq!(
            case.execute(&f.db, "pressure-business").unwrap(),
            (head + 1, true)
        );
        let Fixture {
            db,
            provider,
            _root,
        } = f;
        drop(db);
        assert_eq!(account.usage().used, 0);
        let db = EncryptedDatabase::open(
            config,
            DatabaseRuntime::default()
                .with_encryption_key_provider(provider)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            case.execute(&db, "pressure-business").unwrap(),
            (head + 1, true)
        );
        assert_head(&db, head + 1);
        drop(db);
        drop(_root);
    }
}
