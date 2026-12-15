use super::*;
use cognivium_policy_floor::PrivateFilePolicyFloors;
mod restore_trace;
use restore_trace::RestoreTrace;

fn until() -> Instant {
    Instant::now() + Duration::from_secs(30)
}
fn control(db: &Database, source: &Path) -> Arc<PrivateFilePolicyFloors> {
    db.private_file_object_policy_floors(source, "control-a", Duration::from_secs(30), 30_000)
        .unwrap()
}
fn write(source: &Path, value: serde_json::Value) {
    std::fs::write(source, value.to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(source, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}
fn floor(
    generation: u64,
    policy: u64,
    digest: [u8; 32],
    state: ObjectSecurityState,
) -> serde_json::Value {
    json!({"schema_version":2,"authority":"control-a","catalog_generation":generation,"floors":[{
        "tenant":"tenant-a","policy_generation":policy,"policy_digest":blake3::Hash::from_bytes(digest).to_hex().to_string(),
        "security_generation":state.generation(),"security_digest":blake3::Hash::from_bytes(state.digest()).to_hex().to_string()}]})
}

#[test]
fn security_chain_counts_security_commits_and_survives_business_replay_checkpoint_and_backup() {
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = test_config::bounded_database_fixture(&root.path().join("db"));
        let db = Database::open(config.clone()).unwrap();
        let admin = principal("tenant-a", "admin-a", true);
        db.publish_object_policy(&admin, "first", &request("tenant-a", 5, None, "admin-a"))
            .unwrap();
        let lease = db.current_object_policy(&admin, 30_000).unwrap();
        let first = lease.security_state(&db).unwrap();
        assert_eq!(
            (lease.generation(), first.generation(), first.commit_seq()),
            (5, 1, 1)
        );
        assert_eq!(
            first.labels_root(),
            cognivium_authenticated_map::empty_root()
        );
        let business:ResourceWriteRequest=serde_json::from_value(json!({"id":"business","payload":{"kind":"resource","iri":"urn:security:business","scope":"test"},"attributes":{"owner":"untrusted"}})).unwrap();
        db.upsert_resource("tenant-a", "business", &business)
            .unwrap();
        assert_eq!(
            db.resource("tenant-a", "business", None)
                .unwrap()
                .attributes["owner"],
            "untrusted"
        );
        assert_eq!(lease.security_state(&db).unwrap(), first);
        if checkpoint {
            db.checkpoint().unwrap();
        }
        let req = request("tenant-a", 11, Some(5), "admin-a");
        db.publish_object_policy(&admin, "next", &req).unwrap();
        assert!(lease.security_state(&db).is_err());
        let second = db
            .current_object_policy(&admin, 30_000)
            .unwrap()
            .security_state(&db)
            .unwrap();
        assert_eq!((second.generation(), second.commit_seq()), (2, 3));
        assert_ne!(first.digest(), second.digest());
        assert!(
            db.publish_object_policy(&admin, "next", &req)
                .unwrap()
                .idempotent_replay
        );
        assert_eq!(
            db.current_object_policy(&admin, 30_000)
                .unwrap()
                .security_state(&db)
                .unwrap(),
            second
        );
        let backup = root.path().join("backup");
        db.backup(&backup).unwrap();
        drop(db);
        for cfg in [config, test_config::bounded_database_fixture(&backup)] {
            let reopened = Database::open(cfg).unwrap();
            assert_eq!(reopened.verify().unwrap().commit_seq, 3);
            assert_eq!(
                reopened
                    .current_object_policy(&admin, 30_000)
                    .unwrap()
                    .security_state(&reopened)
                    .unwrap(),
                second
            );
        }
    }
}

#[test]
fn strict_security_lease_requires_v2_and_does_not_revive_after_source_failure() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let local = db.current_object_policy(&admin, 30_000).unwrap();
    let state = local.security_state(&db).unwrap();
    let source = root.path().join("floor.json");
    write(
        &source,
        json!({"schema_version":1,"authority":"control-a","catalog_generation":1,"floors":[{"tenant":"tenant-a","policy_generation":1,"policy_digest":blake3::Hash::from_bytes(local.digest()).to_hex().to_string()}]}),
    );
    let provider = control(&db, &source);
    db.current_active_object_policy(&admin, provider.clone(), 30_000)
        .unwrap();
    assert!(
        matches!(db.current_active_object_security(&admin,provider.clone(),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_REQUIRED")
    );
    let valid = floor(2, 1, local.digest(), state);
    write(&source, valid.clone());
    provider.refresh(until()).unwrap();
    let lease = db
        .current_active_object_security(&admin, provider.clone(), 30_000)
        .unwrap();
    assert_eq!(lease.security_state(&db).unwrap(), state);
    assert_eq!(lease.document(&db).unwrap(), local.document());
    assert_eq!(lease.policy_generation(), 1);
    std::fs::write(&source, "{bad").unwrap();
    assert!(provider.refresh(until()).is_err());
    assert!(lease.document(&db).is_err());
    write(&source, valid);
    provider.refresh(until()).unwrap();
    assert!(lease.verify_current(&db).is_err());
    db.current_active_object_security(&admin, provider.clone(), 30_000)
        .unwrap();
    db.publish_object_policy(
        &admin,
        "revoke",
        &request("tenant-a", 2, Some(1), "admin-b"),
    )
    .unwrap();
    assert!(lease.verify_current(&db).is_err());
    let b = principal("tenant-a", "admin-b", false);
    let local = db.current_object_policy(&b, 30_000).unwrap();
    write(
        &source,
        floor(3, 2, local.digest(), local.security_state(&db).unwrap()),
    );
    provider.refresh(until()).unwrap();
    assert!(matches!(
        db.current_active_object_security(&admin, provider.clone(), 30_000),
        Err(Error::Forbidden)
    ));
    db.current_active_object_security(&b, provider, 30_000)
        .unwrap();
}

#[test]
fn equal_policy_generation_and_digest_do_not_authorize_a_different_security_history() {
    let root = tempfile::tempdir().unwrap();
    let a = Database::open(test_config::bounded_database_fixture(
        &root.path().join("a"),
    ))
    .unwrap();
    let b = Database::open(test_config::bounded_database_fixture(
        &root.path().join("b"),
    ))
    .unwrap();
    let admin = principal("tenant-a", "admin-a", true);
    let req = request("tenant-a", 1, None, "admin-a");
    a.publish_object_policy(&admin, "genuine", &req).unwrap();
    b.publish_object_policy(&admin, "forked", &req).unwrap();
    let pa = a.current_object_policy(&admin, 30_000).unwrap();
    let pb = b.current_object_policy(&admin, 30_000).unwrap();
    assert_eq!(pa.digest(), pb.digest());
    assert_eq!(pa.generation(), pb.generation());
    let sa = pa.security_state(&a).unwrap();
    let sb = pb.security_state(&b).unwrap();
    assert_ne!(sa.digest(), sb.digest());
    let source = root.path().join("floor.json");
    write(&source, floor(1, pa.generation(), pa.digest(), sa));
    let provider = control(&a, &source);
    // Explicit policy-only management still cannot prove complete history.
    b.current_active_object_policy(&admin, provider.clone(), 30_000)
        .unwrap();
    assert!(
        matches!(b.current_active_object_security(&admin,provider.clone(),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_MISMATCH")
    );
    let lease = a
        .current_active_object_security(&admin, provider.clone(), 30_000)
        .unwrap();
    assert!(
        matches!(lease.verify_current(&b),Err(Error::CodedConflict{code,..}) if code=="OBJECT_POLICY_DATABASE_MISMATCH")
    );
    for field in ["security_generation", "security_digest"] {
        let mut bad = floor(1, pa.generation(), pa.digest(), sa);
        bad["floors"][0][field] = if field == "security_generation" {
            json!(sa.generation() + 1)
        } else {
            json!("99".repeat(32))
        };
        write(&source, bad);
        let alternate = control(&a, &source);
        assert!(
            matches!(a.current_active_object_security(&admin,alternate,30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_MISMATCH")
        );
    }
}

#[test]
fn independent_restore_process_rejects_old_backup_and_equal_policy_fork() {
    const CHILD_ROOT: &str = "COGNIVIUM_SECURITY_STATE_RESTORE_ROOT";
    const CHILD_CHECKPOINT: &str = "COGNIVIUM_SECURITY_STATE_RESTORE_CHECKPOINT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let checkpoint = std::env::var(CHILD_CHECKPOINT)
            .expect("synthetic checkpoint tag required")
            .parse::<bool>()
            .expect("synthetic checkpoint tag must be boolean");
        let mut trace = RestoreTrace::new("child", checkpoint);
        trace.mark("child_start");
        assert_restored(Path::new(&root), &mut trace);
        trace.mark("child_done");
        std::process::exit(88);
    }
    for checkpoint in [false, true] {
        let mut trace = RestoreTrace::new("parent", checkpoint);
        trace.mark("fixture_start");
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(test_config::bounded_database_fixture(
            &root.path().join("db"),
        ))
        .unwrap();
        let admin = principal("tenant-a", "admin-a", true);
        db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
            .unwrap();
        trace.mark("live_initialized");
        if checkpoint {
            db.checkpoint().unwrap();
        }
        let old = root.path().join("old");
        db.backup(&old).unwrap();
        let fork = root.path().join("fork");
        cognivium_testkit::process::copy_tree(&old, &fork).unwrap();
        trace.mark("old_backup_complete");
        db.publish_object_policy(
            &admin,
            "genuine-next",
            &request("tenant-a", 2, Some(1), "admin-a"),
        )
        .unwrap();
        let local = db.current_object_policy(&admin, 30_000).unwrap();
        let source = root.path().join("floor.json");
        write(
            &source,
            floor(1, 2, local.digest(), local.security_state(&db).unwrap()),
        );
        db.current_active_object_security(&admin, control(&db, &source), 30_000)
            .unwrap();
        trace.mark("source_bound");
        db.backup(&root.path().join("latest")).unwrap();
        trace.mark("latest_backup_complete");
        drop(db);
        let forked = Database::open(test_config::bounded_database_fixture(&fork)).unwrap();
        forked
            .publish_object_policy(
                &admin,
                "fork-next",
                &request("tenant-a", 2, Some(1), "admin-a"),
            )
            .unwrap();
        drop(forked);
        trace.mark("fork_created");
        trace.mark("child_wait_started");
        let status=cognivium_testkit::process::run(std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","engine::object_policy::tests::security::independent_restore_process_rejects_old_backup_and_equal_policy_fork","--nocapture"])
            .env(CHILD_ROOT,root.path()).env(CHILD_CHECKPOINT,checkpoint.to_string()));
        trace.outcome(
            "child_wait_returned",
            match &status {
                Ok(_) => "returned",
                Err(error) if error.kind() == std::io::ErrorKind::TimedOut => "timeout",
                Err(_) => "io_error",
            },
        );
        let status = status.unwrap();
        assert_eq!(status.code(), Some(88), "checkpoint={checkpoint}");
        trace.mark("fixture_done");
    }
}

fn assert_restored(root: &Path, trace: &mut RestoreTrace) {
    let admin = principal("tenant-a", "admin-a", true);
    let source = root.join("floor.json");
    trace.mark("old_open_started");
    let old = Database::open(test_config::bounded_database_fixture(&root.join("old"))).unwrap();
    trace.mark("old_open_done");
    trace.mark("old_verify_started");
    assert_eq!(old.verify().unwrap().commit_seq, 1);
    trace.mark("old_verify_done");
    trace.mark("old_policy_check_started");
    assert!(
        matches!(old.current_active_object_security(&admin,control(&old,&source),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_POLICY_FLOOR_MISMATCH")
    );
    trace.mark("old_policy_check_done");
    trace.mark("fork_open_started");
    let fork = Database::open(test_config::bounded_database_fixture(&root.join("fork"))).unwrap();
    trace.mark("fork_open_done");
    trace.mark("latest_open_started");
    let latest =
        Database::open(test_config::bounded_database_fixture(&root.join("latest"))).unwrap();
    trace.mark("latest_open_done");
    trace.mark("compare_policy_started");
    let pf = fork.current_object_policy(&admin, 30_000).unwrap();
    let pl = latest.current_object_policy(&admin, 30_000).unwrap();
    assert_eq!(pf.generation(), pl.generation());
    assert_eq!(pf.digest(), pl.digest());
    assert_ne!(
        pf.security_state(&fork).unwrap().digest(),
        pl.security_state(&latest).unwrap().digest()
    );
    trace.mark("compare_policy_done");
    trace.mark("fork_policy_check_started");
    assert!(
        matches!(fork.current_active_object_security(&admin,control(&fork,&source),30_000),Err(Error::Backpressure{code,..}) if code=="OBJECT_SECURITY_FLOOR_MISMATCH")
    );
    trace.mark("fork_policy_check_done");
    trace.mark("latest_policy_check_started");
    latest
        .current_active_object_security(&admin, control(&latest, &source), 30_000)
        .unwrap();
    trace.mark("latest_policy_check_done");
    trace.mark("latest_verify_started");
    assert_eq!(latest.verify().unwrap().commit_seq, 2);
    trace.mark("latest_verify_done");
    trace.mark("live_open_started");
    let live = Database::open(test_config::bounded_database_fixture(&root.join("db"))).unwrap();
    trace.mark("live_open_done");
    trace.mark("live_policy_check_started");
    live.current_active_object_security(&admin, control(&live, &source), 30_000)
        .unwrap();
    trace.mark("live_policy_check_done");
}

#[test]
fn real_concurrent_publication_during_provider_validation_cannot_publish_old_security_lease() {
    use cognivium_policy_floor::{FloorError, PolicyFloor, PolicyFloorProvider};
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    struct PausedProvider {
        base: Arc<PrivateFilePolicyFloors>,
        once: AtomicBool,
        entered: mpsc::Sender<()>,
        completed: Mutex<mpsc::Receiver<()>>,
    }
    impl std::fmt::Debug for PausedProvider {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PausedProvider { test seam }")
        }
    }
    impl PolicyFloorProvider for PausedProvider {
        fn current_floor(
            &self,
            tenant: &str,
            deadline: Instant,
        ) -> std::result::Result<PolicyFloor, FloorError> {
            self.base.current_floor(tenant, deadline)
        }
        fn verify_current(
            &self,
            tenant: &str,
            floor: &PolicyFloor,
            deadline: Instant,
        ) -> std::result::Result<(), FloorError> {
            self.base.verify_current(tenant, floor, deadline)?;
            // Test-only bounded handoff forces an actual concurrent WAL
            // transaction between provider and final database validation.
            if !self.once.swap(true, Ordering::AcqRel) {
                self.entered.send(()).map_err(|_| FloorError::Unavailable)?;
                self.completed
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(30))
                    .map_err(|_| FloorError::Unavailable)?;
            }
            Ok(())
        }
    }
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(test_config::bounded_database_fixture(
            &root.path().join("db"),
        ))
        .unwrap(),
    );
    let admin = principal("tenant-a", "admin-a", true);
    db.publish_object_policy(&admin, "first", &request("tenant-a", 1, None, "admin-a"))
        .unwrap();
    let local = db.current_object_policy(&admin, 30_000).unwrap();
    let source = root.path().join("floor.json");
    write(
        &source,
        floor(1, 1, local.digest(), local.security_state(&db).unwrap()),
    );
    let (enter_tx, enter_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let provider = Arc::new(PausedProvider {
        base: control(&db, &source),
        once: AtomicBool::new(false),
        entered: enter_tx,
        completed: Mutex::new(done_rx),
    });
    let writer = db.clone();
    let worker = std::thread::spawn(move || {
        enter_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        writer
            .publish_object_policy(
                &principal("tenant-a", "admin-a", true),
                "next",
                &request("tenant-a", 2, Some(1), "admin-a"),
            )
            .unwrap();
        done_tx.send(()).unwrap();
    });
    let result = db.current_active_object_security(&admin, provider, 30_000);
    worker.join().unwrap();
    assert!(
        matches!(result,Err(Error::CodedConflict{code,..}) if code=="OBJECT_POLICY_GENERATION_CHANGED")
    );
    assert_eq!(
        db.current_object_policy(&admin, 30_000)
            .unwrap()
            .security_state(&db)
            .unwrap()
            .generation(),
        2
    );
}
