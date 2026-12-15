use super::*;
use cognivium_wal::{FaultAction, FaultPoint};

fn complete(point: FaultPoint) -> bool {
    matches!(
        point,
        FaultPoint::FrameWritten
            | FaultPoint::BeforeDataSync
            | FaultPoint::DataSynced
            | FaultPoint::BeforeInstall
            | FaultPoint::Installed
    )
}
fn baseline(root: &Path, linked: bool) {
    let db = Database::open(test_config::bounded_database_fixture(root)).unwrap();
    seed(&db);
    if linked {
        db.bind_object_security_anchor(&operator(), &authority(), "first-bind", 30_000)
            .unwrap();
    }
}
fn attempt(db: &Database, linked: bool) -> Result<ManagedWriteResponse> {
    if linked {
        let doc=json!({"format":"cognivium.object-policy.v1","tenant":"tenant-a","generation":2,"rules":[{"id":"operator","effect":"allow","actions":["security.policy.manage"],"selector":{"subjects":["operator"],"kinds":["security_policy"]},"fields":{"all":true,"names":[]}}]}).to_string();
        db.publish_object_policy(
            &operator(),
            "next-linked",
            &ObjectPolicyPublishRequest {
                document: doc,
                expected_generation: Some(1),
                deadline_ms: 30_000,
            },
        )
    } else {
        db.bind_object_security_anchor(&operator(), &authority(), "next-bind", 30_000)
            .map(|r| r.result)
    }
}
fn recovered(root: &Path, linked: bool, point: FaultPoint) {
    let db = Database::open(test_config::bounded_database_fixture(root)).unwrap();
    let base = if linked { 4 } else { 3 };
    assert_eq!(
        db.state.read().unwrap().commit_seq,
        base + u64::from(complete(point))
    );
    let state = security(&db);
    let head = db.state.read().unwrap().commit_seq;
    let snapshot =
        authority::AuthorityRepository::capture_authority(&db.storage, head, head).unwrap();
    assert_eq!(
        snapshot
            .security_history_link(
                "tenant-a",
                state.generation(),
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap()
            .unwrap()
            .current,
        state.chain_state()
    );
    assert!(
        snapshot
            .security_history_link(
                "tenant-a",
                state.generation() + 1,
                Deadline::after(Duration::from_secs(30))
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(state.generation(), base - 1 + u64::from(complete(point)));
    assert_ne!(
        state.labels_root(),
        cognivium_authenticated_map::empty_root()
    );
    assert_eq!(
        db.state
            .read()
            .unwrap()
            .object_policies
            .anchor_authority("tenant-a")
            .unwrap()
            .is_some(),
        linked || complete(point)
    );
    let response = attempt(&db, linked).unwrap();
    assert_eq!(response.commit_seq, base + 1);
    assert_eq!(response.idempotent_replay, complete(point));
    assert!(attempt(&db, linked).unwrap().idempotent_replay);
    assert_eq!(security(&db).generation(), base);
    assert!(
        db.state
            .read()
            .unwrap()
            .object_policies
            .anchor_authority("tenant-a")
            .unwrap()
            .is_some()
    );
    assert_eq!(
        db.audit("tenant-a", 0, 10).unwrap().len(),
        (base + 1) as usize
    );
    assert_eq!(
        db.outbox("tenant-a", 0, 10).unwrap().len(),
        (base + 1) as usize
    );
    assert_eq!(db.verify().unwrap().security_labels_checked, 1);
}
#[test]
fn binding_and_linked_policy_all_append_error_and_panic_boundaries_are_atomic() {
    for linked in [false, true] {
        for point in FaultPoint::APPEND {
            for action in [FaultAction::Error, FaultAction::Panic] {
                let root = tempfile::tempdir().unwrap();
                baseline(root.path(), linked);
                let db =
                    Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
                let old = db.current_object_policy(&operator(), 30_000).unwrap();
                let controller = db.wal_faults().unwrap();
                controller.arm(point, 1, action).unwrap();
                let result =
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| attempt(&db, linked)));
                match action {
                    FaultAction::Error => assert!(result.unwrap().is_err()),
                    FaultAction::Panic => assert!(result.is_err()),
                    FaultAction::Exit => unreachable!(),
                }
                assert!(controller.was_triggered());
                assert!(!db.is_ready());
                assert!(matches!(
                    old.verify_current(&db),
                    Err(Error::RecoveryRequired { .. })
                ));
                assert_eq!(
                    db.state.read().unwrap().commit_seq,
                    if linked { 4 } else { 3 }
                );
                drop(old);
                drop(db);
                recovered(root.path(), linked, point);
            }
        }
    }
}
#[test]
fn binding_and_linked_policy_all_append_independent_exit86_boundaries_are_atomic() {
    const ROOT: &str = "COGNIVIUM_ANCHOR_FAULT_ROOT";
    const INDEX: &str = "COGNIVIUM_ANCHOR_FAULT_INDEX";
    const LINKED: &str = "COGNIVIUM_ANCHOR_FAULT_LINKED";
    if let Some(root) = std::env::var_os(ROOT) {
        let index = std::env::var(INDEX).unwrap().parse::<usize>().unwrap();
        let linked = std::env::var(LINKED).unwrap() == "true";
        let db = Database::open(test_config::bounded_database_fixture(Path::new(&root))).unwrap();
        db.wal_faults()
            .unwrap()
            .arm(FaultPoint::APPEND[index], 1, FaultAction::Exit)
            .unwrap();
        let _ = attempt(&db, linked);
        std::process::exit(91);
    }
    for linked in [false, true] {
        for (index, point) in FaultPoint::APPEND.into_iter().enumerate() {
            let root = tempfile::tempdir().unwrap();
            baseline(root.path(), linked);
            let status=cognivium_testkit::process::run(std::process::Command::new(std::env::current_exe().unwrap()).args(["--exact","engine::object_labels::tests::security_anchor::faults::binding_and_linked_policy_all_append_independent_exit86_boundaries_are_atomic","--nocapture"]).env(ROOT,root.path()).env(INDEX,index.to_string()).env(LINKED,linked.to_string())).unwrap();
            assert_eq!(status.code(), Some(86));
            recovered(root.path(), linked, point);
        }
    }
}
