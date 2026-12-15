use super::*;
use cognivium_policy_floor::PrivateFilePolicyFloors;
use cognivium_policy_floor::{FloorError, PolicyFloor, PolicyFloorProvider};

fn work() -> ResourceBudget {
    ResourceBudget::new(
        4096,
        32 * 1024 * 1024,
        Deadline::after(Duration::from_secs(30)),
    )
}
fn write_floor(
    path: &Path,
    catalog: u64,
    policy: u64,
    digest: [u8; 32],
    state: ObjectSecurityState,
) {
    let value = json!({"schema_version":2,"authority":"control-a","catalog_generation":catalog,
        "floors":[{"tenant":"tenant-a","policy_generation":policy,
            "policy_digest":blake3::Hash::from_bytes(digest).to_hex().to_string(),
            "security_generation":state.generation(),
            "security_digest":blake3::Hash::from_bytes(state.digest()).to_hex().to_string()}]});
    std::fs::write(path, value.to_string()).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}
fn provider(db: &Database, path: &Path) -> Arc<PrivateFilePolicyFloors> {
    db.private_file_object_policy_floors(path, "control-a", Duration::from_secs(30), 30_000)
        .unwrap()
}

#[test]
fn actual_native_policy_label_binding_and_linked_history_prove_after_reopen() {
    for checkpoint in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = test_config::bounded_database_fixture(&root.path().join("db"));
        let db = Database::open(config.clone()).unwrap();
        policy(&db, 1, None, true);
        let first_policy = db.current_object_policy(&operator(), 30_000).unwrap();
        let first = first_policy.security_state(&db).unwrap();
        let source = root.path().join("floor.json");
        write_floor(&source, 1, 1, first_policy.digest(), first);
        seed(&db);
        db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
            .unwrap();
        let unrelated: ResourceWriteRequest = serde_json::from_value(json!({
            "id":"unrelated", "payload":{"kind":"resource","iri":"urn:unrelated","scope":"test"}
        }))
        .unwrap();
        db.upsert_resource("tenant-b", "unrelated", &unrelated)
            .unwrap();
        policy(&db, 2, Some(1), true);
        db.update_object_labels(&admin(), "revoke", &request(1, 2, Some(1), true))
            .unwrap();
        let current = security(&db);
        if checkpoint {
            db.checkpoint().unwrap();
        }
        drop(first_policy);
        drop(db);
        let db = Database::open(config).unwrap();
        assert_eq!(security(&db), current);
        let control = provider(&db, &source);
        let prepared = db
            .prepare_object_security_succession(
                &operator(),
                &authority(),
                control.clone(),
                &mut work(),
                30_000,
            )
            .unwrap();
        let proof = prepared.proof(&db).unwrap();
        assert_eq!(proof.base().unwrap().digest, first.digest());
        assert_eq!(proof.target().digest, current.digest());
        assert_eq!(
            proof
                .steps()
                .iter()
                .map(|s| s.commit_seq)
                .collect::<Vec<_>>(),
            [3, 4, 6, 7]
        );
        assert_eq!(prepared.policy_generation(), 2);
        assert!(
            db.current_active_object_security(&operator(), control, 30_000)
                .is_err()
        );
    }
}

#[test]
fn native_receipts_fence_foreign_instances_authority_sources_and_local_progress() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(
        &root.path().join("db"),
    ))
    .unwrap();
    seed(&db);
    let old = db.current_object_policy(&operator(), 30_000).unwrap();
    let source = root.path().join("floor.json");
    write_floor(
        &source,
        1,
        1,
        old.digest(),
        old.security_state(&db).unwrap(),
    );
    let control = provider(&db, &source);
    assert!(
        db.prepare_object_security_succession(
            &operator(),
            &authority(),
            control.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    let prepared = db
        .prepare_object_security_succession(
            &operator(),
            &authority(),
            control.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    let another = Database::open(test_config::bounded_database_fixture(
        &root.path().join("another"),
    ))
    .unwrap();
    assert!(prepared.proof(&another).is_err());
    let wrong = ObjectSecurityAnchorAuthority::trusted_host("wrong-authority").unwrap();
    assert!(
        db.prepare_object_security_succession(
            &operator(),
            &wrong,
            control.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    let unprivileged =
        ObjectPolicyPrincipal::authenticated("tenant-a", "stranger", 7, [0x51; 32], scope(None))
            .unwrap();
    assert!(matches!(
        db.prepare_object_security_succession(
            &unprivileged,
            &authority(),
            control.clone(),
            &mut work(),
            30_000
        ),
        Err(Error::Forbidden)
    ));
    let target = security(&db);
    write_floor(&source, 2, 1, prepared.policy_digest(), target);
    control
        .refresh(Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert!(prepared.proof(&db).is_err());
    let same = db
        .prepare_object_security_succession(
            &operator(),
            &authority(),
            control.clone(),
            &mut work(),
            30_000,
        )
        .unwrap();
    assert!(same.proof(&db).unwrap().steps().is_empty());
    std::fs::write(&source, "{bad").unwrap();
    assert!(
        control
            .refresh(Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    assert!(same.proof(&db).is_err());
    write_floor(&source, 2, 1, prepared.policy_digest(), target);
    control
        .refresh(Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert!(same.proof(&db).is_err());
    let fresh = db
        .prepare_object_security_succession(&operator(), &authority(), control, &mut work(), 30_000)
        .unwrap();
    db.update_object_labels(&admin(), "changed", &request(1, 2, Some(1), true))
        .unwrap();
    assert!(fresh.proof(&db).is_err());
}

struct ProgressDuringVerification {
    db: Arc<Database>,
    provider: Arc<PrivateFilePolicyFloors>,
    fired: AtomicBool,
}
impl std::fmt::Debug for ProgressDuringVerification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgressDuringVerification")
            .finish_non_exhaustive()
    }
}
impl PolicyFloorProvider for ProgressDuringVerification {
    fn current_floor(
        &self,
        tenant: &str,
        deadline: Instant,
    ) -> std::result::Result<PolicyFloor, FloorError> {
        self.provider.current_floor(tenant, deadline)
    }
    fn verify_current(
        &self,
        tenant: &str,
        floor: &PolicyFloor,
        deadline: Instant,
    ) -> std::result::Result<(), FloorError> {
        if !self.fired.swap(true, Ordering::AcqRel) {
            // This native write must acquire both the commit gate and state
            // lock. Success proves neither was held across the provider call.
            self.db
                .update_object_labels(&admin(), "during-provider", &request(1, 2, Some(1), true))
                .unwrap();
        }
        self.provider.verify_current(tenant, floor, deadline)
    }
}

#[test]
fn provider_call_can_commit_and_final_local_fence_rejects_the_prepared_old_head() {
    let root = tempfile::tempdir().unwrap();
    let db = Arc::new(
        Database::open(test_config::bounded_database_fixture(
            &root.path().join("db"),
        ))
        .unwrap(),
    );
    seed(&db);
    let old = db.current_object_policy(&operator(), 30_000).unwrap();
    let source = root.path().join("floor.json");
    write_floor(
        &source,
        1,
        1,
        old.digest(),
        old.security_state(&db).unwrap(),
    );
    db.bind_object_security_anchor(&operator(), &authority(), "bind", 30_000)
        .unwrap();
    let provider = Arc::new(ProgressDuringVerification {
        db: db.clone(),
        provider: provider(&db, &source),
        fired: AtomicBool::new(false),
    });
    assert!(
        db.prepare_object_security_succession(
            &operator(),
            &authority(),
            provider.clone(),
            &mut work(),
            30_000
        )
        .is_err()
    );
    assert!(provider.fired.load(Ordering::Acquire));
    assert_eq!(security(&db).commit_seq(), 5);
    assert!(
        db.current_object_labels(&admin(), &request(1, 2, None, false).target, 30_000)
            .unwrap()
            .labels(&db)
            .unwrap()
            .metadata
            .denied
    );
}
