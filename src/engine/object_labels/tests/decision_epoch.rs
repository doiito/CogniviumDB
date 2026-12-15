use super::*;

fn states(db: &Database) -> (ObjectSecurityState, ObjectSecurityState) {
    let state = db.state.read().unwrap();
    (
        state
            .object_policies
            .security_state("tenant-a")
            .unwrap()
            .unwrap(),
        state
            .object_policies
            .decision_epoch("tenant-a")
            .unwrap()
            .unwrap(),
    )
}

#[test]
fn policy_and_manual_labels_advance_decision_epoch_while_business_writes_do_not() {
    let root = tempfile::tempdir().unwrap();
    let config = test_config::bounded_database_fixture(&root.path().join("db"));
    let db = Database::open(config.clone()).unwrap();
    policy(&db, 1, None, true);
    let first = states(&db);
    assert_eq!(first.0, first.1);

    let business = resource(&db, None);
    assert_eq!(states(&db), first);

    db.update_object_labels(
        &admin(),
        "epoch-manual-label",
        &request(1, business.commit_seq, None, false),
    )
    .unwrap();
    let labeled = states(&db);
    assert_ne!(labeled.0, first.0);
    assert_eq!(labeled.0, labeled.1);

    resource(&db, Some(1));
    assert_eq!(states(&db), labeled);

    policy(&db, 2, Some(1), false);
    let changed = states(&db);
    assert_ne!(changed.0, labeled.0);
    assert_eq!(changed.0, changed.1);
    db.verify().unwrap();

    db.checkpoint().unwrap();
    let backup_root = tempfile::tempdir().unwrap();
    let backup = backup_root.path().join("backup");
    db.backup(&backup).unwrap();
    drop(db);
    for directory in [config.data_dir, backup] {
        let reopened = Database::open(test_config::bounded_database_fixture(&directory)).unwrap();
        assert_eq!(states(&reopened), changed);
        reopened.verify().unwrap();
    }
}
