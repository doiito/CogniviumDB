use super::*;

fn constrained(target: ObjectLabelTarget) -> ObjectLabelPrincipal {
    let mut scope = label_scope(Some("A"));
    scope.constraints = ObjectLabelConstraints {
        targets: Some(vec![target]),
        sources: Some(BTreeSet::from(["verified-source".into()])),
        classifications: Some(BTreeSet::from(["internal".into()])),
    };
    ObjectLabelPrincipal::authenticated(
        "tenant-a",
        "manager",
        7,
        [0x51; 32],
        ObjectLabelCapabilities {
            read: true,
            manage: true,
        },
        scope,
    )
    .unwrap()
}

#[test]
fn object_source_classification_and_expiry_constraints_survive_management_and_replay() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    let initial = request(1, object.commit_seq, None, false);
    db.update_object_labels(&admin(), "initial", &initial)
        .unwrap();
    let manager = constrained(initial.target.clone());
    let next = request(1, object.commit_seq, Some(1), true);
    db.update_object_labels(&manager, "scoped", &next).unwrap();
    assert!(
        db.update_object_labels(&constrained(initial.target.clone()), "scoped", &next)
            .unwrap()
            .result
            .idempotent_replay
    );
    for field in 0..3 {
        let mut wrong = request(1, object.commit_seq, Some(2), false);
        match field {
            0 => wrong.target.id = "ungranted".into(),
            1 => wrong.metadata.source = Some("ungranted-source".into()),
            2 => wrong.metadata.classification = Some("public".into()),
            _ => unreachable!(),
        }
        assert!(matches!(
            db.update_object_labels(&manager, "wrong-scope", &wrong),
            Err(Error::Forbidden)
        ));
    }
    let mut scope = label_scope(Some("A"));
    scope.expires_at = Deadline::after(Duration::from_millis(20));
    let expired = ObjectLabelPrincipal::authenticated(
        "tenant-a",
        "manager",
        7,
        [0x51; 32],
        ObjectLabelCapabilities {
            read: true,
            manage: true,
        },
        scope,
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(30));
    assert!(matches!(
        db.update_object_labels(&expired, "scoped", &next),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.current_object_labels(&expired, &initial.target, 30_000),
        Err(Error::Forbidden)
    ));
    let before = db.state.read().unwrap().commit_seq;
    let mut empty = label_scope(None);
    empty.constraints.targets = Some(Vec::new());
    let empty =
        ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [0x51; 32], empty).unwrap();
    assert!(matches!(
        db.update_object_labels(&empty, "initial", &initial),
        Err(Error::Forbidden)
    ));
    assert_eq!(db.state.read().unwrap().commit_seq, before);
}

#[test]
fn old_metadata_constraints_cannot_be_replaced_by_in_scope_new_metadata() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(test_config::bounded_database_fixture(root.path())).unwrap();
    policy(&db, 1, None, true);
    let object = resource(&db, None);
    let mut initial = request(1, object.commit_seq, None, false);
    initial.metadata.classification = Some("secret".into());
    db.update_object_labels(&admin(), "initial", &initial)
        .unwrap();
    let manager = constrained(initial.target.clone());
    let next = request(1, object.commit_seq, Some(1), false);
    assert!(matches!(
        db.update_object_labels(&manager, "downgrade", &next),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        db.current_object_labels(&manager, &initial.target, 30_000),
        Err(Error::Forbidden)
    ));
    assert_eq!(
        db.current_object_labels(&admin(), &initial.target, 30_000)
            .unwrap()
            .labels(&db)
            .unwrap()
            .metadata
            .classification
            .as_deref(),
        Some("secret")
    );
}

#[test]
fn constrained_principal_is_bounded_canonical_and_never_accepts_unbounded_expiry() {
    let target = ObjectLabelTarget {
        kind: ObjectKind::Resource,
        id: "r".into(),
    };
    let mut scope = label_scope(None);
    scope.constraints.targets = Some(vec![target.clone(), target.clone()]);
    let principal =
        ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [1; 32], scope).unwrap();
    assert_eq!(principal.constraints.targets.as_ref().unwrap(), &[target]);
    let mut scope = label_scope(None);
    scope.expires_at = Deadline::unbounded();
    assert!(ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [1; 32], scope).is_err());
    let mut scope = label_scope(None);
    scope.constraints.sources = Some((0..33).map(|x| x.to_string()).collect());
    assert!(ObjectLabelPrincipal::bootstrap("tenant-a", "label-admin", 7, [1; 32], scope).is_err());
}
