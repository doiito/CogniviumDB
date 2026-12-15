use super::*;

#[test]
fn encrypted_history_partial_prefix_reopens_and_continues_from_actual_independent_floor() {
    let f = fixture(true);
    populate(&f, 513);
    let mut job = prepare(&f);
    let chunk = job.next_chunk(&f.db).unwrap().unwrap();
    assert_eq!(chunk.proof(&f.db).unwrap().steps().len(), 256);
    job.publish_chunk(&f.db, &f.source, chunk).unwrap();
    let stale = job.next_chunk(&f.db).unwrap().unwrap();
    let old_privilege = f.db.trusted_host_security_history_maintenance();
    let target = state(&f.db, "admin-a");
    let Fixture {
        root,
        db,
        source,
        path,
    } = f;
    let config = db.config.clone();
    drop(job);
    drop(source);
    drop(db);
    let db = Arc::new(EncryptedDatabase::open(config, runtime()).unwrap());
    assert_eq!(state(&db, "admin-a"), target);
    assert!(stale.proof(&db).is_err());
    let source = db
        .open_object_security_anchor_source(
            &path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(
        db.prepare_object_security_history(
            &old_privilege,
            &admin(),
            &authority(),
            source.clone(),
            work()
        )
        .is_err()
    );
    let f = Fixture {
        root,
        db,
        source,
        path,
    };
    let mut resumed = prepare(&f);
    assert_eq!(
        (resumed.stats().successors, resumed.stats().chunks),
        (257, 2)
    );
    assert_eq!(finish(&f, &mut resumed), [256, 1]);
}

#[test]
fn encrypted_history_source_failure_same_head_epoch_and_real_expiry_poison_old_recipes() {
    let f = fixture(true);
    populate(&f, 2);
    let mut old = prepare(&f);
    let head = head_path(&f);
    let saved = f.root.path().join("saved-history-head");
    fs::rename(&head, &saved).unwrap();
    assert!(f.source.refresh_tenant("tenant-a", &mut work()).is_err());
    fs::rename(saved, head).unwrap();
    f.source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(old.next_chunk(&f.db).is_err());
    let short =
        f.db.open_object_security_anchor_source(
            &f.path,
            &authority(),
            Duration::from_secs(1),
            &mut work(),
        )
        .unwrap();
    short.refresh_tenant("tenant-a", &mut work()).unwrap();
    let mut expiry = prepare_with(&f.db, short.clone(), work()).unwrap();
    std::thread::sleep(Duration::from_millis(1100));
    assert!(expiry.next_chunk(&f.db).is_err());
    short.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(expiry.next_chunk(&f.db).is_err());
    let mut current = prepare(&f);
    assert_eq!(finish(&f, &mut current), [2]);
}

#[test]
fn encrypted_history_source_ahead_of_actual_restored_native_history_cannot_be_rebased() {
    let f = fixture(true);
    let backup = f.root.path().join("history-old-backup");
    f.db.backup(&backup).unwrap();
    populate(&f, 2);
    let mut job = prepare(&f);
    finish(&f, &mut job);
    let before = fs::read(head_path(&f)).unwrap();
    let restored = config(&f.root.path().join("history-restored"));
    EncryptedDatabase::restore(&backup, restored.clone(), runtime()).unwrap();
    let db = EncryptedDatabase::open(restored, runtime()).unwrap();
    let source = db
        .open_object_security_anchor_source(
            &f.path,
            &authority(),
            Duration::from_secs(30),
            &mut work(),
        )
        .unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert!(prepare_with(&db, source, work()).is_err());
    assert_eq!(fs::read(head_path(&f)).unwrap(), before);
}
