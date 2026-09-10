use super::*;

#[test]
fn wal_initialization_missing_active_state_is_never_silently_recreated() {
    for missing in ["wal", "wal/MANIFEST.json", "wal/WAL-000001.log", "CURRENT"] {
        let directory = tempfile::tempdir().unwrap();
        let config = DatabaseConfig::new(directory.path());
        let db = Database::open(config.clone()).unwrap();
        db.ingest("t", "acknowledged", tests::input()).unwrap();
        drop(db);
        let path = directory.path().join(missing);
        fs::rename(&path, directory.path().join("saved-state")).unwrap();
        assert!(Database::open(config).is_err(), "{missing}");
        assert!(!path.exists(), "{missing} must not be recreated");
    }
}

#[test]
fn wal_initialization_root_marker_is_published_only_after_proven_empty_wal() {
    let directory = tempfile::tempdir().unwrap();
    let config = DatabaseConfig::new(directory.path());
    // Models a crash after the WAL publication but before either root pointer.
    drop(cognivium_wal::SegmentedWal::open(directory.path(), 1024).unwrap());
    assert!(!directory.path().join("FORMAT").exists());
    let db = Database::open(config.clone()).unwrap();
    assert_eq!(
        fs::read(directory.path().join("CURRENT")).unwrap(),
        b"wal/MANIFEST.json\n"
    );
    db.ingest("t", "acknowledged", tests::input()).unwrap();
    drop(db);
    fs::rename(
        directory.path().join("FORMAT"),
        directory.path().join("saved-format"),
    )
    .unwrap();
    let wal = fs::read(directory.path().join("wal/WAL-000001.log")).unwrap();
    assert!(Database::open(config).is_err());
    assert!(!directory.path().join("FORMAT").exists());
    assert_eq!(
        fs::read(directory.path().join("wal/WAL-000001.log")).unwrap(),
        wal
    );
}

#[test]
fn wal_initialization_kernel_lock_has_one_winner_and_releases_without_unlink() {
    let directory = tempfile::tempdir().unwrap();
    let start = Arc::new(std::sync::Barrier::new(32));
    let acquired = Arc::new(std::sync::Barrier::new(32));
    let mut threads = Vec::new();
    for _ in 0..32 {
        let path = directory.path().to_path_buf();
        let start = start.clone();
        let acquired = acquired.clone();
        threads.push(std::thread::spawn(move || {
            start.wait();
            let lock = DatabaseLock::acquire(&path);
            let won = lock.is_ok();
            if !won {
                assert!(matches!(lock.as_ref().unwrap_err(), Error::AlreadyOpen(_)));
            }
            acquired.wait(); // The winner retains its handle until every contender has tried.
            drop(lock);
            won
        }));
    }
    assert_eq!(
        threads
            .into_iter()
            .map(|thread| usize::from(thread.join().unwrap()))
            .sum::<usize>(),
        1
    );
    assert!(directory.path().join("LOCK").is_file());
    let lock = DatabaseLock::acquire(directory.path()).unwrap();
    assert!(DatabaseLock::acquire(directory.path()).is_err());
    drop(lock);
    assert!(DatabaseLock::acquire(directory.path()).is_ok());
}

#[cfg(unix)]
#[test]
fn wal_initialization_refuses_dangling_lock_and_root_metadata_symlinks() {
    use std::os::unix::fs::symlink;
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("foreign");
    symlink(&missing, directory.path().join("LOCK")).unwrap();
    assert!(Database::open(DatabaseConfig::new(directory.path())).is_err());
    assert!(!missing.exists());
    let empty = tempfile::tempdir().unwrap();
    symlink(
        empty.path().join("missing-format"),
        empty.path().join("FORMAT"),
    )
    .unwrap();
    assert!(Database::open(DatabaseConfig::new(empty.path())).is_err());
    assert!(
        fs::symlink_metadata(empty.path().join("FORMAT"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(!empty.path().join("wal").exists());
    for name in ["FORMAT", "CURRENT"] {
        let directory = tempfile::tempdir().unwrap();
        drop(Database::open(DatabaseConfig::new(directory.path())).unwrap());
        let path = directory.path().join(name);
        let saved = directory.path().join("saved-metadata");
        fs::rename(&path, &saved).unwrap();
        symlink(&saved, path).unwrap();
        assert!(Database::open(DatabaseConfig::new(directory.path())).is_err());
    }
}
