use super::*;
use cognivium_resource_governor::{
    DeviceIoGovernor, IoClass, IoGovernorConfig, IoRequest, WorkloadId,
};

fn root_governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 1,
        max_inflight_bytes: 8,
        max_request_bytes: 8,
        default_wait_millis: 10,
        ..Default::default()
    })
    .unwrap()
}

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
    let governor = DeviceIoGovernor::new(IoGovernorConfig {
        max_inflight_operations: 32,
        max_inflight_bytes: 32 * 8,
        max_request_bytes: 8,
        ..Default::default()
    })
    .unwrap();
    let start = Arc::new(std::sync::Barrier::new(32));
    let acquired = Arc::new(std::sync::Barrier::new(32));
    let mut threads = Vec::new();
    for _ in 0..32 {
        let path = directory.path().to_path_buf();
        let governor = governor.clone();
        let start = start.clone();
        let acquired = acquired.clone();
        threads.push(std::thread::spawn(move || {
            start.wait();
            let lock = DatabaseLock::acquire(&path, &governor, IoContext::commit_recovery());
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
    let lock =
        DatabaseLock::acquire(directory.path(), &governor, IoContext::commit_recovery()).unwrap();
    assert!(
        DatabaseLock::acquire(directory.path(), &governor, IoContext::commit_recovery()).is_err()
    );
    drop(lock);
    assert!(
        DatabaseLock::acquire(directory.path(), &governor, IoContext::commit_recovery()).is_ok()
    );
}

#[test]
fn writable_root_reopen_preserves_matching_lock_marker_and_still_syncs() {
    let directory = crate::engine::test_tempdir::tempdir().unwrap();
    let context = IoContext::commit_recovery();
    let marker = format!("{}\n", std::process::id());
    let path = directory.path().join("LOCK");
    fs::write(&path, marker.as_bytes()).unwrap();
    let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(86400);
    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(old)
        .unwrap();
    let governor = root_governor();
    let _lock = DatabaseLock::acquire(directory.path(), &governor, context).unwrap();
    assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), old);
    assert_eq!(fs::read(path).unwrap(), marker.as_bytes());
    let snapshot = governor.snapshot().unwrap();
    let io = &snapshot.classes[&IoClass::CommitRecovery];
    // Original open + fsync, plus C1's ten governed directory/LOCK identity
    // operations. The unchanged eight-byte cap permits only the bounded
    // compare; rewriting the matching marker would change bytes or mtime.
    assert_eq!(io.metadata_admitted_total, 12);
    assert_eq!(io.completed_bytes_total, marker.len() as u64);
    assert!(matches!(
        DatabaseLock::acquire(directory.path(), &governor, context),
        Err(Error::AlreadyOpen(_))
    ));
}

#[test]
fn writable_root_repairs_empty_same_length_and_oversized_lock_markers() {
    let directory = tempfile::tempdir().unwrap();
    let marker = format!("{}\n", std::process::id());
    let path = directory.path().join("LOCK");
    for old in [Vec::new(), vec![0xff; marker.len()], vec![b'x'; 64 * 1024]] {
        fs::write(&path, &old).unwrap();
        let governor = root_governor();
        let _lock =
            DatabaseLock::acquire(directory.path(), &governor, IoContext::commit_recovery())
                .unwrap();
        assert_eq!(fs::read(&path).unwrap(), marker.as_bytes());
        let snapshot = governor.snapshot().unwrap();
        let io = &snapshot.classes[&IoClass::CommitRecovery];
        let transfers = if old.len() == marker.len() { 2 } else { 1 };
        assert_eq!(io.completed_bytes_total, transfers * marker.len() as u64);
    }
}

#[test]
fn root_metadata_is_bounded_governed_and_retryable_from_current_prefix() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("database");
    let governor = root_governor();
    let context = IoContext::commit_recovery();
    create_data_directory(&root, &governor, context).unwrap();
    let lock = DatabaseLock::acquire(&root, &governor, context).unwrap();
    initialize_directory(&root, &governor, context).unwrap();
    assert_eq!(
        fs::read(root.join("FORMAT")).unwrap(),
        FORMAT_CONTENT.as_bytes()
    );
    assert_eq!(
        fs::read(root.join("CURRENT")).unwrap(),
        b"wal/MANIFEST.json\n"
    );
    let initialized = governor.snapshot().unwrap();
    let recovery = &initialized.classes[&IoClass::CommitRecovery];
    assert!(recovery.data_admitted_total > 4);
    assert!(recovery.metadata_admitted_total >= 10);
    assert_eq!(initialized.inflight_operations, 0);
    assert_eq!(initialized.inflight_bytes, 0);
    drop(lock);

    fs::remove_file(root.join("FORMAT")).unwrap();
    let retry = root_governor();
    let retry_lock = DatabaseLock::acquire(&root, &retry, context).unwrap();
    initialize_directory(&root, &retry, context).unwrap();
    validate_format(&root, &retry, context).unwrap();
    assert_eq!(
        fs::read(root.join("FORMAT")).unwrap(),
        FORMAT_CONTENT.as_bytes()
    );
    assert_eq!(
        fs::read(root.join("CURRENT")).unwrap(),
        b"wal/MANIFEST.json\n"
    );
    let retried = retry.snapshot().unwrap();
    assert!(retried.classes[&IoClass::CommitRecovery].completed_bytes_total > 0);
    assert_eq!(retried.inflight_operations, 0);
    assert_eq!(retried.inflight_bytes, 0);
    drop(retry_lock);
}

#[test]
fn root_metadata_invalid_partial_states_fail_closed() {
    let bad_current = tempfile::tempdir().unwrap();
    fs::write(bad_current.path().join("CURRENT"), b"other\n").unwrap();
    let governor = root_governor();
    assert!(matches!(
        initialize_directory(bad_current.path(), &governor, IoContext::commit_recovery()),
        Err(Error::IncompatibleFormat(_))
    ));
    assert!(!bad_current.path().join("FORMAT").exists());
    assert_eq!(
        fs::read(bad_current.path().join("CURRENT")).unwrap(),
        b"other\n"
    );

    let missing_current = tempfile::tempdir().unwrap();
    fs::write(
        missing_current.path().join("FORMAT"),
        FORMAT_CONTENT.as_bytes(),
    )
    .unwrap();
    assert!(matches!(
        validate_format(
            missing_current.path(),
            &governor,
            IoContext::commit_recovery()
        ),
        Err(Error::Io(_))
    ));
    assert!(!missing_current.path().join("CURRENT").exists());
}

#[test]
fn root_metadata_admission_timeout_does_not_create_directory() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("must-not-exist");
    let governor = root_governor();
    let held = governor
        .acquire_default(IoRequest::new(IoClass::CommitRecovery, WorkloadId(7), 1))
        .unwrap();
    let error = create_data_directory(&root, &governor, IoContext::commit_recovery()).unwrap_err();
    assert!(matches!(
        error,
        Error::Backpressure { ref code, .. } if code == "IO_ADMISSION_TIMEOUT"
    ));
    assert!(!root.exists());
    drop(held);
    let snapshot = governor.snapshot().unwrap();
    assert_eq!(snapshot.inflight_operations, 0);
    assert_eq!(snapshot.inflight_bytes, 0);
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
