//! Real kernel/namespace boundaries for the original exclusive root capability.
use super::*;
use cognivium_common::SharedMemoryBudget;
use std::os::unix::fs::MetadataExt;

#[test]
fn shared_root_cannot_gain_write_capability_before_or_after_generic_capture() {
    let input = Input::new();
    let governor = governor();
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
    let bytes = fs::read(input.path().join("LOCK")).unwrap();
    let mut root = acquire(&input, &governor, DatabaseLockMode::ExistingReadOnly);
    let memory = SharedMemoryBudget::new(4096);
    let initial = governor.snapshot().unwrap();
    for promoted in [false, true] {
        let read = promoted.then(|| lease(&mut root, &memory));
        let before = memory.usage();
        assert!(matches!(
            root.capture_exclusive_owned(&memory, Deadline::unbounded()),
            Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_EXCLUSIVE_REQUIRED"
        ));
        assert_eq!(memory.usage(), before);
        assert_eq!(governor.snapshot().unwrap(), initial);
        assert_eq!(fs::read(input.path().join("LOCK")).unwrap(), bytes);
        drop(read);
    }
    drop(root);
    assert_eq!(memory.usage().used, 0);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn original_directory_and_lock_outlive_owner_even_when_path_is_replaced() {
    let input = Input::new();
    let path = input.path().join("original");
    let moved = input.path().join("moved");
    fs::create_dir(&path).unwrap();
    let governor = governor();
    let mut root = DatabaseLock::acquire(&path, &governor, IoContext::commit_recovery()).unwrap();
    let memory = SharedMemoryBudget::new(4096);
    let initial = governor.snapshot().unwrap();
    let phase = root
        .capture_exclusive_owned(&memory, Deadline::unbounded())
        .unwrap();
    phase.require_owner(&root).unwrap();
    assert_eq!(governor.snapshot().unwrap(), initial);
    let original = phase.directory().metadata().unwrap();
    fs::rename(&path, &moved).unwrap();
    fs::create_dir(&path).unwrap();
    let replacement = fs::metadata(&path).unwrap();
    assert_ne!(
        (original.dev(), original.ino()),
        (replacement.dev(), replacement.ino())
    );
    drop(root);
    assert!(matches!(
        DatabaseLock::acquire(&moved, &governor, IoContext::commit_recovery()),
        Err(Error::AlreadyOpen(_))
    ));
    std::thread::spawn(move || {
        use std::io::Write;
        let fd = rustix::fs::openat(
            phase.directory(),
            "original-capability-probe",
            rustix::fs::OFlags::WRONLY
                | rustix::fs::OFlags::CREATE
                | rustix::fs::OFlags::EXCL
                | rustix::fs::OFlags::CLOEXEC,
            rustix::fs::Mode::from_raw_mode(0o600),
        )
        .unwrap();
        std::fs::File::from(fd).write_all(b"original").unwrap();
        drop(phase);
    })
    .join()
    .unwrap();
    assert_eq!(
        fs::read(moved.join("original-capability-probe")).unwrap(),
        b"original"
    );
    assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
    assert_eq!(memory.usage().used, 0);
    drop(DatabaseLock::acquire(&moved, &governor, IoContext::commit_recovery()).unwrap());
}

#[test]
fn exclusive_admission_keeps_original_deadline_parent_and_owner_without_io() {
    let input = Input::new();
    let other_input = Input::new();
    let governor = governor();
    let mut root = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let measuring = SharedMemoryBudget::new(4096);
    let phase = root
        .capture_exclusive_owned(&measuring, Deadline::unbounded())
        .unwrap();
    let charge = measuring.usage().used;
    drop(phase);
    drop(root);
    assert_eq!(measuring.usage().used, 0);
    let mut root = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let other = acquire(&other_input, &governor, DatabaseLockMode::WritableOwner);
    let parent = SharedMemoryBudget::new(charge + 16);
    let memory = parent.child(charge);
    let short = SharedMemoryBudget::new(charge - 1);
    let before = governor.snapshot().unwrap();
    assert!(matches!(
        root.capture_exclusive_owned(&short, Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    let pressure = parent.reserve(17).unwrap();
    assert!(matches!(
        root.capture_exclusive_owned(&memory, Deadline::unbounded()),
        Err(Error::Backpressure { .. })
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(root._lock.as_file_mut().is_ok());
    assert!(matches!(
        root.capture_exclusive_owned(&memory, Deadline::at(std::time::Instant::now())),
        Err(Error::DeadlineExceeded)
    ));
    drop(pressure);
    let phase = root
        .capture_exclusive_owned(&memory, Deadline::unbounded())
        .unwrap();
    assert_eq!(memory.usage().used, charge);
    phase.require_owner(&root).unwrap();
    assert!(
        matches!(phase.require_owner(&other), Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_LEASE_OWNER")
    );
    let foreign = SharedMemoryBudget::new(4096);
    assert!(
        matches!(root.capture_exclusive_owned(&foreign, Deadline::unbounded()), Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_LEASE_ACCOUNT")
    );
    assert_eq!(foreign.usage().used, 0);
    assert_eq!(short.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap(), before);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _phase = phase;
        panic!("exclusive root phase unwind");
    }));
    assert!(panic.is_err());
    assert_eq!(memory.usage().used, charge);
    drop(root);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn lock_open_uses_original_directory_and_alias_validation_refuses_replacement() {
    let input = Input::new();
    let path = input.path().join("original");
    let moved = input.path().join("moved");
    fs::create_dir(&path).unwrap();
    let governor = governor();
    let context = IoContext::commit_recovery();
    let directory = RootDirectory::open(&path, &governor, context).unwrap();
    fs::rename(&path, &moved).unwrap();
    fs::create_dir(&path).unwrap();
    let file = directory
        .open_lock(
            &path.join("LOCK"),
            DatabaseLockMode::WritableOwner,
            &governor,
            context,
        )
        .unwrap();
    directory.require_lock(&file, &governor, context).unwrap();
    assert!(moved.join("LOCK").is_file());
    assert!(!path.join("LOCK").exists());
    assert!(matches!(
        directory.require_named(&path, &governor, context),
        Err(Error::Conflict(_))
    ));
    directory.require_named(&moved, &governor, context).unwrap();
}

#[test]
fn relative_lock_open_refuses_links_and_non_regular_files_without_blocking() {
    let input = Input::new();
    let governor = governor();
    let context = IoContext::commit_recovery();
    let directory = RootDirectory::open(input.path(), &governor, context).unwrap();
    let target = input.path().join("unrelated");
    let lock = input.path().join("LOCK");
    fs::write(&target, b"unchanged").unwrap();
    std::os::unix::fs::symlink(&target, &lock).unwrap();
    for mode in [
        DatabaseLockMode::WritableOwner,
        DatabaseLockMode::ExistingReadOnly,
    ] {
        assert!(
            directory
                .open_lock(&lock, mode, &governor, context)
                .is_err()
        );
        assert_eq!(fs::read(&target).unwrap(), b"unchanged");
    }
    fs::remove_file(&lock).unwrap();
    rustix::fs::mknodat(
        rustix::fs::CWD,
        &lock,
        rustix::fs::FileType::Fifo,
        rustix::fs::Mode::from_raw_mode(0o600),
        0,
    )
    .unwrap();
    for mode in [
        DatabaseLockMode::WritableOwner,
        DatabaseLockMode::ExistingReadOnly,
    ] {
        assert!(matches!(
            directory.open_lock(&lock, mode, &governor, context),
            Err(Error::InvalidInput(_))
        ));
    }
}
