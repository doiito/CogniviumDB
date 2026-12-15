use super::*;
use cognivium_resource_governor::IoGovernorConfig;
use std::process::Command;

#[cfg(unix)]
#[path = "root_lease_tests/exclusive.rs"]
mod exclusive;

struct Input(Option<tempfile::TempDir>);
impl Input {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }
    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}
impl Drop for Input {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(directory) = self.0.take()
        {
            eprintln!("Root lease retained_failure_root={:?}", directory.keep());
        }
    }
}

fn governor() -> DeviceIoGovernor {
    DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap()
}

fn acquire(input: &Input, governor: &DeviceIoGovernor, mode: DatabaseLockMode) -> DatabaseLock {
    DatabaseLock::acquire_with_mode(input.path(), governor, IoContext::commit_recovery(), mode)
        .unwrap()
}

fn blocked(input: &Input, governor: &DeviceIoGovernor) {
    for mode in [
        DatabaseLockMode::WritableOwner,
        DatabaseLockMode::ExistingReadOnly,
    ] {
        assert!(matches!(
            DatabaseLock::acquire_with_mode(
                input.path(),
                governor,
                IoContext::commit_recovery(),
                mode
            ),
            Err(Error::AlreadyOpen(_))
        ));
    }
}

fn lease(
    root: &mut DatabaseLock,
    memory: &cognivium_common::SharedMemoryBudget,
) -> DatabaseRootLease {
    root.capture_owned(memory, Deadline::unbounded()).unwrap()
}

#[test]
fn owned_phase_keeps_original_database_root_exclusive_after_database_owner_drop() {
    let input = Input::new();
    let governor = governor();
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let mut owner =
        DatabaseLock::acquire(input.path(), &governor, IoContext::commit_recovery()).unwrap();
    let phase = lease(&mut owner, &memory);
    drop(owner);
    let contender = DatabaseLock::acquire(input.path(), &governor, IoContext::commit_recovery());
    let still_locked = matches!(contender, Err(Error::AlreadyOpen(_)));
    drop(contender);
    drop(phase);
    assert!(
        still_locked,
        "an outstanding owned phase must retain the source database root lock"
    );
    assert_eq!(memory.usage().used, 0);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn promotion_and_repeated_clones_share_one_charge_without_io_or_mutable_file_access() {
    let input = Input::new();
    let governor = governor();
    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let initial = governor.snapshot().unwrap();
    let first = lease(&mut owner, &memory);
    let charged = memory.usage();
    assert!(charged.used > 0);
    let second = lease(&mut owner, &memory);
    let clone = first.clone();
    first.require_owner(&owner).unwrap();
    second.require_owner(&owner).unwrap();
    let debug = format!("{first:?} {owner:?}");
    assert!(!debug.contains(input.path().to_str().unwrap()));
    assert!(!debug.contains("fd:"));
    assert!(owner._lock.as_file_mut().is_err());
    assert_eq!(memory.usage(), charged);
    assert_eq!(governor.snapshot().unwrap(), initial);
    drop(first);
    drop(second);
    drop(clone);
    assert_eq!(memory.usage(), charged);
    blocked(&input, &governor);
    // The root still owns the same funded shared guard after every phase ends.
    drop(owner);
    assert_eq!(memory.usage().used, 0);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn root_lease_short_exact_and_original_parent_pressure_never_release_the_raw_guard() {
    let input = Input::new();
    let governor = governor();
    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let measuring = cognivium_common::SharedMemoryBudget::new(4096);
    let phase = lease(&mut owner, &measuring);
    let charge = measuring.usage().used;
    drop(phase);
    drop(owner);
    assert_eq!(measuring.usage().used, 0);

    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let short = cognivium_common::SharedMemoryBudget::new(charge - 1);
    assert!(matches!(
        owner.capture_owned(&short, Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(short.usage().used, 0);
    assert!(owner._lock.as_file_mut().is_ok());
    blocked(&input, &governor);

    let parent = cognivium_common::SharedMemoryBudget::new(charge + 16);
    let original = parent.child(charge);
    let pressure = parent.reserve(17).unwrap();
    assert!(matches!(
        owner.capture_owned(&original, Deadline::unbounded()),
        Err(Error::Backpressure { ref code, .. }) if code == "MEMORY_BUDGET_EXCEEDED"
    ));
    assert_eq!(original.usage().used, 0);
    assert_eq!(parent.usage().used, 17);
    blocked(&input, &governor);
    drop(pressure);
    let phase = lease(&mut owner, &original);
    assert_eq!(original.usage().used, charge);
    assert_eq!(parent.usage().used, charge);
    drop(owner);
    blocked(&input, &governor);
    drop(phase);
    assert_eq!(original.usage().used, 0);
    assert_eq!(parent.usage().used, 0);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn expired_capture_and_foreign_account_or_root_leave_original_ownership_unchanged() {
    let input = Input::new();
    let other_input = Input::new();
    let governor = governor();
    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let mut other = acquire(&other_input, &governor, DatabaseLockMode::WritableOwner);
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let foreign = cognivium_common::SharedMemoryBudget::new(4096);
    let expired = Deadline::at(std::time::Instant::now());
    let before = governor.snapshot().unwrap();
    assert!(matches!(
        owner.capture_owned(&memory, expired),
        Err(Error::DeadlineExceeded)
    ));
    assert_eq!(memory.usage().used, 0);
    assert!(owner._lock.as_file_mut().is_ok());
    let phase = lease(&mut owner, &memory);
    phase.require_owner(&owner).unwrap();
    assert!(
        matches!(phase.require_owner(&other), Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_LEASE_OWNER")
    );
    let other_phase = lease(&mut other, &foreign);
    let charged = memory.usage();
    let foreign_charged = foreign.usage();
    assert!(
        matches!(owner.capture_owned(&foreign, Deadline::unbounded()), Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_LEASE_ACCOUNT")
    );
    let child = memory.child(4096);
    assert!(
        matches!(owner.capture_owned(&child, Deadline::unbounded()), Err(Error::CodedConflict { ref code, .. }) if code == "DATABASE_ROOT_LEASE_ACCOUNT")
    );
    assert!(matches!(
        owner.capture_owned(&memory, expired),
        Err(Error::DeadlineExceeded)
    ));
    assert!(phase.require_owner(&other).is_err());
    assert!(other_phase.require_owner(&owner).is_err());
    assert_eq!(memory.usage(), charged);
    assert_eq!(foreign.usage(), foreign_charged);
    assert_eq!(child.usage().used, 0);
    assert_eq!(governor.snapshot().unwrap(), before);
    blocked(&input, &governor);
    blocked(&other_input, &governor);
}

#[test]
fn readonly_root_lease_preserves_shared_mode_and_never_rewrites_lock_contents() {
    let input = Input::new();
    let governor = governor();
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
    let lock_bytes = fs::read(input.path().join("LOCK")).unwrap();
    let mut reader = acquire(&input, &governor, DatabaseLockMode::ExistingReadOnly);
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let phase = lease(&mut reader, &memory);
    let clone = phase.clone();
    drop(reader);
    drop(phase);
    let other_reader = acquire(&input, &governor, DatabaseLockMode::ExistingReadOnly);
    assert!(matches!(
        DatabaseLock::acquire(input.path(), &governor, IoContext::commit_recovery()),
        Err(Error::AlreadyOpen(_))
    ));
    drop(clone);
    assert_eq!(memory.usage().used, 0);
    assert!(matches!(
        DatabaseLock::acquire(input.path(), &governor, IoContext::commit_recovery()),
        Err(Error::AlreadyOpen(_))
    ));
    drop(other_reader);
    assert_eq!(fs::read(input.path().join("LOCK")).unwrap(), lock_bytes);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn phase_unwind_preserves_live_root_and_orphaned_last_drop_refunds_on_another_thread() {
    let input = Input::new();
    let governor = governor();
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _phase = lease(&mut owner, &memory);
            panic!("phase unwinds while database root remains alive");
        }))
        .is_err()
    );
    assert!(memory.usage().used > 0);
    blocked(&input, &governor);
    let phase = lease(&mut owner, &memory);
    let clone = phase.clone();
    drop(owner);
    drop(phase);
    blocked(&input, &governor);
    std::thread::spawn(move || drop(clone)).join().unwrap();
    assert_eq!(memory.usage().used, 0);
    drop(acquire(&input, &governor, DatabaseLockMode::WritableOwner));
}

#[test]
fn actual_database_gates_do_not_block_phase_drop_and_orphan_retains_original_root() {
    let input = Input::new();
    let config = crate::engine::test_config::bounded_database_fixture(input.path());
    let mut database = crate::engine::Database::open(config.clone()).unwrap();
    database
        .ingest("tenant", "root-lease", crate::engine::tests::input())
        .unwrap();
    let memory = database.index_memory.source_memory_budget().clone();
    let before = memory.usage().used;
    let phase = lease(&mut database._lock, &memory);
    let retained_bytes = memory.usage().used - before;
    let orphan = phase.clone();
    let state = database.state.write().unwrap();
    let commit = database.commit_lock.lock().unwrap();
    let (send, receive) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        drop(phase);
        send.send(()).unwrap();
    });
    // Release both real gates and join before asserting, including on timeout.
    let released = receive.recv_timeout(std::time::Duration::from_secs(5));
    drop(commit);
    drop(state);
    worker.join().unwrap();
    assert!(
        released.is_ok(),
        "phase drop waited on live database gates: {released:?}"
    );
    assert_eq!(memory.usage().used, before + retained_bytes);
    drop(database);
    assert_eq!(memory.usage().used, retained_bytes);
    blocked(&input, &governor());
    drop(orphan);
    assert_eq!(memory.usage().used, 0);
    drop(crate::engine::Database::open(config).unwrap());
}

const CHILD_ROOT: &str = "COGNIVIUM_ROOT_LEASE_CHILD_ROOT";
const CHILD_BLOCKED: &str = "COGNIVIUM_ROOT_LEASE_CHILD_BLOCKED";

#[test]
#[ignore = "child entry driven by root_lease_keeps_actual_cross_process_exclusion_until_last_phase"]
fn root_lease_process_child() {
    let root = std::env::var_os(CHILD_ROOT).expect("parent supplies actual root directory");
    let expected_blocked = std::env::var(CHILD_BLOCKED).unwrap() == "1";
    let governor = governor();
    for mode in [
        DatabaseLockMode::WritableOwner,
        DatabaseLockMode::ExistingReadOnly,
    ] {
        let result = DatabaseLock::acquire_with_mode(
            Path::new(&root),
            &governor,
            IoContext::commit_recovery(),
            mode,
        );
        if expected_blocked {
            assert!(matches!(result, Err(Error::AlreadyOpen(_))));
        } else {
            drop(result.unwrap());
        }
    }
}

fn child(input: &Input, blocked: bool) {
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "engine::initialization::root_lease_tests::root_lease_process_child",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=4",
        ])
        .env(CHILD_ROOT, input.path())
        .env(CHILD_BLOCKED, if blocked { "1" } else { "0" })
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "child failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn root_lease_keeps_actual_cross_process_exclusion_until_last_phase() {
    let input = Input::new();
    let governor = governor();
    let memory = cognivium_common::SharedMemoryBudget::new(4096);
    let mut owner = acquire(&input, &governor, DatabaseLockMode::WritableOwner);
    let phase = lease(&mut owner, &memory);
    let clone = phase.clone();
    child(&input, true);
    drop(owner);
    drop(phase);
    child(&input, true);
    drop(clone);
    assert_eq!(memory.usage().used, 0);
    child(&input, false);
}
