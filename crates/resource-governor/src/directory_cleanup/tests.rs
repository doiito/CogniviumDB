use super::*;
use crate::DeviceIoOperationLimits;
use cognivium_common::Deadline;
use std::panic::{AssertUnwindSafe, catch_unwind};

fn fixture(count: usize) -> (tempfile::TempDir, std::path::PathBuf) {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    fs::write(root.path().join("foreign"), b"keep").unwrap();
    let directory = root.path().join("owned");
    fs::create_dir(&directory).unwrap();
    for id in 0..count {
        fs::write(directory.join(format!("f-{id:05}")), []).unwrap();
    }
    fs::write(directory.join("owner"), b"owner").unwrap();
    (root, directory)
}

fn policy(maximum_entries: usize) -> FlatCleanupPolicy<'static> {
    FlatCleanupPolicy {
        maximum_entries,
        marker_last: Some(OsStr::new("owner")),
    }
}

#[test]
fn multiple_batches_delete_all_members_and_sync_before_marker_removal() {
    for count in [0, 1, 64, 65, 130] {
        let (root, directory) = fixture(count);
        let memory = SharedMemoryBudget::new(FLAT_CLEANUP_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let mut events = Vec::new();
        let report = remove_flat_directory(
            &directory,
            &governor,
            IoContext::maintenance(),
            &memory,
            policy(1000),
            |event| {
                match event {
                    CleanupEvent::BeforeMemberRemove | CleanupEvent::MemberRemoved => {
                        assert!(directory.join("owner").is_file())
                    }
                    CleanupEvent::MembersSynced | CleanupEvent::BeforeMarkerRemove => {
                        assert_eq!(fs::read_dir(&directory).unwrap().count(), 1)
                    }
                    CleanupEvent::MarkerRemoved | CleanupEvent::EmptyDirectorySynced => {
                        assert_eq!(fs::read_dir(&directory).unwrap().count(), 0)
                    }
                    CleanupEvent::DirectoryRemoved | CleanupEvent::ParentSynced => {
                        assert!(!directory.exists())
                    }
                }
                events.push(event);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            report,
            FlatCleanupReport {
                removed_members: count + 1,
                removed_directory: true
            }
        );
        assert_eq!(
            &events[events.len() - 6..],
            &[
                CleanupEvent::MembersSynced,
                CleanupEvent::BeforeMarkerRemove,
                CleanupEvent::MarkerRemoved,
                CleanupEvent::EmptyDirectorySynced,
                CleanupEvent::DirectoryRemoved,
                CleanupEvent::ParentSynced,
            ]
        );
        assert_eq!(fs::read(root.path().join("foreign")).unwrap(), b"keep");
        assert_eq!(memory.usage().used, 0);
        assert_eq!(memory.usage().peak, FLAT_CLEANUP_MEMORY_BYTES);
    }
}

#[test]
fn each_member_unlink_is_charged_and_exhaustion_keeps_marker_for_new_recovery() {
    let (_root, directory) = fixture(130);
    let memory = SharedMemoryBudget::new(1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let limits = |metadata| DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 1,
        maximum_metadata_operations: metadata,
    };
    let first = governor
        .observe_scoped_operation(&memory, limits(10), Deadline::unbounded())
        .unwrap();
    assert_eq!(
        first
            .run(|| remove_flat_directory(
                &directory,
                &governor,
                IoContext::maintenance(),
                &memory,
                policy(1000),
                |_| Ok(())
            ))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    let old = first.seal().unwrap();
    assert_eq!(old.metadata_operations, 10);
    let remaining = fs::read_dir(&directory).unwrap().count();
    assert!(remaining > 1 && remaining < 131);
    assert!(directory.join("owner").is_file());
    let retry = governor
        .observe_scoped_operation(&memory, limits(1000), Deadline::unbounded())
        .unwrap();
    let report = retry
        .run(|| {
            remove_flat_directory(
                &directory,
                &governor,
                IoContext::maintenance(),
                &memory,
                policy(1000),
                |_| Ok(()),
            )
        })
        .unwrap();
    assert_eq!(report.removed_members, remaining);
    assert!(retry.seal().unwrap().metadata_operations >= remaining as u64);
    assert_eq!(first.receipt().unwrap(), old);
    drop((first, retry));
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn member_marker_and_rmdir_callback_failures_or_panics_can_be_retried() {
    for point in [
        CleanupEvent::MemberRemoved,
        CleanupEvent::MembersSynced,
        CleanupEvent::MarkerRemoved,
        CleanupEvent::DirectoryRemoved,
    ] {
        for panic in [false, true] {
            let (_root, directory) = fixture(65);
            let memory = SharedMemoryBudget::new(FLAT_CLEANUP_MEMORY_BYTES);
            let governor = DeviceIoGovernor::new(Default::default()).unwrap();
            let result = catch_unwind(AssertUnwindSafe(|| {
                remove_flat_directory(
                    &directory,
                    &governor,
                    IoContext::maintenance(),
                    &memory,
                    policy(1000),
                    |event| {
                        if event == point {
                            if panic {
                                panic!("cleanup boundary");
                            }
                            return Err(StableError::new("INJECTED", "cleanup boundary"));
                        }
                        Ok(())
                    },
                )
            }));
            if panic {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert_eq!(memory.usage().used, 0);
            remove_flat_directory(
                &directory,
                &governor,
                IoContext::maintenance(),
                &memory,
                policy(1000),
                |_| Ok(()),
            )
            .unwrap();
            assert!(!directory.exists());
            assert_eq!(memory.usage().used, 0);
        }
    }
}

#[test]
fn invalid_type_or_entry_limit_preserves_every_member() {
    for nested in [false, true] {
        let (_root, directory) = fixture(65);
        if nested {
            fs::create_dir(directory.join("nested")).unwrap();
        }
        let memory = SharedMemoryBudget::new(FLAT_CLEANUP_MEMORY_BYTES);
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        assert_eq!(
            remove_flat_directory(
                &directory,
                &governor,
                IoContext::maintenance(),
                &memory,
                policy(if nested { 1000 } else { 65 }),
                |_| panic!("no mutation")
            )
            .unwrap_err()
            .code,
            "DIRECTORY_CLEANUP_INVALID"
        );
        for id in 0..65 {
            assert!(directory.join(format!("f-{id:05}")).is_file());
        }
        assert!(directory.join("owner").is_file());
        assert_eq!(memory.usage().used, 0);
    }
}

#[cfg(unix)]
#[test]
fn root_symlinks_and_member_symlinks_are_not_followed() {
    let (root, directory) = fixture(65);
    let alias = root.path().join("alias");
    std::os::unix::fs::symlink(&directory, &alias).unwrap();
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let memory = SharedMemoryBudget::new(FLAT_CLEANUP_MEMORY_BYTES);
    assert!(
        remove_flat_directory(
            &alias,
            &governor,
            IoContext::maintenance(),
            &memory,
            policy(1000),
            |_| Ok(())
        )
        .is_err()
    );
    std::os::unix::fs::symlink(root.path().join("foreign"), directory.join("link")).unwrap();
    assert!(
        remove_flat_directory(
            &directory,
            &governor,
            IoContext::maintenance(),
            &memory,
            policy(1000),
            |_| Ok(())
        )
        .is_err()
    );
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 67);
    assert_eq!(fs::read(root.path().join("foreign")).unwrap(), b"keep");
}

#[test]
fn memory_or_invalid_policy_refusal_happens_before_any_io() {
    let (_root, directory) = fixture(1);
    let memory = SharedMemoryBudget::new(FLAT_CLEANUP_MEMORY_BYTES - 1);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let scope = governor
        .observe_scoped_operation(
            &SharedMemoryBudget::new(4096),
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 100,
            },
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(
        scope
            .run(|| remove_flat_directory(
                &directory,
                &governor,
                IoContext::maintenance(),
                &memory,
                policy(1000),
                |_| Ok(())
            ))
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    for path in [
        Path::new("/"),
        Path::new(""),
        Path::new("owned"),
        Path::new("."),
    ] {
        assert_eq!(
            scope
                .run(|| remove_flat_directory(
                    path,
                    &governor,
                    IoContext::maintenance(),
                    &memory,
                    policy(1000),
                    |_| Ok(())
                ))
                .unwrap_err()
                .code,
            "DIRECTORY_CLEANUP_INVALID"
        );
    }
    for marker in ["", ".", "..", "../owner", "/owner", "owner\0"] {
        assert_eq!(
            scope
                .run(|| remove_flat_directory(
                    &directory,
                    &governor,
                    IoContext::maintenance(),
                    &memory,
                    FlatCleanupPolicy {
                        maximum_entries: 1000,
                        marker_last: Some(OsStr::new(marker))
                    },
                    |_| Ok(())
                ))
                .unwrap_err()
                .code,
            "DIRECTORY_CLEANUP_INVALID"
        );
    }
    assert_eq!(scope.seal().unwrap().metadata_operations, 0);
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
}
